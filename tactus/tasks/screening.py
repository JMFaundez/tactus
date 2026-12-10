"""4D screening (ARPEGE/IFS configuration 002).

Runs a short model integration over the data assimilation window with
observations active. The model performs the observation quality control
(gross error checks, thinning, blacklisting, first guess checks and
variational bias correction bookkeeping) and writes:

* the screened observation database (CCMA) used by the subsequent
  minimisation task,
* the model state at the end of the screening integration, needed for
  the analysis increment calculations,
* an updated VARBC.cycle table for the next cycle.

This is the tactus counterpart of the HARMONIE ``4DVscreen.sh`` script.
The task follows the ``Forecast`` task closely and adds the ODB and
data assimilation specific components.
"""

import json
import os
import shutil

from ..config_parser import ConfigPaths
from ..datetime_utils import as_datetime, as_timedelta, split_date
from ..initial_conditions import InitialConditions
from ..logs import logger
from ..namelist import NamelistGenerator
from ..obs_utils import Observations, odb_io_env
from ..os_utils import tactusmakedirs
from .batch import BatchJob
from .sfx import PySurfexBaseTask


class Screening(PySurfexBaseTask):
    """4D screening task (ARPEGE/IFS configuration 002)."""

    DEFAULT_VARBC_CYCLE = (
        "@SCRATCH@/@SYS_NAME@/@PREV_CASE@/archive/"
        "@YYYY@/@MM@/@DD@/@HH@/@MEMBER_STR@/VARBC.cycle"
    )

    def __init__(self, config):
        """Construct screening object.

        Args:
            config (ParsedConfig): Configuration
        """
        PySurfexBaseTask.__init__(self, config, __class__.__name__)

        self.da_stream = self.config.get("task.args.da_stream", "upper_air")
        self.obs = Observations(self.config, self.da_stream)
        self.scfg = f"da.{self.da_stream}.screening"

        self.basetime = as_datetime(self.config["general.times.basetime"])
        self.cycle_length = as_timedelta(self.config["general.times.cycle_length"])
        self.bdint = as_timedelta(self.config["boundaries.bdint"])
        self.cnmexp = self.config["general.cnmexp"]
        self.scre_cnmexp = self.config.get(f"{self.scfg}.cnmexp", "SCRE")
        self.window_len = as_timedelta(self.config.get(f"{self.scfg}.window_len", "PT3H"))
        self.dump_suffix = self.config.get(f"{self.scfg}.dump_suffix", "+0002")
        self.surfex = self.config["general.surfex"]

        self.da_dir = self.platform.get_system_value("dadir")
        self.archive = self.platform.get_system_value("archive")

        # Update namelist settings
        self.nlgen_master = NamelistGenerator(self.config, "master")
        self.nlgen_surfex = NamelistGenerator(self.config, "surfex")

        self.master = self.get_binary("MASTERODB")

        self.file_templates = self.config["file_templates"]
        self.unix_group = self.platform.get_platform_value("unix_group")

        # Variational bias correction
        self.lvarbc = self.config.get(f"{self.scfg}.varbc", True)
        self.varbc_cold_start = self.config.get(f"{self.scfg}.varbc_cold_start", False)

        # CCMA handling
        self.ccma_create_direct = self.config.get(f"{self.scfg}.ccma_create_direct", True)

        logger.debug("Constructed screening task for stream={}", self.da_stream)

    # ------------------------------------------------------------------
    # Paths
    # ------------------------------------------------------------------

    def screening_scratch(self, *args):
        """Return a path in the stream specific screening DA work area."""
        return self.platform.substitute(
            os.path.join(self.da_dir, self.obs.family, "screening", *args)
        )

    def odbmerge_dir(self):
        """Return the archive directory of the merged ECMA database."""
        return self.platform.substitute(
            os.path.join(self.da_dir, self.obs.family, "odbmerge")
        )

    # ------------------------------------------------------------------
    # ODB
    # ------------------------------------------------------------------

    def odb_input(self):
        """Copy the merged ECMA database (and its subbases) into the working dir.

        The merged ECMA database produced by the ``OdbMerge`` task is the
        virtual ECMA base used as input to the screening. ``ECMA.iomap``
        references the ``ECMA.<obstype>`` subbases as relative siblings,
        so they are copied alongside ``ECMA``.
        """
        odbmerge = self.odbmerge_dir()
        src = os.path.join(odbmerge, "ECMA")
        if not os.path.isdir(src):
            raise RuntimeError(
                f"Screening: no merged ECMA database found in {odbmerge}. "
                "Has the OdbMerge task run?"
            )
        bases = ["ECMA"] + [
            name for name in sorted(os.listdir(odbmerge)) if name.startswith("ECMA.")
        ]
        for name in bases:
            source = os.path.join(odbmerge, name)
            if not os.path.isdir(source):
                continue
            if os.path.lexists(name):
                logger.debug("Screening: {} already present in workdir", name)
                continue
            logger.info("Screening: copying ODB base {}", name)
            shutil.copytree(source, name, symlinks=True)
        return bases

    def ccma_setup(self, nproc):
        """Create the CCMA output directory and its IOASSIGN.

        Mirrors the HARMONIE ``ODB_CCMA_CREATE_DIRECT`` branch of
        ``4DVscreen.sh``: create an empty CCMA, build its IOASSIGN with
        ``create_ioassign`` and append the ECMA ioassign records so that
        the screening can read the input ECMA database.

        Args:
            nproc (int): Number of processes (pools) for the CCMA

        Returns:
            tuple: (ccma_dir, ioassign) paths
        """
        ccma_dir = os.path.join(self.wdir, "CCMA")
        tactusmakedirs(ccma_dir, unixgroup=self.unix_group)
        ioassign = os.path.join(ccma_dir, "IOASSIGN")

        # create_ioassign / ioassign are staged through the file manager,
        # following the OopsVar task conventions. The full binary path is
        # used for the command because it runs from inside the CCMA
        # directory, as in the HARMONIE script.
        create_ioassign = self.get_binary("create_ioassign")
        bin_dir = os.path.dirname(create_ioassign)
        for tool in ["create_ioassign", "ioassign"]:
            self.fmanager.input(self.get_binary(tool), tool, provider_id="symlink")

        if os.path.exists(ioassign):
            os.remove(ioassign)

        cwd = os.getcwd()
        os.chdir(ccma_dir)
        try:
            cmd = f"{create_ioassign} -l CCMA -n {nproc}"
            env = {"IOASSIGN": ioassign, "ODB_FEBINPATH": bin_dir}
            env.update(dict(os.environ))
            BatchJob(env, wrapper="").run(cmd)  # serial, no MPI
        finally:
            os.chdir(cwd)

        # Append the ECMA ioassign records to the CCMA IOASSIGN
        ecma_ioassign = os.path.join(self.wdir, "ECMA", "IOASSIGN")
        if os.path.isfile(ecma_ioassign):
            with open(ecma_ioassign, "r", encoding="utf-8") as fh:
                ecma_lines = [line for line in fh if "ECMA" in line]
            with open(ioassign, "a", encoding="utf-8") as fh:
                fh.writelines(ecma_lines)
            logger.debug(
                "Screening: appended {} ECMA records to CCMA IOASSIGN",
                len(ecma_lines),
            )

        return ccma_dir, ioassign

    def odb_environment(self, nproc, ccma_dir=None, ioassign=None):
        """Build the ODB runtime environment for the screening run.

        Args:
            nproc (int): Number of processes
            ccma_dir (str, optional): CCMA directory (direct creation)
            ioassign (str, optional): IOASSIGN to use (direct creation)

        Returns:
            dict: Environment variables ready for the batch job
        """
        (yyyy, mm, dd, hh) = split_date(self.basetime)

        if self.ccma_create_direct:
            odb_io_grpsize = str(nproc)
        else:
            # CCMA is created by the model itself; use the ECMA IOASSIGN
            ioassign = os.path.join(self.wdir, "ECMA", "IOASSIGN")
            odb_io_grpsize = str(self.obs.nbpool)

        rte = {
            "TO_ODB_ECMWF": "0",
            "TO_ODB_SWAPOUT": "0",
            "ODB_DEBUG": "0",
            "ODB_CTX_DEBUG": "0",
            "ODB_REPRODUCIBLE_SEQNO": "2",
            "ODB_STATIC_LINKING": "1",
            **odb_io_env(self.config, self.obs.nbpool),
            "ODB_IO_GRPSIZE": odb_io_grpsize,
            "EC_PROFILE_HEAP": "0",
            "F_RECLUNIT": "BYTE",
            "F_UFMTENDIAN": "big",
            "ODB_ANALYSIS_DATE": f"{yyyy}{mm}{dd}",
            "ODB_ANALYSIS_TIME": f"{hh}0000",
            "TIME_INIT_YYYYMMDD": f"{yyyy}{mm}{dd}",
            "TIME_INIT_HHMMSS": f"{hh}0000",
            "ODB_FEBINPATH": os.path.dirname(self.master),
            "ODB_CMA": "ECMA",
            "ODB_CCMA_TSLOTS": str(self.config.get(f"{self.scfg}.ccma_tslots", 10)),
            "ODB_SRCPATH_ECMA": os.path.join(self.wdir, "ECMA"),
            "ODB_DATAPATH_ECMA": os.path.join(self.wdir, "ECMA"),
            "ODB_ECMA_POOLMASK_FILE": os.path.join(
                self.wdir, "ECMA", "ECMA.poolmask"
            ),
            "IOASSIGN": ioassign,
            "DR_HOOK_ASSERT_MPI_INITIALIZED": "0",
        }

        if self.ccma_create_direct:
            rte.update(
                {
                    "ODB_SRCPATH_CCMA": ccma_dir,
                    "ODB_DATAPATH_CCMA": ccma_dir,
                    "ODB_CCMA_POOLMASK_FILE": os.path.join(ccma_dir, "CCMA.poolmask"),
                }
            )

        # ODB debug
        if self.config.get(f"{self.scfg}.odb_verbose", False):
            rte.update(
                {
                    "ODB_TRACE_PROC": "-1",
                    "ODB_TRACE_FILE": os.path.join(self.wdir, "trace.%d"),
                    "ODB_TRACE_FLUSH_FREQ": "1",
                    "DR_HOOK": "1",
                }
            )

        rte.update(dict(os.environ))
        return rte

    # ------------------------------------------------------------------
    # VARBC
    # ------------------------------------------------------------------

    def varbc_input(self):
        """Provide the VARBC.cycle table for the screening.

        With VARBC active the table from the previous cycle is copied into
        the working directory. In a cold start the static template is used
        instead, as the table is filled with zeros by the screening.
        """
        if not self.lvarbc:
            return

        if os.path.lexists("VARBC.cycle"):
            return

        if self.varbc_cold_start:
            template = self.platform.substitute(
                self.config.get(f"{self.scfg}.varbc_template", "@SCREENING_CONST_DIR@/VARBC.cycle")
            )
            logger.info("Screening: VARBC cold start, using template {}", template)
            self.fmanager.input(template, "VARBC.cycle", provider_id="copy")
            return

        varbc_cycle = self.platform.substitute(
            self.config.get(f"{self.scfg}.varbc_cycle", self.DEFAULT_VARBC_CYCLE),
            validtime=self.basetime - self.cycle_length,
        )
        logger.info("Screening: VARBC table from previous cycle: {}", varbc_cycle)
        self.fmanager.input(varbc_cycle, "VARBC.cycle", provider_id="copy")

    # ------------------------------------------------------------------
    # Namelists
    # ------------------------------------------------------------------

    def namelists(self):
        """Write the master (screen4d) and SURFEX namelists."""
        # Master namelist, configuration 002
        self.nlgen_master.load("screen4d")
        nlres = self.nlgen_master.assemble_namelist("screen4d")
        self.nlgen_master.write_namelist(nlres, "fort.4")

        # SURFEX namelist. The screening uses the same SURFEX settings as
        # the forecast (HARMONIE: Get_namelist sfx_forecast)
        self.nlgen_surfex.load("forecast")
        settings = self.nlgen_surfex.assemble_namelist("forecast")
        self.nlgen_surfex.write_namelist(settings, "EXSEG1.nam")

    # ------------------------------------------------------------------
    # Static input, first guess and lateral boundaries
    # ------------------------------------------------------------------

    def static_input(self):
        """Link the screening static input data from the json definition."""
        input_definition = ConfigPaths.path_from_subpath(
            self.platform.get_system_value("screening_input_definition")
        )
        logger.info("Screening: read static data spec from: {}", input_definition)
        with open(input_definition, "r", encoding="utf-8") as fh:
            input_data = json.load(fh)
        self.fmanager.input_data_iterator(input_data)

    def initial_and_boundary_input(self):
        """Link the first guess and the lateral boundary conditions.

        The first guess is linked as both the initial file and the first
        boundary file. Remaining boundary files covering the data
        assimilation window are linked from the interpolated boundary
        directory, under the screening experiment name.
        """
        initfile, initfile_sfx, _ = InitialConditions(self.config).find_initial_files(
            "Forecast"
        )
        self.fmanager.input(initfile, f"ICMSH{self.scre_cnmexp}INIT")
        if not self.surfex:
            initfile_sfx = None
        if initfile_sfx is not None:
            self.fmanager.input(initfile_sfx, f"ICMSH{self.scre_cnmexp}INIT.sfx")

        # First guess doubles as the first boundary file
        self.fmanager.input(initfile, f"ELSCF{self.scre_cnmexp}ALBC000")

        # Boundaries over the assimilation window
        intp_bddir = self.config.get("system.intp_bddir", self.wrk)
        current_datetime = self.basetime + self.bdint
        end_datetime = self.basetime + self.window_len
        i = 1
        while current_datetime <= end_datetime:
            source = self.platform.substitute(
                self.file_templates["interpolated_boundaries"]["archive"],
                validtime=current_datetime,
                bd_index=i,
            )
            target = f"ELSCF{self.scre_cnmexp}ALBC{i:03d}"
            self.fmanager.input(os.path.join(intp_bddir, source), target)
            current_datetime += self.bdint
            i += 1

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    def execute(self):
        """Execute the 4D screening."""
        # Static input data (climate, radiation, RTTOV, bias correction ...)
        self.static_input()

        # ODB input and CCMA output setup
        self.odb_input()
        nproc = int(self.config["namelist.nproc"])
        ccma_dir = ioassign = None
        if self.ccma_create_direct:
            ccma_dir, ioassign = self.ccma_setup(nproc)
        rte = self.odb_environment(nproc, ccma_dir=ccma_dir, ioassign=ioassign)

        # VARBC table from the previous cycle
        self.varbc_input()

        # Namelists
        self.namelists()

        # First guess and lateral boundary conditions
        self.initial_and_boundary_input()

        # Store the output
        tactusmakedirs(self.archive, unixgroup=self.unix_group)

        # Run MASTERODB (configuration 002)
        batch = BatchJob(rte, wrapper=self.platform.substitute(self.wrapper))
        batch.run(self.master)

        # Save the screened ODB and the model state for the minimisation
        self.archive_outputs(ccma_dir)
        self.archive_logs(["fort.4", "EXSEG1.nam", "NODE.001_01"])

    def archive_outputs(self, ccma_dir):
        """Archive the screening output for the minimisation and next cycles.

        * ``ICMSHSCRE+xxxx`` model state to the experiment archive
        * screened ODB (updated ECMA and new CCMA) to the DA work area
        * updated ``VARBC.cycle`` to the experiment archive

        Args:
            ccma_dir (str): CCMA directory in the working dir
        """
        # Model state at the end of the screening integration
        dump = f"ICMSH{self.scre_cnmexp}{self.dump_suffix}"
        if os.path.isfile(dump):
            logger.info("Screening: archiving model state {}", dump)
            self.fmanager.output(dump, os.path.join(self.archive, dump), provider_id="copy")

        # Screened ODB
        out_dir = self.screening_scratch()
        tactusmakedirs(out_dir, unixgroup=self.unix_group)
        for name in ["ECMA", "CCMA"] + [
            n for n in sorted(os.listdir(self.wdir)) if n.startswith("ECMA.")
        ]:
            src = os.path.join(self.wdir, name)
            if not os.path.isdir(src):
                continue
            dst = os.path.join(out_dir, name)
            if os.path.exists(dst):
                shutil.rmtree(dst)
            shutil.copytree(src, dst, symlinks=True)
        logger.info("Screening: screened ODB archived to {}", out_dir)

        # VARBC table for the next cycle
        if self.lvarbc and os.path.isfile("VARBC.cycle"):
            self.fmanager.output(
                "VARBC.cycle", os.path.join(self.archive, "VARBC.cycle"), provider_id="copy"
            )
