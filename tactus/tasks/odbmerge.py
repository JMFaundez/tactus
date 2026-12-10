"""ODB merge task: merges per-obstype ECMA subbases into a single ECMA database.

Uses the SHUFFLE binary and merge_ioassign.

For 4D-Var streams (``da.<stream>.method = "4DVAR"``) the merge follows the
HARMONIE ``Merge_4d.sh`` semantics: the merged ECMA is built as a time-slotted
virtual base for the screening (configuration 002). The shuffle is given the
analysis base date (``-B``), the observation window margins (``-L``/``-R``)
and the number of time slots (``-T``); the pool count is taken from the
merged ``ECMA.dd``. For 3D-Var streams the behaviour is unchanged.

This file is the tactusify-da (bstrajnar/tactus PR #1) version of the task
plus the 4D-Var additions, which are marked with ``# 4D-Var:`` comments.

"""

import os
import shlex
import shutil

from ..datetime_utils import as_datetime, split_date
from ..logs import logger
from ..obs_utils import Observations, odb_io_env
from ..os_utils import tactusmakedirs
from .base import Task
from .batch import BatchJob


def _has_observations(ecma_dir):
    """True if any pool of *ecma_dir* holds a non-empty `hdr` table file.

    An ODB pool directory contains one file per table. When BATOR produces an
    empty database the pools carry only `desc` and `timeslot_index`, with no
    `hdr` at all; that is the condition this detects.

    Args:
        ecma_dir (str): Path to an ECMA.<obstype> subbase directory.

    Returns:
        bool: True if at least one pool has observation headers.

    """
    with os.scandir(ecma_dir) as entries:
        for entry in entries:
            if not entry.is_dir():
                continue
            hdr = os.path.join(entry.path, "hdr")
            if os.path.isfile(hdr) and os.path.getsize(hdr) > 0:
                return True
    return False


class OdbMerge(Task):
    """Merge all successfully completed BATOR subbases into one ECMA ODB.

    The merged ECMA database is archived to the DA work area (system value
    ``dadir``) so that downstream tasks (surface or upper-air analysis) can
    access it.
    """

    def __init__(self, config):
        """Construct OdbMerge task.

        Args:
            config (tactus.ParsedConfig): Experiment configuration.
        """
        Task.__init__(self, config, __class__.__name__)
        self.basetime = as_datetime(config["general.times.basetime"])
        self.da_dir = self.platform.get_system_value("dadir")

        self.obs = Observations(config)
        logger.debug(
            "Constructed OdbMerge task for family={} obs_types={}",
            self.obs.family,
            sorted(self.obs.obs_types),
        )

        # 4D-Var: merge settings from the stream configuration. The margins
        # default to the BATOR window of this stream, expressed in minutes
        # around the analysis time (negative left, positive right).
        self.method = config.get(f"da.{self.obs.family}.method", "3DVAR")
        scfg = f"da.{self.obs.family}.shuffle"
        self.shuffle_timeslots = int(config.get(f"{scfg}.timeslots", 10))
        left_default = int(self.obs.bator_window_shift.total_seconds() // 60)
        right_default = int(
            (self.obs.bator_window_shift + self.obs.bator_window_len).total_seconds()
            // 60
        )
        self.shuffle_left_margin = config.get(f"{scfg}.left_margin", left_default)
        self.shuffle_right_margin = config.get(f"{scfg}.right_margin", right_default)
        logger.debug(
            "OdbMerge: method={} timeslots={} margins=[{}, {}]",
            self.method,
            self.shuffle_timeslots,
            self.shuffle_left_margin,
            self.shuffle_right_margin,
        )

    def _pool_count_from_dd(self, default):
        """Return the pool count from the merged ECMA.dd, if available.

        Mirrors ``head -5 ECMA.dd | tail -1`` of HARMONIE Merge_4d.sh.

        Args:
            default (int): Fallback pool count

        Returns:
            int: Pool count
        """
        ddfile = os.path.join(self.wdir, "ECMA", "ECMA.dd")
        if os.path.isfile(ddfile):
            with open(ddfile, "r", encoding="utf-8") as fh:
                lines = fh.readlines()
            if len(lines) >= 5:
                try:
                    return int(lines[4].strip())
                except ValueError:
                    logger.warning("OdbMerge: could not parse pool count from {}", ddfile)
        return default

    def execute(self):
        """Merge BATOR subbases and archive merged ECMA ODB."""
        (yyyy, mm, dd, hh) = split_date(self.basetime)
        bator_base_dir = self.platform.substitute(
            os.path.join(self.da_dir, self.obs.family, "odb")
        )
        # --- locate binaries ---
        self.shuffle_bin = self.get_binary("shuffle.x")
        self.fmanager.input(
            self.shuffle_bin,
            "shuffle",
            provider_id="symlink",
        )
        for tool in ["merge_ioassign", "create_ioassign", "ioassign"]:
            binpath = self.get_binary(tool)
            self.fmanager.input(binpath, tool, provider_id="symlink")

        # --- collect available BATOR subbases for this stream ---
        bases_to_merge = []
        if os.path.isdir(bator_base_dir):
            for obstype in sorted(os.listdir(bator_base_dir)):
                if obstype not in self.obs.obs_types:
                    continue
                ecma_src = os.path.join(bator_base_dir, obstype, f"ECMA.{obstype}")
                if os.path.isdir(ecma_src):
                    # Skip subbases with no observations inside the domain:
                    # ECMA.dd is absent when BATOR produced an empty ODB.
                    if not os.path.isfile(os.path.join(ecma_src, "ECMA.dd")):
                        logger.info(
                            "OdbMerge: skipping empty subbase {} (no ECMA.dd)", obstype
                        )
                        continue
                    # ECMA.dd alone is NOT a data-presence test: BATOR writes the
                    # data-definition file even when every report was rejected,
                    # leaving pools that hold only `desc` + `timeslot_index`.
                    # Merging one yields pools whose `hdr` table has no backing
                    # file, so `hdr.obstype` reads as NMDI/uninitialised memory
                    # and rd_obs_boxes.F90 aborts the screening with
                    # "GETDB(POSTPROC_OBS_BOXES): Some timeslot/obstype out of
                    # range". Require a non-empty `hdr` in at least one pool.
                    if not _has_observations(ecma_src):
                        logger.warning(
                            "OdbMerge: skipping subbase {}: no hdr rows in any "
                            "pool (BATOR rejected every report; check its log)",
                            obstype,
                        )
                        continue
                    if not os.path.isdir(f"ECMA.{obstype}"):
                        shutil.copytree(ecma_src, f"ECMA.{obstype}")
                    bases_to_merge.append(obstype)

        if not bases_to_merge:
            raise RuntimeError(
                f"OdbMerge: no BATOR subbases found under {bator_base_dir}"
            )

        with open("bases2merge", "w") as fh:
            fh.write("\n".join(bases_to_merge) + "\n")
        logger.info("OdbMerge: merging subbases: {}", bases_to_merge)

        # --- ODB environment ---
        odb_reprod_seqno = "2"
        rte = {
            "TO_ODB_ECMWF": "0",
            "TO_ODB_SWAPOUT": "0",
            "ODB_DEBUG": "0",
            "ODB_CTX_DEBUG": "0",
            "ODB_REPRODUCIBLE_SEQNO": odb_reprod_seqno,
            "ODB_STATIC_LINKING": "1",
            **odb_io_env(self.config, self.obs.nbpool),
            "EC_PROFILE_HEAP": "0",
            "F_RECLUNIT": "BYTE",
            "F_UFMTENDIAN": "big",
            "ODB_ANALYSIS_DATE": f"{yyyy}{mm}{dd}",
            "ODB_ANALYSIS_TIME": f"{hh}0000",
            "TIME_INIT_YYYYMMDD": f"{yyyy}{mm}{dd}",
            "TIME_INIT_HHMMSS": f"{hh}0000",
            "ODB_FEBINPATH": os.path.dirname(self.shuffle_bin),
            "ODB_CMA": "ECMA",
            "BATOR_NBSLOT": "1",
            # merge_ioassign writes the merged IOASSIGN into wdir/ECMA/,
            # so ODB_SRCPATH_ECMA must point there (not to wdir).
            "SWAPP_ODB_IOASSIGN": os.path.join(self.wdir, "ECMA", "IOASSIGN"),
            "ODB_SRCPATH_ECMA": os.path.join(self.wdir, "ECMA"),
            "ODB_DATAPATH_ECMA": os.path.join(self.wdir, "ECMA"),
            "ODB_SRCPATH_RSTBIAS": os.path.join(self.wdir, "ECMA"),
            "ODB_ECMA_CREATE_POOLMASK": "1",
            "ODB_ECMA_POOLMASK_FILE": os.path.join(self.wdir, "ECMA", "ECMA.poolmask"),
            "IOASSIGN": os.path.join(self.wdir, "ECMA", "IOASSIGN"),
            "DR_HOOK_ASSERT_MPI_INITIALIZED": "0",
        }
        rte.update(dict(os.environ))

        # --- run merge_ioassign then shuffle ---
        # merge_ioassign: combines IOASSIGN files from all subbases
        liste = " ".join(f"-t {b}" for b in bases_to_merge)
        merge_cmd = f"./merge_ioassign -d {self.wdir} {liste}"
        BatchJob(rte, wrapper="").run(merge_cmd)  # serial, no MPI

        # ficdate: window around basetime using config window parameters
        datemin = (self.basetime + self.obs.bator_window_shift).strftime("%Y%m%d%H%M%S")
        datemax = (
            self.basetime + self.obs.bator_window_shift + self.obs.bator_window_len
        ).strftime("%Y%m%d%H%M%S")
        with open("ficdate", "w") as fh:
            fh.write(f"{datemin}\n{datemax}\n")

        # -b1: BATOR always runs as a single process regardless of NPROC.
        # NPROC (= da.da_stream.nbpool for upper air) determines how many shuffle MPI
        # tasks srun launches, which sets the number of output pool files.
        shuffle_bin_cmd = f"./shuffle -iECMA -oECMA -b1 -a{self.obs.nbpool}"
        if self.method == "4DVAR":
            # 4D-Var: follow HARMONIE Merge_4d.sh. The pool count is taken
            # from the merged ECMA.dd and the analysis date, the observation
            # window margins and the number of time slots are passed to
            # shuffle so that the merged ECMA becomes a time-slotted base
            # suitable for the 4D screening (ODB_CCMA_TSLOTS=10 there).
            na = self._pool_count_from_dd(self.obs.nbpool)
            shuffle_bin_cmd = (
                f"./shuffle -iECMA -oECMA -b1 -a{na} "
                f"-B{yyyy}{mm}{dd}{hh} "
                f"-L{self.shuffle_left_margin} "
                f"-R{self.shuffle_right_margin} "
                f"-T{self.shuffle_timeslots}"
            )
            logger.info("OdbMerge: 4D-Var shuffle command: {}", shuffle_bin_cmd)
        with open("env_dump.sh", "w") as fh:
            for key, value in rte.items():
                fh.write(f"export {key}={shlex.quote(value)}\n")
        BatchJob(rte, wrapper=self.platform.substitute(self.wrapper)).run(shuffle_bin_cmd)

        if not os.path.isdir("ECMA"):
            raise RuntimeError("OdbMerge: shuffle did not produce an ECMA database.")

        # --- archive merged ECMA + subbases to the DA work area ---
        # ECMA.iomap references ../ECMA.{obstype}/ relative to ECMA/, so
        # subbases must be archived alongside ECMA as siblings.
        archive_subdir = f"{self.obs.family}/odbmerge"
        out_dir = self.platform.substitute(os.path.join(self.da_dir, archive_subdir))
        tactusmakedirs(out_dir)
        for src_name in ["ECMA"] + [f"ECMA.{b}" for b in bases_to_merge]:
            dst = os.path.join(out_dir, src_name)
            if os.path.exists(dst):
                shutil.rmtree(dst)
            if os.path.isdir(src_name):
                shutil.copytree(src_name, dst, symlinks=True)
        logger.info("OdbMerge: merged ECMA archived to {}", out_dir)
