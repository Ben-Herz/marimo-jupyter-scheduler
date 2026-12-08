"""
MarimoScheduler — subclass of jupyter_scheduler.Scheduler with two fixes:

1. Creates the per-job staging directory before copying the input file.
   The default copy_input_file() uses fsspec which does not create parent
   directories, causing the spawned executor to die silently (job stays STOPPED).

2. When triggered from a job definition (via task runner), the input_uri passed
   to copy_input_file() is the definition's staging path, which does not exist.
   We fall back to the actual notebook file under root_dir.

3. Scheduled runs execute the *live* notebook, not the snapshot taken when the
   definition was created. jupyter-scheduler stores only the basename of
   GUI-created definitions, so the source path is recorded in a marker file
   ({staging_path}/{job_definition_id}/.marimo-scheduler-source) and resolved
   at every run. Without a resolvable source the snapshot is used as before.

4. Deleting jobs and definitions no longer blocks the server. The base class
   runs on the event loop and removes each run's staging folder one by one;
   with frequent schedules (thousands of runs) on NFS that froze JupyterLab
   long enough for JupyterHub to answer 503. We delete the rows in bulk and
   remove the folders on a background thread.

5. Retention. jupyter-scheduler never deletes old runs, so frequent schedules
   grow the database and staging area without bound. After a definition
   creates a run, its oldest *finished* runs beyond `keep_runs` (or older than
   `keep_days`) are deleted. Per definition, the `_keep_runs` parameter (YAML:
   `max_kept_outputs`) overrides `keep_runs`.

6. Overlap protection. A scheduled run is skipped while the definition's
   previous run is still executing (see FixedTaskRunner.create_job). "Still
   executing" means its process is alive: status alone can't tell, because a
   fresh job is STOPPED until its process starts, and a run killed by OOM or a
   server restart stays IN_PROGRESS forever. Such dead runs are marked FAILED.

Configure in jupyter_server_config.py:
    c.SchedulerApp.scheduler_class = (
        "marimo_jupyter_scheduler.scheduler.MarimoScheduler"
    )
"""

from __future__ import annotations

import logging
import os
import shutil
import threading
import time

import psutil
from jupyter_scheduler.models import CreateJob, Status
from jupyter_scheduler.orm import Job, JobDefinition
from jupyter_scheduler.scheduler import Scheduler
from traitlets import Bool, Float, Int

logger = logging.getLogger(__name__)

SOURCE_MARKER = ".marimo-scheduler-source"
KEEP_RUNS_PARAM = "_keep_runs"
FINISHED_STATUSES = (Status.COMPLETED, Status.FAILED, Status.STOPPED)
# Stay well under SQLite's bound-parameter limit (999 on older builds).
_DELETE_CHUNK = 500
# Statuses that claim a run is not finished yet.
UNFINISHED_STATUSES = (Status.CREATED, Status.QUEUED, Status.IN_PROGRESS, Status.STOPPING)


def write_source_marker(staging_path: str, job_definition_id: str, rel_path: str) -> None:
    """Record which workspace file a definition runs, relative to root_dir."""
    definition_dir = os.path.join(staging_path, job_definition_id)
    os.makedirs(definition_dir, exist_ok=True)
    with open(os.path.join(definition_dir, SOURCE_MARKER), "w", encoding="utf-8") as f:
        f.write(rel_path)


def read_source_marker(staging_path: str, job_definition_id: str) -> str | None:
    try:
        with open(os.path.join(staging_path, job_definition_id, SOURCE_MARKER), encoding="utf-8") as f:
            return f.read().strip() or None
    except OSError:
        return None


def remove_dirs_in_background(paths: list[str]) -> threading.Thread | None:
    """rmtree each path on a daemon thread so the event loop is never blocked."""
    paths = [p for p in paths if p]
    if not paths:
        return None

    def _remove() -> None:
        for path in paths:
            shutil.rmtree(path, ignore_errors=True)

    thread = threading.Thread(target=_remove, name="marimo-scheduler-cleanup", daemon=True)
    thread.start()
    return thread


class MarimoScheduler(Scheduler):

    live_input = Bool(
        True,
        config=True,
        help=(
            "Run scheduled jobs from the current workspace notebook instead of the "
            "snapshot copied when the job definition was created."
        ),
    )

    keep_runs = Int(
        1000,
        config=True,
        help=(
            "Finished runs to keep per job definition; older ones are deleted with "
            "their files. 0 keeps all. Overridden per definition by the "
            "'_keep_runs' parameter (YAML: max_kept_outputs)."
        ),
    )

    keep_days = Float(
        0,
        config=True,
        help="Also delete finished runs older than this many days. 0 disables.",
    )

    retention_interval = Float(
        600,
        config=True,
        help=(
            "Minimum seconds between retention passes for the same definition, so "
            "an every-minute schedule doesn't query its history on every run."
        ),
    )

    skip_overlapping_runs = Bool(
        True,
        config=True,
        help=(
            "Skip a scheduled run while the definition's previous run is still "
            "executing. Manual 'Run now' is never skipped."
        ),
    )

    # ── live input ────────────────────────────────────────────────────────────

    def _relative_to_root(self, input_uri: str) -> str:
        if os.path.isabs(input_uri):
            return os.path.relpath(input_uri, self.root_dir)
        return os.path.normpath(input_uri)

    def live_source(self, definition) -> str | None:
        """Workspace path (relative to root_dir) a definition should run, or None.

        Uses the recorded marker first. Definitions without one (created before
        the marker existed) qualify only when input_filename contains a
        directory: GUI-created definitions store a bare basename, which could
        match an unrelated file at the workspace root, whereas YAML-imported
        ones store the full relative path.
        """
        rel = read_source_marker(self.staging_path, definition.job_definition_id)
        if not rel and definition.input_filename and os.path.dirname(definition.input_filename):
            rel = definition.input_filename
        if not rel:
            return None
        if os.path.isfile(os.path.join(self.root_dir, rel)):
            return rel
        logger.warning(
            "MarimoScheduler: live notebook '%s' for definition %s not found; "
            "running the snapshot instead",
            rel, definition.job_definition_id,
        )
        return None

    def create_job_definition(self, model) -> str:
        job_definition_id = super().create_job_definition(model)
        if isinstance(model.input_uri, str) and model.input_uri:
            write_source_marker(
                self.staging_path, job_definition_id, self._relative_to_root(model.input_uri)
            )
        return job_definition_id

    def create_job_from_definition(self, job_definition_id: str, model):
        job_id = self._create_job_from_definition(job_definition_id, model)
        try:
            self.maybe_prune_runs(job_definition_id)
        except Exception:
            # Retention must never stop a schedule from running.
            logger.exception("MarimoScheduler: retention failed for %s", job_definition_id)
        return job_id

    def _create_job_from_definition(self, job_definition_id: str, model):
        if not self.live_input:
            return super().create_job_from_definition(job_definition_id, model)

        definition = self.get_job_definition(job_definition_id)
        source = self.live_source(definition) if definition else None
        if source is None:
            return super().create_job_from_definition(job_definition_id, model)

        # Same as the base class, except input_uri points at the workspace file,
        # so create_job copies the current notebook (or folder, when
        # package_input_folder is set) into the run's staging directory.
        attributes = definition.dict(exclude={"schedule", "timezone"}, exclude_none=True)
        attributes = {**attributes, **model.dict(exclude_none=True), "input_uri": source}
        return self.create_job(CreateJob(**attributes))

    # ── overlap protection ────────────────────────────────────────────────────

    @staticmethod
    def _live_child_pids() -> set[int]:
        """PIDs of this server's live (non-zombie) descendant processes.

        Jobs run in processes spawned by this server, so checking descendants
        rather than any PID guards against PID reuse after a restart.
        """
        alive = set()
        try:
            children = psutil.Process().children(recursive=True)
        except psutil.Error:
            return alive
        for proc in children:
            try:
                if proc.status() != psutil.STATUS_ZOMBIE:
                    alive.add(proc.pid)
            except psutil.Error:
                pass
        return alive

    def running_job(self, job_definition_id: str) -> str | None:
        """Id of a run of this definition that is still executing, else None.

        Runs whose status says unfinished but whose process is gone (OOM kill,
        server restart) are marked FAILED (STOPPING → STOPPED) so they stop
        looking like they're running and become eligible for retention.
        """
        alive = self._live_child_pids()
        with self.db_session() as session:
            rows = (
                session.query(Job.job_id, Job.pid, Job.status)
                .filter(
                    Job.job_definition_id == job_definition_id,
                    Job.status.notin_([Status.COMPLETED.value, Status.FAILED.value]),
                )
                .all()
            )
            running = next((job_id for job_id, pid, _ in rows if pid in alive), None)

            unfinished = {s.value for s in UNFINISHED_STATUSES}
            dead = [
                (job_id, status)
                for job_id, pid, status in rows
                if pid not in alive and str(status) in unfinished
            ]
            for job_id, status in dead:
                stopping = str(status) == Status.STOPPING.value
                session.query(Job).filter(Job.job_id == job_id).update(
                    {
                        "status": (Status.STOPPED if stopping else Status.FAILED).value,
                        "status_message": (
                            None if stopping else
                            "Run ended without reporting a result "
                            "(process killed or server restarted)."
                        ),
                    }
                )
            if dead:
                session.commit()
                logger.warning(
                    "MarimoScheduler: marked %d dead runs of %s as finished: %s",
                    len(dead), job_definition_id, [j for j, _ in dead],
                )
        return running

    # ── retention ─────────────────────────────────────────────────────────────

    def keep_runs_for(self, definition) -> int:
        raw = (definition.parameters or {}).get(KEEP_RUNS_PARAM)
        if raw is None or raw == "":
            return self.keep_runs
        try:
            return max(int(float(raw)), 0)
        except (TypeError, ValueError):
            logger.warning(
                "MarimoScheduler: ignoring invalid %s=%r on definition %s",
                KEEP_RUNS_PARAM, raw, definition.job_definition_id,
            )
            return self.keep_runs

    def maybe_prune_runs(self, job_definition_id: str) -> list[str]:
        """prune_runs, at most once per retention_interval per definition."""
        last = self.__dict__.setdefault("_last_pruned", {})
        now = time.monotonic()
        if now - last.get(job_definition_id, float("-inf")) < self.retention_interval:
            return []
        last[job_definition_id] = now
        return self.prune_runs(job_definition_id)

    def prune_runs(self, job_definition_id: str) -> list[str]:
        """Delete a definition's finished runs beyond its retention limits.

        Only COMPLETED, FAILED and STOPPED runs are considered, so a run that is
        queued or still executing is never touched. Rows go in bulk; folders are
        removed on a background thread. Returns the deleted job ids.
        """
        definition = self.get_job_definition(job_definition_id)
        keep = self.keep_runs_for(definition)
        cutoff = (
            (time.time() - self.keep_days * 86400) * 1000 if self.keep_days > 0 else None
        )
        if keep <= 0 and cutoff is None:
            return []

        with self.db_session() as session:
            rows = (
                session.query(Job.job_id, Job.create_time)
                .filter(
                    Job.job_definition_id == job_definition_id,
                    Job.status.in_([s.value for s in FINISHED_STATUSES]),
                )
                .order_by(Job.create_time.desc())
                .all()
            )

        doomed = [
            job_id
            for i, (job_id, create_time) in enumerate(rows)
            if (keep > 0 and i >= keep)
            or (cutoff is not None and create_time is not None and create_time < cutoff)
        ]
        if not doomed:
            return []

        with self.db_session() as session:
            for start in range(0, len(doomed), _DELETE_CHUNK):
                chunk = doomed[start : start + _DELETE_CHUNK]
                session.query(Job).filter(Job.job_id.in_(chunk)).delete(
                    synchronize_session=False
                )
            session.commit()

        logger.info(
            "MarimoScheduler: retention deleted %d of %d finished runs of %s",
            len(doomed), len(rows), job_definition_id,
        )
        remove_dirs_in_background([os.path.join(self.staging_path, j) for j in doomed])
        return doomed

    # ── non-blocking deletes ──────────────────────────────────────────────────

    def delete_job(self, job_id: str) -> None:
        with self.db_session() as session:
            job = session.query(Job).filter(Job.job_id == job_id).one()
            in_progress = Status(job.status) == Status.IN_PROGRESS
        if in_progress:
            self.stop_job(job_id)

        with self.db_session() as session:
            session.query(Job).filter(Job.job_id == job_id).delete()
            session.commit()

        remove_dirs_in_background([os.path.join(self.staging_path, job_id)])

    def delete_job_definition(self, job_definition_id: str) -> None:
        with self.db_session() as session:
            rows = (
                session.query(Job.job_id, Job.status)
                .filter(Job.job_definition_id == job_definition_id)
                .all()
            )
        job_ids = [job_id for job_id, _ in rows]
        for job_id, status in rows:
            if Status(status) == Status.IN_PROGRESS:
                self.stop_job(job_id)

        with self.db_session() as session:
            session.query(Job).filter(Job.job_definition_id == job_definition_id).delete(
                synchronize_session=False
            )
            schedule = (
                session.query(JobDefinition.schedule)
                .filter(JobDefinition.job_definition_id == job_definition_id)
                .scalar()
            )
            session.query(JobDefinition).filter(
                JobDefinition.job_definition_id == job_definition_id
            ).delete(synchronize_session=False)
            session.commit()

        if self.task_runner and schedule:
            self.task_runner.delete_job_definition(job_definition_id)

        logger.info(
            "MarimoScheduler: deleted definition %s and %d runs; removing staging folders",
            job_definition_id, len(job_ids),
        )
        remove_dirs_in_background(
            [os.path.join(self.staging_path, j) for j in job_ids]
            + [os.path.join(self.staging_path, job_definition_id)]
        )

    # ── fixes ─────────────────────────────────────────────────────────────────

    def update_job_definition(self, job_definition_id: str, model) -> None:
        """
        Override to fix a jupyter-scheduler bug where output_formats, parameters
        and tags are silently ignored when schedule/timezone/active are unchanged.

        We apply those fields directly, then call the parent for everything else.
        """
        extra = {}
        if model.output_formats is not None:
            extra['output_formats'] = model.output_formats
        if model.parameters is not None:
            extra['parameters'] = model.parameters
        if model.tags is not None:
            extra['tags'] = model.tags
        if model.name is not None:
            extra['name'] = model.name

        if extra:
            with self.db_session() as session:
                session.query(JobDefinition).filter(
                    JobDefinition.job_definition_id == job_definition_id
                ).update(extra)
                session.commit()
            logger.debug("MarimoScheduler: applied extra fields %s to %s", list(extra), job_definition_id)

        # Let the parent handle schedule/timezone/active/task_runner
        super().update_job_definition(job_definition_id, model)

        input_uri = getattr(model, "input_uri", None)
        if isinstance(input_uri, str) and input_uri:
            write_source_marker(
                self.staging_path, job_definition_id, self._relative_to_root(input_uri)
            )

    def copy_input_file(self, input_uri: str, copy_to_path: str) -> None:
        # Ensure target directory exists
        os.makedirs(os.path.dirname(copy_to_path), exist_ok=True)

        # Resolve the actual source path
        # When triggered from a definition, input_uri is an absolute staging
        # path that doesn't exist yet. Detect this and fall back to the real
        # notebook by extracting input_filename from copy_to_path.
        if os.path.isabs(input_uri):
            source = input_uri
        else:
            source = os.path.join(self.root_dir, input_uri)

        if not os.path.exists(source):
            # Extract the relative input_filename from copy_to_path by
            # stripping the staging_path + job_id prefix:
            # copy_to_path = {staging_path}/{job_id}/{input_filename}
            rel = os.path.relpath(copy_to_path, self.staging_path)
            # rel = {job_id}/{input_filename} — strip the first component
            parts = rel.split(os.sep, 1)
            if len(parts) == 2:
                fallback = os.path.join(self.root_dir, parts[1])
                if os.path.exists(fallback):
                    logger.debug(
                        "MarimoScheduler: source '%s' not found, using '%s'",
                        source, fallback,
                    )
                    source = fallback

        if not os.path.exists(source):
            raise FileNotFoundError(
                f"Cannot find notebook to copy: tried '{source}'. "
                f"Check that the notebook path is relative to the JupyterLab root directory."
            )

        import shutil
        shutil.copy2(source, copy_to_path)
