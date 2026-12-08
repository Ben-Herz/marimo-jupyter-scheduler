"""MarimoScheduler: runs use the live notebook, and deletes don't block."""

from __future__ import annotations

import os
from unittest.mock import MagicMock, patch

import pytest
from jupyter_scheduler.models import CreateJobFromDefinition, Status
from jupyter_scheduler.orm import Job, JobDefinition, create_session, create_tables

from marimo_jupyter_scheduler import scheduler as sched_mod
from marimo_jupyter_scheduler.scheduler import (
    SOURCE_MARKER,
    MarimoScheduler,
    read_source_marker,
    write_source_marker,
)


@pytest.fixture
def scheduler(tmp_path):
    db_url = f"sqlite:///{tmp_path / 'scheduler.sqlite'}"
    create_tables(db_url)
    s = MarimoScheduler.__new__(MarimoScheduler)
    s.root_dir = str(tmp_path / "root")
    s.staging_path = str(tmp_path / "staging")
    s._db_session = create_session(db_url)
    s.task_runner = None
    s.live_input = True
    os.makedirs(s.root_dir)
    return s


def _add_definition(s, def_id="def-1", input_filename="nb.ipynb", **kw):
    with s.db_session() as session:
        session.add(
            JobDefinition(
                job_definition_id=def_id,
                input_filename=input_filename,
                runtime_environment_name="",
                name=def_id,
                output_formats=[],
                schedule="* * * * *",
                timezone="UTC",
                **kw,
            )
        )
        session.commit()


def _add_job(s, job_id, def_id="def-1", status=Status.COMPLETED):
    with s.db_session() as session:
        session.add(
            Job(
                job_id=job_id,
                job_definition_id=def_id,
                input_filename="nb.ipynb",
                runtime_environment_name="",
                status=status,
            )
        )
        session.commit()
    run_dir = os.path.join(s.staging_path, job_id)
    os.makedirs(run_dir, exist_ok=True)
    open(os.path.join(run_dir, "nb.ipynb"), "w").close()


def _run(s, def_id="def-1"):
    """create_job_from_definition, capturing the CreateJob model instead of spawning."""
    with patch.object(MarimoScheduler, "create_job", return_value="job-x") as create_job:
        s.create_job_from_definition(def_id, CreateJobFromDefinition())
    return create_job.call_args.args[0]


def _write(path, text=""):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(text)


# ─── live input ───────────────────────────────────────────────────────────────

def test_marker_roundtrip(tmp_path):
    write_source_marker(str(tmp_path), "def-1", "work/a/nb.ipynb")
    assert read_source_marker(str(tmp_path), "def-1") == "work/a/nb.ipynb"
    assert read_source_marker(str(tmp_path), "missing") is None


def test_gui_definition_runs_live_notebook_via_marker(scheduler):
    """Basename-only definition (as the GUI creates them) + marker → live file."""
    _write(os.path.join(scheduler.root_dir, "work/RIS/nb.ipynb"), "live")
    _add_definition(scheduler, input_filename="nb.ipynb")
    write_source_marker(scheduler.staging_path, "def-1", "work/RIS/nb.ipynb")

    job = _run(scheduler)

    assert job.input_uri == "work/RIS/nb.ipynb"
    assert job.input_filename == "nb.ipynb"
    assert job.job_definition_id == "def-1"


def test_yaml_definition_without_marker_runs_live_notebook(scheduler):
    """YAML definitions store the full relative path, so no marker is needed."""
    _write(os.path.join(scheduler.root_dir, "collabs/x/report_mo.py"))
    _add_definition(scheduler, input_filename="collabs/x/report_mo.py")

    assert _run(scheduler).input_uri == "collabs/x/report_mo.py"


def test_basename_definition_without_marker_keeps_snapshot(scheduler):
    """A same-named file at the root must not silently replace the snapshot."""
    _write(os.path.join(scheduler.root_dir, "nb.ipynb"), "unrelated")
    _add_definition(scheduler, input_filename="nb.ipynb")

    job = _run(scheduler)

    assert job.input_uri == os.path.join(scheduler.staging_path, "def-1", "nb.ipynb")


def test_missing_live_notebook_falls_back_to_snapshot(scheduler, caplog):
    _add_definition(scheduler, input_filename="nb.ipynb")
    write_source_marker(scheduler.staging_path, "def-1", "work/gone/nb.ipynb")

    job = _run(scheduler)

    assert job.input_uri == os.path.join(scheduler.staging_path, "def-1", "nb.ipynb")
    assert "not found" in caplog.text


def test_live_input_disabled_keeps_snapshot(scheduler):
    _write(os.path.join(scheduler.root_dir, "work/RIS/nb.ipynb"))
    _add_definition(scheduler, input_filename="nb.ipynb")
    write_source_marker(scheduler.staging_path, "def-1", "work/RIS/nb.ipynb")
    scheduler.live_input = False

    assert _run(scheduler).input_uri.startswith(scheduler.staging_path)


def test_live_run_copies_current_contents(scheduler):
    """End to end through copy_input_file: the run gets the edited notebook."""
    src = os.path.join(scheduler.root_dir, "work/RIS/nb.ipynb")
    _write(src, "v1")
    _write(os.path.join(scheduler.staging_path, "def-1", "nb.ipynb"), "v1")  # snapshot
    _add_definition(scheduler, input_filename="nb.ipynb")
    write_source_marker(scheduler.staging_path, "def-1", "work/RIS/nb.ipynb")
    _write(src, "v2")  # user edits after scheduling

    job = _run(scheduler)
    target = os.path.join(scheduler.staging_path, "job-x", "nb.ipynb")
    scheduler.copy_input_file(job.input_uri, target)

    assert open(target).read() == "v2"


def test_create_job_definition_records_marker(scheduler):
    model = MagicMock(input_uri="work/RIS/nb.ipynb")
    with patch.object(sched_mod.Scheduler, "create_job_definition", return_value="def-9"):
        assert scheduler.create_job_definition(model) == "def-9"
    assert read_source_marker(scheduler.staging_path, "def-9") == "work/RIS/nb.ipynb"


def test_create_job_definition_records_absolute_uri_relative_to_root(scheduler):
    model = MagicMock(input_uri=os.path.join(scheduler.root_dir, "work/nb.ipynb"))
    with patch.object(sched_mod.Scheduler, "create_job_definition", return_value="def-9"):
        scheduler.create_job_definition(model)
    assert read_source_marker(scheduler.staging_path, "def-9") == "work/nb.ipynb"


# ─── deletes ──────────────────────────────────────────────────────────────────

def _join_cleanup(monkeypatch):
    """Make background removal observable by joining the thread."""
    threads = []
    original = sched_mod.remove_dirs_in_background

    def spy(paths):
        t = original(paths)
        if t:
            threads.append(t)
        return t

    monkeypatch.setattr(sched_mod, "remove_dirs_in_background", spy)
    return lambda: [t.join(5) for t in threads]


def test_delete_job_definition_removes_rows_and_folders(scheduler, monkeypatch):
    join = _join_cleanup(monkeypatch)
    _add_definition(scheduler)
    _add_definition(scheduler, def_id="other")
    write_source_marker(scheduler.staging_path, "def-1", "work/nb.ipynb")
    for i in range(50):
        _add_job(scheduler, f"job-{i}")
    _add_job(scheduler, "keep", def_id="other")

    scheduler.delete_job_definition("def-1")
    join()

    with scheduler.db_session() as session:
        assert session.query(Job).count() == 1
        assert session.query(JobDefinition.job_definition_id).all() == [("other",)]
    assert sorted(os.listdir(scheduler.staging_path)) == ["keep"]


def test_delete_job_definition_does_not_wait_for_folder_removal(scheduler, monkeypatch):
    removed = []
    monkeypatch.setattr(sched_mod, "remove_dirs_in_background", removed.extend)
    _add_definition(scheduler)
    _add_job(scheduler, "job-1")

    scheduler.delete_job_definition("def-1")

    # Rows are gone immediately; folders are handed to the background remover.
    with scheduler.db_session() as session:
        assert session.query(Job).count() == 0
    assert os.path.join(scheduler.staging_path, "job-1") in removed
    assert os.path.isdir(os.path.join(scheduler.staging_path, "job-1"))


def test_delete_job_definition_stops_running_jobs_and_notifies_task_runner(scheduler):
    from jupyter_scheduler.task_runner import BaseTaskRunner

    scheduler.task_runner = MagicMock(spec=BaseTaskRunner)
    _add_definition(scheduler)
    _add_job(scheduler, "running", status=Status.IN_PROGRESS)
    _add_job(scheduler, "done")

    with patch.object(MarimoScheduler, "stop_job") as stop_job:
        scheduler.delete_job_definition("def-1")

    stop_job.assert_called_once_with("running")
    scheduler.task_runner.delete_job_definition.assert_called_once_with("def-1")


def test_delete_job_removes_row_and_folder(scheduler, monkeypatch):
    join = _join_cleanup(monkeypatch)
    _add_definition(scheduler)
    _add_job(scheduler, "job-1")
    _add_job(scheduler, "job-2")

    scheduler.delete_job("job-1")
    join()

    with scheduler.db_session() as session:
        assert [j for (j,) in session.query(Job.job_id)] == ["job-2"]
    assert not os.path.exists(os.path.join(scheduler.staging_path, "job-1"))
    assert os.path.isdir(os.path.join(scheduler.staging_path, "job-2"))


# ─── retention ────────────────────────────────────────────────────────────────

import time as _time


def _add_run(s, job_id, create_time, status=Status.COMPLETED, def_id="def-1"):
    _add_job(s, job_id, def_id=def_id, status=status)
    with s.db_session() as session:
        session.query(Job).filter(Job.job_id == job_id).update({"create_time": create_time})
        session.commit()


def _job_ids(s):
    with s.db_session() as session:
        return sorted(j for (j,) in session.query(Job.job_id))


def test_prune_keeps_newest_finished_runs(scheduler, monkeypatch):
    join = _join_cleanup(monkeypatch)
    scheduler.keep_runs = 3
    _add_definition(scheduler)
    for i in range(6):
        _add_run(scheduler, f"r{i}", create_time=1000 + i)

    deleted = scheduler.prune_runs("def-1")
    join()

    assert sorted(deleted) == ["r0", "r1", "r2"]
    assert _job_ids(scheduler) == ["r3", "r4", "r5"]
    assert not os.path.exists(os.path.join(scheduler.staging_path, "r0"))
    assert os.path.isdir(os.path.join(scheduler.staging_path, "r5"))


def test_prune_never_touches_unfinished_runs(scheduler):
    scheduler.keep_runs = 1
    _add_definition(scheduler)
    _add_run(scheduler, "old-running", 1, status=Status.IN_PROGRESS)
    _add_run(scheduler, "old-queued", 2, status=Status.QUEUED)
    _add_run(scheduler, "old-failed", 3, status=Status.FAILED)
    _add_run(scheduler, "old-stopped", 4, status=Status.STOPPED)
    _add_run(scheduler, "new", 5)

    scheduler.prune_runs("def-1")

    assert _job_ids(scheduler) == ["new", "old-queued", "old-running"]


def test_prune_only_affects_its_definition(scheduler):
    scheduler.keep_runs = 1
    _add_definition(scheduler)
    _add_definition(scheduler, def_id="other")
    _add_run(scheduler, "a1", 1)
    _add_run(scheduler, "a2", 2)
    _add_run(scheduler, "b1", 1, def_id="other")
    _add_run(scheduler, "b2", 2, def_id="other")

    scheduler.prune_runs("def-1")

    assert _job_ids(scheduler) == ["a2", "b1", "b2"]


def test_keep_runs_parameter_overrides_global(scheduler):
    scheduler.keep_runs = 100
    _add_definition(scheduler, parameters={"_keep_runs": "2"})
    for i in range(5):
        _add_run(scheduler, f"r{i}", i)

    scheduler.prune_runs("def-1")

    assert _job_ids(scheduler) == ["r3", "r4"]


def test_keep_runs_zero_parameter_disables_count_limit(scheduler):
    scheduler.keep_runs = 1
    _add_definition(scheduler, parameters={"_keep_runs": "0"})
    for i in range(3):
        _add_run(scheduler, f"r{i}", i)

    assert scheduler.prune_runs("def-1") == []
    assert len(_job_ids(scheduler)) == 3


def test_invalid_keep_runs_parameter_falls_back_to_global(scheduler, caplog):
    scheduler.keep_runs = 1
    _add_definition(scheduler, parameters={"_keep_runs": "lots"})
    _add_run(scheduler, "r0", 0)
    _add_run(scheduler, "r1", 1)

    scheduler.prune_runs("def-1")

    assert _job_ids(scheduler) == ["r1"]
    assert "invalid _keep_runs" in caplog.text


def test_keep_days_deletes_old_runs(scheduler):
    scheduler.keep_runs = 0
    scheduler.keep_days = 7
    now_ms = _time.time() * 1000
    _add_definition(scheduler)
    _add_run(scheduler, "old", now_ms - 8 * 86400_000)
    _add_run(scheduler, "recent", now_ms - 1 * 86400_000)

    scheduler.prune_runs("def-1")

    assert _job_ids(scheduler) == ["recent"]


def test_prune_handles_more_runs_than_sqlite_variable_limit(scheduler, monkeypatch):
    monkeypatch.setattr(sched_mod, "remove_dirs_in_background", lambda paths: None)
    scheduler.keep_runs = 10
    _add_definition(scheduler)
    with scheduler.db_session() as session:
        session.add_all(
            Job(
                job_id=f"r{i:05d}",
                job_definition_id="def-1",
                input_filename="nb.ipynb",
                runtime_environment_name="",
                status=Status.COMPLETED,
                create_time=i,
            )
            for i in range(2500)
        )
        session.commit()

    assert len(scheduler.prune_runs("def-1")) == 2490
    assert len(_job_ids(scheduler)) == 10


def test_scheduled_run_triggers_throttled_prune(scheduler):
    scheduler.keep_runs = 1
    scheduler.retention_interval = 3600
    _add_definition(scheduler)

    with patch.object(MarimoScheduler, "prune_runs", return_value=[]) as prune:
        _run(scheduler)
        _run(scheduler)

    prune.assert_called_once_with("def-1")


def test_prune_failure_does_not_break_scheduling(scheduler, caplog):
    _add_definition(scheduler)
    with patch.object(MarimoScheduler, "prune_runs", side_effect=RuntimeError("boom")), \
         patch.object(MarimoScheduler, "create_job", return_value="job-x"):
        assert scheduler.create_job_from_definition("def-1", CreateJobFromDefinition()) == "job-x"
    assert "retention failed" in caplog.text


# ─── overlap protection ───────────────────────────────────────────────────────

import subprocess
import sys


def _set(s, job_id, **values):
    with s.db_session() as session:
        session.query(Job).filter(Job.job_id == job_id).update(values)
        session.commit()


def _job(s, job_id):
    with s.db_session() as session:
        return session.query(Job.status, Job.status_message).filter(Job.job_id == job_id).one()


def test_running_job_detects_live_process(scheduler, monkeypatch):
    monkeypatch.setattr(MarimoScheduler, "_live_child_pids", staticmethod(lambda: {4242}))
    _add_definition(scheduler)
    _add_job(scheduler, "r1", status=Status.IN_PROGRESS)
    _set(scheduler, "r1", pid=4242)

    assert scheduler.running_job("def-1") == "r1"


def test_just_spawned_run_counts_as_running(scheduler, monkeypatch):
    """create_job leaves status STOPPED until the executor process starts."""
    monkeypatch.setattr(MarimoScheduler, "_live_child_pids", staticmethod(lambda: {4242}))
    _add_definition(scheduler)
    _add_job(scheduler, "r1", status=Status.STOPPED)
    _set(scheduler, "r1", pid=4242)

    assert scheduler.running_job("def-1") == "r1"


def test_finished_runs_with_reused_pid_are_not_running(scheduler, monkeypatch):
    monkeypatch.setattr(MarimoScheduler, "_live_child_pids", staticmethod(lambda: {4242}))
    _add_definition(scheduler)
    _add_job(scheduler, "done", status=Status.COMPLETED)
    _set(scheduler, "done", pid=4242)

    assert scheduler.running_job("def-1") is None


def test_dead_in_progress_run_is_marked_failed(scheduler, monkeypatch):
    monkeypatch.setattr(MarimoScheduler, "_live_child_pids", staticmethod(set))
    _add_definition(scheduler)
    _add_job(scheduler, "orphan", status=Status.IN_PROGRESS)
    _set(scheduler, "orphan", pid=999999)
    _add_job(scheduler, "stopping", status=Status.STOPPING)
    _add_job(scheduler, "old-stopped", status=Status.STOPPED)
    _add_job(scheduler, "done", status=Status.COMPLETED)

    assert scheduler.running_job("def-1") is None

    status, message = _job(scheduler, "orphan")
    assert status == Status.FAILED.value and "without reporting" in message
    assert _job(scheduler, "stopping").status == Status.STOPPED.value
    assert _job(scheduler, "old-stopped") == (Status.STOPPED.value, None)
    assert _job(scheduler, "done").status == Status.COMPLETED.value


def test_running_job_only_looks_at_its_definition(scheduler, monkeypatch):
    monkeypatch.setattr(MarimoScheduler, "_live_child_pids", staticmethod(lambda: {4242}))
    _add_definition(scheduler)
    _add_definition(scheduler, def_id="other")
    _add_job(scheduler, "other-run", def_id="other", status=Status.IN_PROGRESS)
    _set(scheduler, "other-run", pid=4242)

    assert scheduler.running_job("def-1") is None


def test_live_child_pids_sees_real_children():
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        assert proc.pid in MarimoScheduler._live_child_pids()
    finally:
        proc.kill()
        proc.wait()
    assert proc.pid not in MarimoScheduler._live_child_pids()


def test_live_child_pids_ignores_zombies():
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    # Wait for it to exit without reaping it, leaving a zombie.
    import psutil

    deadline = _time.time() + 10
    while _time.time() < deadline:
        try:
            if psutil.Process(proc.pid).status() == psutil.STATUS_ZOMBIE:
                break
        except psutil.NoSuchProcess:
            break
        _time.sleep(0.05)
    try:
        assert proc.pid not in MarimoScheduler._live_child_pids()
    finally:
        proc.wait()
