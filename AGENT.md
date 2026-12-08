# marimo-jupyter-scheduler — Agent Instructions

## Project overview

A JupyterLab extension that schedules Marimo notebooks (.py files) from within JupyterLab.
Built on top of `jupyter-scheduler` (provides SQLAlchemy job store, APScheduler cron engine, REST API).
Our layer adds Marimo execution, YAML config-as-code, and an enhanced dashboard UI.

## Key architecture

- **`jupyter-scheduler`** handles: job CRUD, SQLite/PostgreSQL storage, APScheduler cron, base REST API.
- **We override** execution, environment, task runner, and scheduler classes. These ship with the package: `jupyter-config/jupyter_server_config.py` is installed as shared-data to `{sys.prefix}/etc/jupyter/jupyter_server_config.py`. They cannot go in `jupyter-config/server-config/*.json` — jupyter_server reads that directory with `ExtensionConfigManager`, which picks up only `jpserver_extensions` and ignores all other traits.

```python
c.SchedulerApp.scheduler_class        = "marimo_jupyter_scheduler.scheduler.MarimoScheduler"
c.Scheduler.execution_manager_class   = "marimo_jupyter_scheduler.executor.RoutingExecutionManager"
c.Scheduler.task_runner_class         = "marimo_jupyter_scheduler.task_runner.FixedTaskRunner"
c.SchedulerApp.environment_manager_class = "marimo_jupyter_scheduler.environment.MarimoEnvironmentManager"
```

## Python package — `marimo_jupyter_scheduler/`

| File | Purpose |
|------|---------|
| `executor.py` | `RoutingExecutionManager` — routes by file extension: `.py` → `MarimoExecutionManager`, `.ipynb` → `DefaultExecutionManager` (nbconvert). `MarimoExecutionManager` runs `marimo export html/md` or `python` subprocess; injects params as `MARIMO_PARAM_*` env vars; supports `_last_run`, `_env`, `_python`, `_timeout` special params |
| `scheduler.py` | `MarimoScheduler` — fixes `copy_input_file` (creates staging dir, fallback path) and `update_job_definition` (applies output_formats/parameters/tags/name which jupyter-scheduler silently ignores); runs definitions from the live notebook (`live_input`); non-blocking deletes |
| `task_runner.py` | `FixedTaskRunner` / `FixedCache` — fixes jupyter-scheduler in-memory SQLite threading bug using SQLAlchemy `StaticPool`; `create_job` routes cron runs through `Scheduler.create_job_from_definition` and skips overlapping runs |
| `environment.py` | `MarimoEnvironmentManager` — registers `html`, `script`, `md` as valid output formats |
| `yaml_jobs.py` | YAML parser with `${VAR}` / `${TODAY}` substitution |
| `yaml_watcher.py` | watchdog file watcher — auto-imports `*.marimo-schedule.yml`; startup sync uses `create_only=True` so GUI edits survive restarts |
| `handlers.py` | Extra Tornado endpoints: `/marimo-scheduler/api/v1/dashboard`, `/yaml-import`, `/yaml-files` |

## Frontend — `src/`

| File | Purpose |
|------|---------|
| `index.ts` | Plugin entry point, registers launcher icon (`LabIcon` with inline SVG) |
| `dashboard.tsx` | Main React dashboard: definitions table, job runs table, YAML editor tab |
| `api.ts` | TypeScript API client |
| `components/DefinitionEditor.tsx` | Inline YAML editor for job definitions; minimal line-by-line YAML parser |
| `components/JobsTable.tsx` | Job runs table with expandable error rows |
| `components/StatusBadge.tsx` | Status badge with JP CSS variable colours |
| `style/index.css` | All styles using `--jp-*` CSS variables (no hardcoded hex) |

## YAML schedule format

```yaml
version: "1"
schedules:
  - name: my-job
    notebook: notebooks/report.py
    cron: "*/10 * * * *"
    timezone: "Europe/Berlin"
    output_formats:
      - html        # marimo export html
      # - script    # python <notebook.py> (no output file)
      # - md        # marimo export md
    parameters:
      date: "${TODAY}"          # substituted at import time
      _last_run: "LAST_RUN_AT"  # injects last COMPLETED run's end_time as MARIMO_PARAM_LAST_RUN_AT
      _python: "/path/to/venv/bin/python"  # optional interpreter override
      _timeout: "3600"          # subprocess timeout in seconds
    tags:
      - daily
    enabled: true
    max_kept_outputs: 100       # finished runs to keep (stored as _keep_runs); default: server keep_runs
```

Auto-detected on startup: any `*.marimo-schedule.yml` file in the workspace. Startup sync is `create_only=True` — existing DB definitions are not overwritten (GUI edits survive restarts).

## Special executor parameters

| Parameter | Behaviour |
|-----------|-----------|
| `_last_run: "<NAME>"` | Injects last COMPLETED run's `end_time` as `MARIMO_PARAM_<NAME>` (ISO-8601 UTC). Not set on first run. |
| `_env: {KEY: value}` | Injected as plain env vars (no prefix) |
| `_python: "/path"` | Overrides Python interpreter / marimo binary |
| `_timeout: 3600` | subprocess timeout in seconds |
| `_keep_runs: 100` | Retention: finished runs of this definition to keep (`0` = keep all). Read by `MarimoScheduler.prune_runs`, not the executor. Note: for `.ipynb` definitions jupyter-scheduler also injects it into the notebook as a variable (harmless). |

## Retention

jupyter-scheduler never deletes old runs. `MarimoScheduler` prunes after each run a definition creates (at most once per `retention_interval`, default 600 s, per definition): finished runs (COMPLETED/FAILED/STOPPED) beyond `keep_runs` (default 1000) or older than `keep_days` (default 0 = off) are deleted, rows in bulk and folders on a background thread. Queued/running runs are never touched. Configure with `c.MarimoScheduler.keep_runs`, `c.MarimoScheduler.keep_days`; per definition with `_keep_runs`.

## Build & run

```bash
source .venv/bin/activate
jlpm run build:lib && jlpm run build:labextension:dev   # frontend
pip install -e ".[dev]"                                  # Python package
jupyter lab                                              # start server
```

## Known quirks / bugs worked around

- **jupyter-scheduler `update_job_definition` bug**: silently ignores `output_formats`, `parameters`, `tags` if `schedule`/`timezone`/`active` are unchanged → fixed in `MarimoScheduler.update_job_definition`.
- **In-memory SQLite threading bug in `Cache`**: fixed with `StaticPool` in `FixedCache`.
- **`validate()` called as unbound method** with 3 args in jupyter-scheduler 2.12 → fixed with `*args`.
- **`copy_input_file` staging directory**: fsspec doesn't create parent dirs → fixed in `MarimoScheduler.copy_input_file`.
- **Task runner cache populated before YAML watcher inserts**: fixed by calling `task_runner.add_job_definition()` after each upsert, with exponential retry for "no such table" errors.
- **Read-only scheduler database fails silently**: reads keep working, so the dashboard looks healthy while every write path (job creation, YAML import, status updates) fails; the only symptom is a `create_job` traceback whenever a schedule next happens to fire. Fixed in `db_health.py`, which probes with a real `CREATE TABLE` inside a rolled-back transaction — checking file permissions alone is not enough, because SQLite also needs to create its journal in the *containing directory*. The result is logged at extension load and returned as `db_error` from the dashboard endpoint, which renders a banner. Note the probe uses stdlib `sqlite3` with `isolation_level=None`: under SQLAlchemy, pysqlite issues an implicit COMMIT before DDL and the probe table survives the rollback.
- **Extension `_load_jupyter_server_extension` blocks server startup on large/NFS filesystems**: if the workspace root is a large or slow NFS share, accessing `scheduler.db_url` or starting the watchdog `Observer` on the main thread during extension load causes the server to hang before binding its port — JupyterHub's `http_timeout` then kills the container. Fixed in `__init__.py` by deferring everything after handler registration to a background thread — `_load_jupyter_server_extension` now returns immediately and all DB/filesystem/watchdog work happens in a daemon thread.
- **Scheduled runs used a stale snapshot**: jupyter-scheduler copies the notebook into `{staging_path}/{job_definition_id}/` when a definition is created and runs that copy forever, so edits never took effect. GUI-created definitions also store only the basename, so the original path is lost. Fixed in `MarimoScheduler`: the source path is recorded in `{staging_path}/{job_definition_id}/.marimo-scheduler-source` (on create/update, and by the YAML watcher), and `create_job_from_definition` runs that file. Definitions without a marker use `input_filename` only if it contains a directory (YAML style), since a bare basename could match an unrelated root file. If the live file is missing, the snapshot is used. Disable with `c.MarimoScheduler.live_input = False`.
- **Deleting a definition froze the server (503 from JupyterHub)**: jupyter-scheduler's DELETE handler runs the sync `delete_job_definition` on the event loop, which deletes each run individually (own session/commit + `rmtree`). Every-minute schedules accumulate thousands of runs, so on NFS this blocked for minutes. Fixed by bulk-deleting rows and removing staging folders on a daemon thread; the definition's own staging folder is now removed too.
- **Cron runs bypassed `Scheduler.create_job_from_definition`**: jupyter-scheduler's `TaskRunner.create_job` builds the `CreateJob` itself from the staged snapshot, so any scheduler override of `create_job_from_definition` (live input, retention) only affected manual "Run now". Fixed in `FixedTaskRunner.create_job`, which calls the scheduler.
- **Overlapping runs**: jupyter-scheduler starts a new run even if the previous one is still executing, so a slow every-minute job piles up kernels. `FixedTaskRunner.create_job` skips the run when `MarimoScheduler.running_job()` finds one (`c.MarimoScheduler.skip_overlapping_runs`, default on; manual "Run now" is never skipped). Liveness is by PID among this server's live non-zombie descendants, not status: a fresh job is `STOPPED` until its executor process starts, and an OOM-killed or pre-restart run stays `IN_PROGRESS` forever. Such dead runs are marked `FAILED` (`STOPPING` → `STOPPED`). Assumes one server per scheduler DB — a run started by another server sharing the DB would look dead.
