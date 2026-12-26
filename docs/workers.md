# Backtest processes and task recovery

## Reproducing the component comparison

Use a disposable directory and Python 3.12. The probe launches Pebble with
`spawn` and terminates its own test parent. Python's resource tracker may
report cleanup of semaphores from that parent.

```sh
tmp=$(mktemp -d)
uv venv "$tmp/a" --python 3.12
uv venv "$tmp/b" --python 3.12
uv pip install --python "$tmp/a/bin/python" pebble==5.2.3 aiojobs==1.4.0 anyio==4.16.0
touch "$tmp/b/lib/python3.12/site-packages/only_in_b.py"
uv run --no-project --python "$tmp/a/bin/python" scripts/probe_workers.py "$tmp/b/bin/python"
```

Observed on arm64 macOS, CPython 3.12.10, with the versions above.

| Trial | Observation |
| --- | --- |
| Pebble, one task per process | Two tasks returned different PIDs. Cancelling one stopped its marker write, and the following task ran. |
| Pebble, alternate Python | A fresh pool with the process-wide executable override reported B's executable but failed to locate B's marker module. B imported it directly. |
| Pebble, owner exit | The running process wrote its delayed marker after the owner was killed. No public live pool resize operation was found. |
| aiojobs, one active and one pending | The next spawn was still blocked after 100 ms. Closing the pending job released the slot. The public limit property was read-only. |
| aiojobs + AnyIO | Closing the running job left its B subprocess alive. Explicit kill and wait returned -9. |

An interpreter per job, live limits and immediate rejection would require
another admission layer around both candidates. Core uses the standard
library's ordered dictionary for pending jobs and asyncio subprocesses for
the active jobs. Neither candidate adds a runtime dependency.

## Entry point and engine settings

The service resolves the Core settings and copies the entry point to
`strategy.py` when accepting a request. The chosen interpreter stays with
the accepted job. A later setting change affects new submissions. Live
concurrency limits apply to all future starts.

`request.json` records the original arguments under `submitted`.
`submitted.parameters` contains only the override keys supplied by the
caller, including explicit `null` values. An empty object stays `{}`.
Omitting the entire object records `null`. In the resolved `runtime`,
omitted and null fields both inherit the configured value. The resolved
cash appears in `initial_cash`.

RQAlpha 6.4.2 ordinarily opens the entry for configuration and again for
execution. The Worker supplies the same verified bytes to both stages.
RQAlpha's strategy loader extension compiles those bytes under the
original Workspace path. This preserves the entry name, line numbers,
strategy configuration and references to adjacent resources. The
strategy directory and Workspace are available to imports. The working
directory is the Workspace. Keep modules, resources, market data and
external RQAlpha settings stable until the run finishes. They remain
live dependencies. Read `engine_runtime.json` for observations after
module initialization and the native log for execution diagnostics.

## Selecting and checking the Worker

Set `backtest.python_executable` to an absolute Python path on the service
host. Reset the key to use the service interpreter. Use a dedicated
environment with the same Core version, Python 3.12–3.14 and RQAlpha
6.4.2. Isolated Python startup ignores user site packages and
`PYTHONPATH`. Install the dependencies in that environment. The
service passes a single command through a private pipe. The process
checks the executable and package versions before importing the
engine. A missing or incompatible environment fails that run.

Inspect `backtest status RUN_ID` for the selected `python_executable`
and the Worker's observed `worker.python_executable`,
`worker.python_version`, `worker.pid`, `worker.core_version` and
`worker.rqalpha_version`. A null worker means the service has no
observation yet. `worker.strategy_sha256` identifies the bytes read by
the Worker. A mismatch with the submitted hash stops execution. Check
the task's `status` for success. The Worker stage alone cannot establish
a successful backtest.

## Queue and recovery

The service atomically replaces `status.json` for each transition.
Accepted jobs start in `QUEUED`, then enter `RUNNING` when a slot is
assigned. The final states are `SUCCEEDED`, `FAILED`, `CANCELLED` and
`INTERRUPTED`. A full queue rejects submissions without allocating a
run. Setting `backtest.max_pending` to zero permits immediate starts
only. Cancelling a waiting job frees its slot. Cancelling a running job
returns after the process exits. A wait timeout or disconnection leaves
the job in its current state.

The service retains process handles and active requests in memory.
History is read from the Workspace. `.investorch-backtests.json`
records the relative output directories used by accepted jobs, including
those before a change to `backtest.artifact_dir`. Keep this file with
the results when moving a Workspace. Before switching directories the
service also records a directory holding legacy results. A read-only
`backtest show` leaves these runs and the Workspace untouched.

The Worker watches its private pipe for owner exit. On Unix it inherits
the open instance locks so another writer cannot take over before exit.
Recovery also acquires an exclusive per-run file lock. A late Worker
checks for `RUNNING` under that same lock before producing output. On
restart the service marks unfinished jobs `INTERRUPTED`. It never queues
them again. Trusted strategies can launch their own processes or write
to other locations. Process isolation does not sandbox strategy code.

## Reproducing the integrated checks

The suite creates isolated temporary roots and a synthetic market bundle.
For an independent B installation, these commands use the locked source
checkout for both environments and add a test module only in B.

```sh
uv sync --locked --dev
tmp=$(mktemp -d)
UV_PROJECT_ENVIRONMENT="$tmp/b" uv sync --locked --no-dev --python 3.12
printf 'shares = 100\n' > "$tmp/b/lib/python3.12/site-packages/only_in_b.py"
INVESTORCH_TEST_WORKER_PYTHON="$tmp/b/bin/python" uv run --locked pytest tests/behavior/test_tasks.py
```

Without that variable, CI builds an offline second interpreter sharing
the installed runtime dependencies and adds its own local module.
Checks cover the 1-running/2-pending case, changes to both limits,
repeated cancellation, completion races, independent interpreters, a
missing package, a modified entry point, changed adjacent files, real
100-share buy and sell fills, and service death during execution.
The local runtime tests exercise macOS. Windows lock, process and
Loopback behavior require separate qualification on Windows.
