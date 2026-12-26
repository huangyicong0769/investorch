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
`strategy.py` when accepting a request. It records the original arguments
under `request.json` → `submitted`. The resolved cash and simulation
parameters appear separately in that document. The chosen interpreter
also stays with the accepted job. A later setting change affects new
submissions. Live concurrency limits apply to all future starts.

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
