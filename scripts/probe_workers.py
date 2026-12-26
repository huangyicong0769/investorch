"""Compare scheduler semantics in two disposable Python installations (see docs/workers.md)."""

import asyncio
import json
import multiprocessing as mp
import os
import subprocess
import sys
import tempfile
import time
from importlib import metadata, util
from pathlib import Path


def _identity():
    return [os.getpid(), sys.executable, util.find_spec("only_in_b") is not None]


def _marker(path):
    path.write_text(str(os.getpid()))
    time.sleep(1.5)
    path.with_suffix(".done").touch()


def _wait(path):
    with_timeout = time.monotonic() + 10
    while not path.exists():
        if time.monotonic() > with_timeout:
            raise TimeoutError(path)
        time.sleep(0.02)


def _pebble(b, folder):
    from pebble import ProcessPool

    context = mp.get_context("spawn")
    with ProcessPool(1, max_tasks=1, context=context) as pool:
        first = pool.schedule(_identity).result(timeout=10)
        second = pool.schedule(_identity).result(timeout=10)
        marker = folder / "cancel"
        job = pool.schedule(_marker, args=(marker,))
        _wait(marker)
        job.cancel()
        sibling = pool.schedule(_identity).result(timeout=10)
        resize = hasattr(pool, "set_max_workers")
    # A fresh spawn context uses a process-global override. Spawn's preparation
    # data still contains the parent's sys.path, which can hide B-only imports.
    mp.set_executable(str(b))
    try:
        with ProcessPool(1, max_tasks=1, context=context) as other:
            alternate = other.schedule(_identity).result(timeout=10)
    finally:
        mp.set_executable(sys.executable)
    orphan = folder / "orphan"
    owner = subprocess.Popen([sys.executable, __file__, "orphan", str(orphan)])
    try:
        _wait(orphan)
    finally:
        owner.kill()
        owner.wait()
    time.sleep(2)
    return {
        "separate_pids": first[0] != second[0],
        "cancel_stopped_writer": not marker.with_suffix(".done").exists(),
        "another_job_ran": sibling[0] != int(marker.read_text()),
        "public_resize": resize,
        "override": alternate,
        "wrote_after_owner_exit": orphan.with_suffix(".done").exists(),
    }


async def _aiojobs(b):
    import aiojobs
    import anyio

    async with aiojobs.Scheduler(limit=1, pending_limit=1) as scheduler:
        started = asyncio.Event()

        async def run():
            nonlocal process
            process = await anyio.open_process([b, "-c", "import only_in_b,time;time.sleep(5)"])
            started.set()
            await process.wait()

        process = None
        job = await scheduler.spawn(run())
        await asyncio.wait_for(started.wait(), 5)
        wait = await scheduler.spawn(asyncio.sleep(0))
        try:
            await asyncio.wait_for(scheduler.spawn(asyncio.sleep(0)), 0.1)
            blocked = False
        except TimeoutError:
            blocked = True
        await wait.close()
        slots = scheduler.pending_count
        await job.close()
        assert process is not None
        alive = process.returncode is None
        if alive:
            process.kill()
        await process.wait()
        await process.aclose()
        return {
            "full_spawn_blocked": blocked,
            "pending_count_after_cancel": slots,
            "public_resize": type(scheduler).limit.fset is not None,
            "process_survived_job_close": alive,
            "explicit_cleanup_returncode": process.returncode,
        }


if __name__ == "__main__":
    if sys.argv[1] == "orphan":
        from pebble import ProcessPool

        with ProcessPool(1, max_tasks=1, context=mp.get_context("spawn")) as probe:
            probe.schedule(_marker, args=(Path(sys.argv[2]),)).result(timeout=10)
    else:
        target = Path(sys.argv[1]).absolute()
        assert not _identity()[2]
        subprocess.run([target, "-I", "-c", "import only_in_b"], check=True)
        print({lib: metadata.version(lib) for lib in ("pebble", "aiojobs", "anyio")})
        with tempfile.TemporaryDirectory() as tmp:
            print(json.dumps(_pebble(target, Path(tmp)), indent=2))
        print(json.dumps(asyncio.run(_aiojobs(target)), indent=2))
