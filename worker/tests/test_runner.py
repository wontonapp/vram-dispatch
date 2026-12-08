"""Runner：SSE 解析、中断、崩溃、杀进程组。"""

from __future__ import annotations

import asyncio
import os
import time
from pathlib import Path

import pytest

from conftest import FakeRunner, make_spec, with_url
from dispatch_worker.runner import (
    Runner,
    RunnerConfig,
    RunnerCrashed,
    RunnerError,
    RunnerManager,
    inject_cidfile,
)


def make_runner(fake: FakeRunner, model_key: str = "m1") -> Runner:
    return Runner(with_url(make_spec(model_key), fake.url))


async def collect(runner: Runner, job_id: str = "job_1") -> list[tuple[str, dict]]:
    events = []
    job = {"jobId": job_id, "modelKey": runner.spec.model_key, "input": {}}
    async for event in runner.stream_run(job):
        events.append((event.kind, event.data))
    return events


async def test_load_and_unload_hit_endpoints():
    fake = FakeRunner(Path("/tmp"), "m1")
    runner = make_runner(fake)
    await runner.load()
    await runner.unload()
    assert fake.calls["load"] == [{"modelKey": "m1"}]
    assert fake.calls["unload"] == [{"modelKey": "m1"}]
    assert runner.url == fake.url
    fake.stop()


async def test_stream_parses_progress_artifact_done():
    fake = FakeRunner(Path("/tmp"), "m1")
    runner = make_runner(fake)
    events = await asyncio.wait_for(collect(runner), 5)
    assert [kind for kind, _ in events] == ["progress", "artifact", "done"]
    assert events[0][1]["progress"] == 0.5
    assert events[1][1]["name"] == "out.bin"
    assert fake.calls["run"][0]["jobId"] == "job_1"
    fake.stop()


async def test_error_event_is_terminal():
    fake = FakeRunner(Path("/tmp"), "m1", behavior="error")
    runner = make_runner(fake)
    events = await asyncio.wait_for(collect(runner), 5)
    assert events[-1][0] == "error"
    assert events[-1][1]["code"] == "runner_crashed"
    fake.stop()


async def test_crash_mid_stream_ends_stream():
    fake = FakeRunner(Path("/tmp"), "m1", behavior="crash")
    runner = make_runner(fake)
    events = await asyncio.wait_for(collect(runner), 5)
    assert [kind for kind, _ in events] == ["progress", "artifact"]
    fake.stop()


async def test_interrupt_releases_hung_stream():
    fake = FakeRunner(Path("/tmp"), "m1", behavior="hang")
    runner = make_runner(fake)

    async def drive() -> list[str]:
        job = {"jobId": "job_9", "modelKey": "m1", "input": {}}
        return [event.kind async for event in runner.stream_run(job)]

    task = asyncio.create_task(drive())
    await asyncio.sleep(0.3)
    await runner.interrupt("job_9")
    kinds = await asyncio.wait_for(task, 5)
    assert kinds[-1] == "done"
    assert fake.calls["interrupt"] == [{"jobId": "job_9"}]
    fake.stop()


async def test_ensure_reports_runner_error_for_missing_url():
    runner = Runner(make_spec("m1"))
    with pytest.raises(RunnerError, match="既没有 url"):
        await runner.ensure()


async def test_spawn_replaces_port_and_kill_group():
    script = (
        "import subprocess, sys, time\n"
        "child = subprocess.Popen(['sleep', '30'])\n"
        "open(sys.argv[2], 'w').write(str(child.pid))\n"
        "time.sleep(30)\n"
    )
    pid_file = Path("/tmp") / f"child-{os.getpid()}-{time.time_ns()}.pid"
    spec = make_spec(
        "local",
        url=None,
        command=["python3", "-c", script, "{port}", str(pid_file)],
        health_sec=2,
    )
    runner = Runner(spec)
    await runner.spawn()
    try:
        assert runner.url is not None
        assert "{port}" not in runner.url
        deadline = time.time() + 5
        while not pid_file.exists() and time.time() < deadline:
            await asyncio.sleep(0.05)
        child_pid = int(pid_file.read_text())
        started = time.monotonic()
        await runner.kill()
        assert time.monotonic() - started < 5
        assert not runner.alive
        deadline = time.time() + 5
        while _alive(child_pid) and time.time() < deadline:
            await asyncio.sleep(0.05)
        assert not _alive(child_pid)
    finally:
        await runner.kill()
        pid_file.unlink(missing_ok=True)


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


async def test_crashed_process_reports_runner_crashed_during_health():
    spec = make_spec(
        "dead",
        url=None,
        command=["python3", "-c", "import sys; sys.exit(3)"],
        health_sec=4,
    )
    runner = Runner(spec)
    with pytest.raises(RunnerCrashed, match="退出"):
        await runner.ensure()


async def test_manager_tracks_live_pids():
    command = ["python3", "-c", "import time; time.sleep(30)"]
    spec = make_spec("m1", url=None, command=command, health_sec=2)
    manager = RunnerManager.__new__(RunnerManager)

    manager.config = RunnerConfig(
        reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec}
    )
    manager.runners = {"m1": Runner(spec)}
    runner = manager.get("m1")
    await runner.spawn()
    assert manager.live_pids() == {runner.proc.pid}
    await manager.kill_all()
    assert manager.live_pids() == set()


def test_command_matching_expands_port_and_ignores_cidfile():
    assert RunnerManager._matches(
        ["python3", "r.py", "--port", "1234"], ["python3", "r.py", "--port", "{port}"]
    )
    assert not RunnerManager._matches(
        ["python3", "r.py", "--port", "x"], ["python3", "r.py", "--port", "{port}"]
    )
    assert RunnerManager._matches(
        ["docker", "run", "--cidfile", "/state/a.cid", "--rm", "img"],
        ["docker", "run", "--rm", "img"],
    )
    assert not RunnerManager._matches(
        ["docker", "run", "--cidfile", "/state/a.cid", "other"],
        ["docker", "run", "img"],
    )
    # 用户自配 cidfile：同路径要匹配，不同路径不能当同一个。
    assert RunnerManager._matches(
        ["docker", "run", "--cidfile", "/x", "img"],
        ["docker", "run", "--cidfile", "/x", "img"],
    )
    assert not RunnerManager._matches(
        ["docker", "run", "--cidfile", "/x", "img"],
        ["docker", "run", "--cidfile", "/y", "img"],
    )
    # 只有可执行文件比 basename，其余参数比完整值。
    assert RunnerManager._matches(["/usr/bin/python3", "r.py"], ["python3", "r.py"])
    assert not RunnerManager._matches(
        ["python3", "/opt/runner.py"], ["python3", "/srv/runner.py"]
    )


def test_inject_cidfile_only_for_docker_run():
    path = Path("/state/c.cid")
    assert inject_cidfile(["docker", "run", "--rm", "img"], path) == [
        "docker", "run", "--cidfile", str(path), "--rm", "img",
    ]
    assert inject_cidfile(["python", "x.py"], path) == ["python", "x.py"]
    mine = ["docker", "run", "--cidfile", "/other", "img"]
    assert inject_cidfile(mine, path) == mine


async def test_spawn_clears_stale_cidfile(tmp_path):
    command = ["python3", "-c", "import time; time.sleep(30)"]
    spec = make_spec("m1", url=None, command=command, health_sec=2)
    config = RunnerConfig(reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec})
    manager = RunnerManager(config, tmp_path)
    runner = manager.get("m1")
    assert runner.cid_file is not None
    runner.cid_file.write_text("bogus-container-id\n", encoding="ascii")
    await runner.spawn()
    try:
        assert not runner.cid_file.exists()
        assert runner.alive
    finally:
        await manager.kill_all()


async def test_reap_stale_expands_port_placeholder(tmp_path):
    command = ["python3", "-c", "import time; time.sleep(30)", "{port}"]
    spec = make_spec("m1", url=None, command=command, health_sec=2)
    config = RunnerConfig(reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec})
    first = RunnerManager(config, tmp_path)
    runner = first.get("m1")
    await runner.spawn()
    second = RunnerManager(config, tmp_path)
    assert await second.reap_stale() == ["m1"]
    await asyncio.wait_for(runner.proc.wait(), 5)
    assert runner.proc.returncode == -9


async def test_reap_stale_requires_a_command(tmp_path):
    spec = make_spec("m1", url="http://127.0.0.1:9", command=None)
    config = RunnerConfig(reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec})
    manager = RunnerManager(config, tmp_path)
    (tmp_path / "runner-m1.pid").write_text(f"{os.getpid()}\n", encoding="ascii")
    assert await manager.reap_stale() == []
    assert not (tmp_path / "runner-m1.pid").exists()


async def test_reap_stale_kills_leftover_runner(tmp_path):
    """上一条 worker 留下的进程和 pid 文件必须清掉，新 worker 才能从干净状态准入。"""
    command = ["python3", "-c", "import time; time.sleep(30)"]
    spec = make_spec("m1", url=None, command=command, health_sec=2)
    config = RunnerConfig(reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec})
    first = RunnerManager(config, tmp_path)
    runner = first.get("m1")
    await runner.spawn()
    assert (tmp_path / "runner-m1.pid").exists()

    second = RunnerManager(config, tmp_path)
    assert await second.reap_stale() == ["m1"]
    await asyncio.wait_for(runner.proc.wait(), 5)
    assert runner.proc.returncode == -9
    assert not (tmp_path / "runner-m1.pid").exists()
    assert await second.reap_stale() == []


async def test_reap_stale_skips_reused_pid(tmp_path):
    spec = make_spec("m1", url=None, command=["not-this-process"], health_sec=2)
    config = RunnerConfig(reserve_mib=0, gpu_index=0, idle_release_sec=0, runners={"m1": spec})
    manager = RunnerManager(config, tmp_path)
    (tmp_path / "runner-m1.pid").write_text(f"{os.getpid()}\n", encoding="ascii")
    assert await manager.reap_stale() == []
    os.kill(os.getpid(), 0)
    assert not (tmp_path / "runner-m1.pid").exists()
