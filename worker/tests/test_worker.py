"""Worker 任务编排：准入、租约、取消、崩溃、空闲退让、注册与退出。"""

from __future__ import annotations

import asyncio
import hashlib
import time
from pathlib import Path

import pytest

from conftest import FakeControlPlane, FakeProbe, FakeRunner, make_job, make_runner_cfg, make_spec
from dispatch_worker.admission import Outcome, Policy
from dispatch_worker.main import Config, Worker
from dispatch_worker.runner import Runner, RunnerManager


def make_config(tmp_path: Path) -> Config:
    return Config(
        control_plane_url="http://cp.test",
        token="t",
        worker_id="wkr_" + "a" * 24,
        name="test-worker",
        runners_path=tmp_path / "runners.yaml",
        id_file=tmp_path / "worker-id",
    )


def build(
    tmp_path: Path, cp: FakeControlPlane, probe: FakeProbe, fake_runner: FakeRunner, **spec_kw
):
    spec = make_spec("m1", url=fake_runner.url, **spec_kw)
    cfg = make_config(tmp_path)
    runner_cfg = make_runner_cfg(spec, reserve_mib=1000)
    manager = RunnerManager(runner_cfg)
    worker = Worker(cfg, client=cp.client(), probe=probe, runners=manager, runner_cfg=runner_cfg)
    worker.admission.reclaim_timeout_sec = 0.2
    fake_runner.on_unload = lambda: setattr(probe, "used_mib", max(0, probe.used_mib - 1000))
    worker.admission.reclaim_poll_sec = 0.02
    return worker, spec


async def test_successful_job_uploads_and_completes(tmp_path, caplog):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    worker.lease_sec = 0.001
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["load"] == [{"modelKey": "m1"}]
    assert fake.calls["unload"] == []  # on_demand 不立即卸
    completed = cp.completed[0]
    assert completed["artifacts"][0]["sha256"] == hashlib.sha256(b"image-bytes").hexdigest()
    assert completed["artifacts"][0]["bytes"] == len(b"image-bytes")
    assert completed["metrics"]["runMs"] >= 0
    stages = [body.get("stage") for body in cp.bodies("/lease")]
    assert "running" in stages
    lease = cp.bodies("/lease")[0]
    assert lease["loadedModels"] == []
    assert "freeMib" in lease


async def test_artifact_must_stay_inside_roots(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    worker.cfg.artifact_roots = (tmp_path.resolve(),)
    outside = tmp_path.parent / "outside-artifact.txt"
    outside.write_text("outside", encoding="utf-8")
    link = tmp_path / "escape.bin"
    link.symlink_to(outside)
    try:
        meta = await worker._upload(
            "job_abc", {"name": "out.bin", "mime": "x/y", "path": str(fake.artifact)}
        )
        assert meta["name"] == "out.bin"
        with pytest.raises(OSError, match="不在产物根目录"):
            await worker._upload(
                "job_abc", {"name": "escape.bin", "mime": "x/y", "path": str(link)}
            )
        with pytest.raises(OSError, match="不在产物根目录"):
            await worker._upload("job_abc", {"name": "hosts", "mime": "x/y", "path": "/etc/hosts"})
        with pytest.raises(OSError, match="不合法"):
            await worker._upload(
                "job_abc", {"name": "../x", "mime": "x/y", "path": str(fake.artifact)}
            )
    finally:
        await worker.client.close()
        fake.stop()


async def test_idle_maintenance_survives_nvml_loss(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=5000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.idle_release_sec = 0
    worker.pool.mark_loaded(spec)
    worker.refresh_sample()
    probe.error = True
    try:
        await worker._idle_maintenance()
    finally:
        await worker.client.close()
        fake.stop()
    assert worker.sample is None
    assert worker.state == "error"
    assert not worker._maintenance


async def test_sample_failure_clears_sample_until_recovery(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        assert worker.refresh_sample() is True
        probe.error = True
        assert worker.refresh_sample() is False
        assert worker.sample is None
        assert worker.state == "error"
        probe.error = False
        assert worker.refresh_sample() is True
    finally:
        await worker.client.close()
        fake.stop()


async def test_nvml_loss_during_admit_fails_task_not_queue(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    probe.error = True
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.paths().count("/internal/jobs/job_abc/fail") == 1
    assert cp.paths().count("/internal/jobs/job_abc/insufficient") == 0
    assert cp.bodies("/fail")[0]["code"] == "nvml_unavailable"


async def test_insufficient_when_external_takes_vram(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=29000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake, need_mib=1000)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.paths().count("/internal/jobs/job_abc/insufficient") == 1
    assert probe.used_mib == 29000
    assert fake.calls["load"] == []
    assert worker.burst_count == 1
    assert not cp.completed


async def test_ephemeral_model_unloaded_after_job(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake, policy=Policy.EPHEMERAL)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["unload"] == [{"modelKey": "m1"}]
    assert worker.pool.keys() == []


async def test_lease_cancel_interrupts_and_reports(tmp_path):
    cp = FakeControlPlane()
    cp.lease_responses = [{"cancel": False}, {"cancel": True}]
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="hang")
    worker, _ = build(tmp_path, cp, probe, fake)
    worker.lease_sec = 0.05
    try:
        await asyncio.wait_for(worker._execute(make_job()), 10)
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["interrupt"] == [{"jobId": "job_abc"}]
    assert cp.bodies("/cancelled")[0] == {"reason": "user"}
    assert not cp.completed


async def test_heartbeat_cancel_reaches_running_job(tmp_path):
    cp = FakeControlPlane()
    cp.heartbeat_cancels = ["job_abc"]
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="hang")
    worker, _ = build(tmp_path, cp, probe, fake)
    worker.heartbeat_sec = 0.01
    worker.current = make_job()
    task = asyncio.create_task(worker._heartbeat_loop())
    try:
        await asyncio.wait_for(worker.cancel.wait(), 5)
    finally:
        worker.stop.set()
        await task
        await worker.client.close()
        fake.stop()
    assert worker.cancel.is_set()


async def test_runner_crash_reports_runner_crashed(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="crash")
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    failed = cp.bodies("/fail")[0]
    assert failed["code"] == "runner_crashed"
    assert failed["retryable"] is True


async def test_runner_error_event_maps_to_fail(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="error")
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    failed = cp.bodies("/fail")[0]
    assert failed["code"] == "runner_crashed"
    assert failed["message"] == "炸了"


async def test_job_timeout_interrupts(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="hang")
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await asyncio.wait_for(worker._execute(make_job(timeoutSec=0.2)), 10)
    finally:
        await worker.client.close()
        fake.stop()
    types = [body["code"] for body in cp.bodies("/fail")]
    assert types == ["timeout"]
    assert fake.calls["interrupt"]


async def test_idle_on_demand_unload(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.sample = probe.sample()
    worker.idle_release_sec = 10
    worker.pool.mark_loaded(spec)
    worker.pool.loaded["m1"].last_used_at -= 100
    try:
        await worker._idle_maintenance()
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["unload"] == [{"modelKey": "m1"}]


async def test_resident_not_unloaded_when_idle(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake, policy=Policy.RESIDENT)
    worker.sample = probe.sample()
    worker.idle_release_sec = 10
    worker.pool.mark_loaded(spec)
    worker.pool.loaded["m1"].last_used_at -= 100
    try:
        await worker._idle_maintenance()
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["unload"] == []


async def test_pressure_unloads_nonresident_first(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=29500)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake, policy=Policy.RESIDENT)
    other = make_spec("m2", need_mib=300, policy=Policy.ON_DEMAND, url=fake.url)
    worker.runners.runners["m2"] = Runner(other)
    worker.pool.mark_loaded(spec)
    worker.pool.mark_loaded(other)
    worker.pool.loaded["m1"].last_used_at -= 100
    worker.pool.loaded["m2"].last_used_at -= 100
    worker.sample = probe.sample()
    worker.reserve_mib = 1000
    try:
        await worker._idle_maintenance()
    finally:
        await worker.client.close()
        fake.stop()
    order = [body["modelKey"] for body in fake.calls["unload"]]
    assert order == ["m2", "m1"]


async def test_pressure_keeps_running_model(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=29500)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.pool.mark_loaded(spec)
    worker.pool.mark_running("m1")
    worker.pool.loaded["m1"].last_used_at -= 100
    worker.sample = probe.sample()
    try:
        await worker._idle_maintenance()
    finally:
        await worker.client.close()
        fake.stop()
    assert fake.calls["unload"] == []


async def test_full_run_registers_polls_and_unregisters(tmp_path):
    cp = FakeControlPlane()
    cp.poll_jobs = [make_job()]
    probe = FakeProbe(used_mib=2000)
    probe.open()
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.cfg.runners_path.write_text(
        "reserveMib: 1000\nrunners:\n  - modelKey: m1\n"
        f"    url: {fake.url}\n    needMib: 1000\n    policy: ephemeral\n",
        encoding="utf-8",
    )

    async def watchdog() -> None:
        while not cp.completed:
            await asyncio.sleep(0.02)
        worker.stop.set()

    watch = asyncio.create_task(watchdog())
    try:
        code = await asyncio.wait_for(worker.run(), 15)
    finally:
        watch.cancel()
        await worker.client.close()
        fake.stop()
    assert code == 0
    assert cp.registered is True
    assert cp.unregistered is True
    assert cp.completed


async def test_full_run_protocol_mismatch_exits_one(tmp_path):
    cp = FakeControlPlane()
    cp.register_response["protocol"] = 2
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.cfg.runners_path.write_text(
        "reserveMib: 1000\nrunners:\n  - modelKey: m1\n"
        f"    url: {fake.url}\n    needMib: 1000\n",
        encoding="utf-8",
    )
    try:
        code = await asyncio.wait_for(worker.run(), 15)
    finally:
        await worker.client.close()
        fake.stop()
    assert code == 1
    assert cp.registered is True


async def test_heartbeat_401_exits_one(tmp_path):
    cp = FakeControlPlane()
    cp.heartbeat_status = 401
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.cfg.runners_path.write_text(
        "reserveMib: 1000\nrunners:\n  - modelKey: m1\n"
        f"    url: {fake.url}\n    needMib: 1000\n",
        encoding="utf-8",
    )
    try:
        code = await asyncio.wait_for(worker.run(), 15)
    finally:
        await worker.client.close()
        fake.stop()
    assert code == 1
    assert worker.exit_code == 1


async def test_register_401_exits_one(tmp_path):
    cp = FakeControlPlane()
    cp.register_status = 401
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.cfg.runners_path.write_text(
        "reserveMib: 1000\nrunners:\n  - modelKey: m1\n"
        f"    url: {fake.url}\n    needMib: 1000\n",
        encoding="utf-8",
    )
    try:
        code = await asyncio.wait_for(worker.run(), 15)
    finally:
        await worker.client.close()
        fake.stop()
    assert code == 1


@pytest.mark.parametrize("job_timeout", [30])
async def test_metrics_contain_load_time(tmp_path, job_timeout):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job(timeoutSec=job_timeout))
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.completed[0]["metrics"]["loadMs"] >= 0


async def test_startup_unloads_models_left_by_dead_worker(tmp_path):
    """worker 被 kill -9 后 Runner 还开着、模型还占着显存；新 worker 的账本是空的，
    启动时先把它卸掉，否则每单都 insufficient，任务永远跑不起来。"""
    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=2000)
    fake = FakeRunner(tmp_path)

    def unloaded() -> None:
        probe.used_mib = 2000
        probe.floor_mib = 0

    fake.on_unload = unloaded
    worker, _ = build(tmp_path, cp, probe, fake)
    # 上一轮留下的模型：Runner 里还加载着，显存被它占掉 27000 MiB。
    probe.used_mib = 29000
    probe.floor_mib = 27000
    cp.poll_jobs = [make_job()]
    worker.cfg.runners_path.write_text(
        "reserveMib: 1000\nrunners:\n  - modelKey: m1\n"
        f"    url: {fake.url}\n    needMib: 1000\n",
        encoding="utf-8",
    )

    async def watchdog() -> None:
        while not cp.completed:
            await asyncio.sleep(0.02)
        worker.stop.set()

    watch = asyncio.create_task(watchdog())
    try:
        code = await asyncio.wait_for(worker.run(), 15)
    finally:
        watch.cancel()
        await worker.client.close()
        fake.stop()
    assert code == 0
    assert fake.calls["unload"] == [{"modelKey": "m1"}]
    assert fake.events == ["unload", "load"]
    assert cp.completed


async def test_load_oom_because_vram_shrank_reports_insufficient(tmp_path):
    """准入看的时候显存够，外部进程在加载期间把显存吃光：这单算放不下回队，
    不是任务失败（否则重试次数被白白烧掉）。"""
    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=2000)
    fake = FakeRunner(tmp_path)
    fake.load_status = 500

    def external_takes_vram() -> None:
        probe.used_mib = 29600

    fake.on_load = external_takes_vram
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.paths().count("/internal/jobs/job_abc/insufficient") == 1
    assert cp.paths().count("/internal/jobs/job_abc/fail") == 0
    assert worker.pool.keys() == []
    assert worker.burst_count == 1


async def test_unload_drops_ledger_even_if_external_steals_memory(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=5000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    fake.on_unload = None
    worker.pool.mark_loaded(spec)
    try:
        await worker.admission.release_models([spec])
    finally:
        await worker.client.close()
        fake.stop()
    assert len(fake.calls["unload"]) == 2
    assert worker.pool.keys() == []


async def test_unload_exception_keeps_ledger(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=5000)
    fake = FakeRunner(tmp_path)
    fake.unload_status = 500
    worker, spec = build(tmp_path, cp, probe, fake)
    worker.pool.mark_loaded(spec)
    try:
        await worker.admission.release_models([spec])
    finally:
        await worker.client.close()
        fake.stop()
    assert worker.pool.keys() == ["m1"]


async def test_lease_loop_stops_once_cancelled(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    worker.lease_sec = 0.01
    worker.cancel.set()
    task = asyncio.create_task(worker._lease_loop("job_abc"))
    try:
        await asyncio.wait_for(task, 1)
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.paths().count("/internal/jobs/job_abc/lease") == 1


async def test_cancel_during_admission_stops_early(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)

    async def slow_admit(_model_key):
        await asyncio.sleep(5)
        return Outcome.ACCEPTED

    worker.admission.admit = slow_admit
    task = asyncio.create_task(worker._execute(make_job()))
    try:
        await asyncio.sleep(0.05)
        started = time.monotonic()
        worker.cancel.set()
        await asyncio.wait_for(task, 2)
        assert time.monotonic() - started < 1
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.bodies("/cancelled")[0] == {"reason": "user"}


async def test_complete_report_retries_transient_errors(tmp_path):
    cp = FakeControlPlane()
    cp.complete_statuses = [500, 502]
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path)
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.completed


async def test_run_deadline_counts_from_start(tmp_path):
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=2000)
    fake = FakeRunner(tmp_path, behavior="drip")
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await asyncio.wait_for(worker._execute(make_job(timeoutSec=0.3)), 5)
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.bodies("/fail")[0]["code"] == "timeout"


async def test_unload_retried_until_vram_actually_returns(tmp_path):
    """Runner 先回 200 再放显存：free 没涨就补一次 unload，不能只发一次就当卸掉了。"""
    cp = FakeControlPlane()
    probe = FakeProbe(used_mib=5000)
    fake = FakeRunner(tmp_path)
    worker, spec = build(tmp_path, cp, probe, fake)
    calls = 0

    def slow_release() -> None:
        nonlocal calls
        calls += 1
        if calls >= 2:
            probe.used_mib = 2000

    fake.on_unload = slow_release
    worker.pool.mark_loaded(spec)
    try:
        await worker.admission.release_models([spec])
    finally:
        await worker.client.close()
        fake.stop()
    assert len(fake.calls["unload"]) == 2
    assert worker.pool.keys() == []


async def test_load_failure_remembers_vram_taken_back_right_after(tmp_path):
    """失败瞬间显存可能被外部进程立刻抢回：量两次取小的，不能因为一次采样偏高就算任务失败。"""
    import threading

    cp = FakeControlPlane()
    probe = FakeProbe(total_mib=30000, used_mib=2000)
    fake = FakeRunner(tmp_path)
    fake.load_status = 500

    def freed_then_stolen() -> None:
        probe.used_mib = 2500
        threading.Timer(0.2, lambda: setattr(probe, "used_mib", 29000)).start()

    fake.on_load = freed_then_stolen
    worker, _ = build(tmp_path, cp, probe, fake)
    try:
        await worker._execute(make_job())
    finally:
        await worker.client.close()
        fake.stop()
    assert cp.paths().count("/internal/jobs/job_abc/insufficient") == 1
    assert cp.paths().count("/internal/jobs/job_abc/fail") == 0
