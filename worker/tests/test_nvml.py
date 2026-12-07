"""NVML 采样：PID 分类、差值兜底、free 用真实值。"""

from __future__ import annotations

import subprocess
import time

import pytest

from dispatch_worker import nvml


class Proc:
    def __init__(self, pid: int, used: int | None) -> None:
        self.pid = pid
        self.usedGpuMemory = used


class Mem:
    def __init__(self, total: int, used: int) -> None:
        self.total = total
        self.used = used


class FakeDriver:
    def __init__(self, total_mib: int = 1000, used_mib: int = 600, procs=()) -> None:
        self.total = total_mib * nvml.MIB
        self.used = used_mib * nvml.MIB
        self.procs = list(procs)
        self.init_calls = 0
        self.shutdown_calls = 0
        self.fail_init = False

    def nvmlInit(self) -> None:
        self.init_calls += 1
        if self.fail_init:
            raise RuntimeError("no driver")

    def nvmlShutdown(self) -> None:
        self.shutdown_calls += 1

    def nvmlDeviceGetHandleByIndex(self, index: int) -> str:
        return f"gpu{index}"

    def nvmlDeviceGetName(self, handle) -> bytes:
        return b"Fake RTX"

    def nvmlDeviceGetMemoryInfo(self, handle) -> Mem:
        return Mem(self.total, self.used)

    def nvmlDeviceGetComputeRunningProcesses(self, handle):
        return self.procs


@pytest.fixture
def fake_descendants(monkeypatch):
    state = {"pids": set()}
    monkeypatch.setattr(nvml, "descendants", lambda roots: set(state["pids"]) | set(roots))
    return state


def test_open_failure():
    probe = nvml.NvmlProbe(0, FakeDriver())
    probe._driver.fail_init = True
    with pytest.raises(nvml.NvmlUnavailable, match="NVML 初始化失败"):
        probe.open()


def test_sample_classifies_managed_and_external(fake_descendants):
    driver = FakeDriver(total_mib=1000, used_mib=600, procs=[Proc(111, 300 * nvml.MIB)])
    fake_descendants["pids"] = {111}
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    sample = probe.sample([111])
    assert sample.managed_mib == 300
    assert sample.external_mib == 300
    assert sample.free_mib == 400
    assert sample.total_mib == 1000


def test_external_processes_not_managed(fake_descendants):
    driver = FakeDriver(total_mib=1000, used_mib=500, procs=[Proc(222, 500 * nvml.MIB)])
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    sample = probe.sample([999])
    assert sample.managed_mib == 0
    assert sample.external_mib == 500


def test_unknown_used_counts_zero(fake_descendants):
    driver = FakeDriver(total_mib=1000, used_mib=100, procs=[Proc(111, None)])
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    assert probe.sample([111]).managed_mib == 0


def test_delta_fallback_takes_conservative_max(fake_descendants):
    driver = FakeDriver(total_mib=1000, used_mib=100)
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    probe.begin_load_estimate()
    driver.used = 400 * nvml.MIB
    assert probe.commit_load_estimate() == 300
    sample = probe.sample([])
    assert sample.managed_mib == 300
    assert sample.external_mib == 100
    # pid 法更高时取 pid 法
    driver.procs = [Proc(111, 350 * nvml.MIB)]
    fake_descendants["pids"] = {111}
    assert probe.sample([111]).managed_mib == 350
    probe.clear_managed_floor()
    assert probe.sample([111]).managed_mib == 350


def test_managed_never_exceeds_used(fake_descendants):
    driver = FakeDriver(total_mib=1000, used_mib=100)
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    probe.begin_load_estimate()
    driver.used = 400 * nvml.MIB
    probe.commit_load_estimate()
    driver.used = 200 * nvml.MIB
    sample = probe.sample([])
    assert sample.managed_mib == 200
    assert sample.external_mib == 0


def test_descendants_walks_children():
    code = "import subprocess,time; subprocess.run(['sleep','5'])"
    parent = subprocess.Popen(["python3", "-c", code])
    try:
        deadline = time.time() + 5
        pids: set[int] = set()
        while time.time() < deadline:
            pids = nvml.descendants([parent.pid])
            if len(pids) >= 2:
                break
            time.sleep(0.02)
        assert parent.pid in pids
        assert len(pids) >= 2
    finally:
        parent.terminate()
        parent.wait(timeout=5)


def test_close_swallows_errors():
    driver = FakeDriver()
    probe = nvml.NvmlProbe(0, driver)
    probe.open()
    probe.close()
    assert driver.shutdown_calls == 1
