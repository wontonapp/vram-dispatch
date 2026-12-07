"""NVML 采样：把显存按进程分到 managed（自己的 Runner 及其子进程）与 external。

容器里的 Runner 不是 worker 的子进程，NVML 只能看到容器内的宿主 PID，PID 分类会漏；
因此另有一套“加载前后 used 差值”的估算兜底，两法取大作为 managed，external 取剩余。
free 永远用真实 total - used，不从估算反推，避免采信低估后硬起。
"""

from __future__ import annotations

import contextlib
import logging
import os
from collections.abc import Iterable
from dataclasses import dataclass

import pynvml

log = logging.getLogger(__name__)

MIB = 1024 * 1024


class NvmlUnavailable(RuntimeError):
    """NVML 初始化失败或设备不可用。"""


@dataclass(frozen=True)
class Sample:
    total_mib: int
    used_mib: int
    managed_mib: int
    external_mib: int
    free_mib: int


def descendants(roots: Iterable[int]) -> set[int]:
    """沿 /proc/<pid>/task/<tid>/children 递归展开进程树。

    children 文件给出的是宿主 PID；容器内进程不在这棵树上，所以只是 managed 的下界。
    """
    seen: set[int] = set()
    stack = [pid for pid in roots if pid > 0]
    while stack:
        pid = stack.pop()
        if pid in seen:
            continue
        seen.add(pid)
        try:
            tids = os.listdir(f"/proc/{pid}/task")
        except OSError:
            continue
        for tid in tids:
            try:
                with open(f"/proc/{pid}/task/{tid}/children", encoding="ascii") as fh:
                    kids = fh.read().split()
            except OSError:
                continue
            stack.extend(int(k) for k in kids if k.isdigit())
    return seen


def _decode_name(raw: object) -> str:
    if isinstance(raw, bytes):
        return raw.decode("utf-8", "replace")
    return str(raw)


class NvmlProbe:
    """单卡采样器。driver 可注入，测试不需要显卡。"""

    def __init__(self, gpu_index: int = 0, driver: object = pynvml) -> None:
        self.gpu_index = gpu_index
        self._driver = driver
        self._handle: object | None = None
        self._name = ""
        self._baseline_used_mib: int | None = None
        self._managed_floor_mib = 0

    def open(self) -> None:
        driver = self._driver
        try:
            driver.nvmlInit()  # type: ignore[attr-defined]
            self._handle = driver.nvmlDeviceGetHandleByIndex(self.gpu_index)  # type: ignore[attr-defined]
            self._name = _decode_name(driver.nvmlDeviceGetName(self._handle))  # type: ignore[attr-defined]
        except Exception as exc:  # NVML 抛的是各种 NVMLError 子类
            raise NvmlUnavailable(f"NVML 初始化失败（GPU 索引 {self.gpu_index}）：{exc}") from exc

    def close(self) -> None:
        self._handle = None
        # 已 shutdown 或驱动缺失，无关紧要
        with contextlib.suppress(Exception):
            self._driver.nvmlShutdown()  # type: ignore[attr-defined]

    @property
    def name(self) -> str:
        return self._name or "unknown GPU"

    def _require_handle(self) -> object:
        if self._handle is None:
            raise NvmlUnavailable("NVML 尚未初始化")
        return self._handle

    def _processes(self) -> dict[int, int]:
        """pid → 显存 MiB。两类进程表都查，取并集。"""
        driver = self._driver
        handle = self._require_handle()
        found: dict[int, int] = {}
        for getter_name in (
            "nvmlDeviceGetComputeRunningProcesses",
            "nvmlDeviceGetGraphicsRunningProcesses",
        ):
            getter = getattr(driver, getter_name, None)
            if getter is None:
                continue
            try:
                procs = getter(handle)
            except Exception as exc:  # NVMLError_NotSupported 等
                log.debug("%s 不可用：%s", getter_name, exc)
                continue
            for proc in procs:
                used = getattr(proc, "usedGpuMemory", None)
                # usedGpuMemory 可能是 None（驱动没提供），不知道就按 0 计入，宁可低估。
                used_mib = int(used) // MIB if used else 0
                found[int(proc.pid)] = used_mib
        return found

    def used_mib(self) -> int:
        mem = self._driver.nvmlDeviceGetMemoryInfo(self._require_handle())  # type: ignore[attr-defined]
        return int(mem.used) // MIB

    def sample(self, managed_roots: Iterable[int] = ()) -> Sample:
        handle = self._require_handle()
        mem = self._driver.nvmlDeviceGetMemoryInfo(handle)  # type: ignore[attr-defined]
        total_mib = int(mem.total) // MIB
        used_mib = int(mem.used) // MIB
        managed_pids = descendants(managed_roots)
        by_pid = self._processes()
        pid_managed = sum(used for pid, used in by_pid.items() if pid in managed_pids)
        # 容器 Runner：PID 方法看不到，靠差值兜底；两法取大，保证 managed 不低估。
        managed_mib = max(pid_managed, self._managed_floor_mib)
        managed_mib = min(managed_mib, used_mib)
        return Sample(
            total_mib=total_mib,
            used_mib=used_mib,
            managed_mib=managed_mib,
            external_mib=max(0, used_mib - managed_mib),
            free_mib=max(0, total_mib - used_mib),
        )

    # 加载前后 used 差值估算：begin 记基线，commit 得增量并落为 floor。
    def begin_load_estimate(self) -> None:
        self._baseline_used_mib = self.used_mib()

    def commit_load_estimate(self) -> int:
        if self._baseline_used_mib is None:
            return self._managed_floor_mib
        delta = max(0, self.used_mib() - self._baseline_used_mib)
        previous = self._managed_floor_mib
        self._managed_floor_mib = max(previous, delta)
        self._baseline_used_mib = None
        if delta > previous:
            log.debug("managed 估算更新：delta=%dMiB", delta)
        return delta

    def clear_managed_floor(self) -> None:
        self._baseline_used_mib = None
        self._managed_floor_mib = 0
