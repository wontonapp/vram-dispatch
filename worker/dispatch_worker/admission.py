"""准入与退让：只按真实 free 做决定，绝不强行加载。

规则顺序（protocol §6）：
1. 目标模型已加载：free ≥ runtimeHeadroom + reserve 才接单；不够就先卸空闲模型再测。
2. 需要换模型：卸掉所有空闲模型，等显存回落，free ≥ need + reserve 才加载，否则 insufficient。
3. 加载后实测膨胀超过 need + headroom：卸掉并报 vram_preempted。
4. 空闲且 free < reserve：卸空闲模型，非 resident 先卸，resident 最后。
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from enum import StrEnum

from .nvml import NvmlProbe, NvmlUnavailable

log = logging.getLogger(__name__)


class Policy(StrEnum):
    ON_DEMAND = "on_demand"
    RESIDENT = "resident"
    EPHEMERAL = "ephemeral"


class Outcome(StrEnum):
    ACCEPTED = "accepted"
    INSUFFICIENT = "insufficient"
    PREEMPTED = "vram_preempted"
    CANCELLED = "cancelled"


@dataclass(frozen=True)
class ModelSpec:
    model_key: str
    need_mib: int
    runtime_headroom_mib: int
    load_sec_est: int
    policy: Policy
    url: str | None = None
    command: list[str] | None = None
    health_sec: int = 120


class Registry:
    """YAML 里的模型清单，key 是 modelKey。"""

    def __init__(self, specs: Iterable[ModelSpec]) -> None:
        self._specs = {spec.model_key: spec for spec in specs}
        if not self._specs:
            raise ValueError("运行器清单为空：RUNNERS_CONFIG 里 runners 至少写一个")

    def get(self, model_key: str) -> ModelSpec:
        try:
            return self._specs[model_key]
        except KeyError:
            raise LookupError(f"未配置模型 {model_key}") from None

    def __iter__(self):
        return iter(self._specs.values())

    def __len__(self) -> int:
        return len(self._specs)


@dataclass
class LoadedModel:
    spec: ModelSpec
    loaded_at: float
    last_used_at: float
    running: int = 0

    @property
    def idle_for(self) -> float:
        return time.monotonic() - self.last_used_at


@dataclass
class Pool:
    """已加载模型的账本；准入和退让都从这里挑受害者。"""

    loaded: dict[str, LoadedModel] = field(default_factory=dict)

    def is_loaded(self, model_key: str) -> bool:
        return model_key in self.loaded

    def keys(self) -> list[str]:
        return list(self.loaded)

    def mark_loaded(self, spec: ModelSpec) -> None:
        now = time.monotonic()
        self.loaded[spec.model_key] = LoadedModel(spec=spec, loaded_at=now, last_used_at=now)

    def mark_unloaded(self, model_key: str) -> None:
        self.loaded.pop(model_key, None)

    def touch(self, model_key: str) -> None:
        if (item := self.loaded.get(model_key)) is not None:
            item.last_used_at = time.monotonic()

    def mark_running(self, model_key: str) -> None:
        if (item := self.loaded.get(model_key)) is not None:
            item.running += 1
            self.touch(model_key)

    def mark_idle(self, model_key: str) -> None:
        if (item := self.loaded.get(model_key)) is not None:
            item.running = max(0, item.running - 1)
            self.touch(model_key)

    def unload_order(self, exclude: Iterable[str] = ()) -> list[ModelSpec]:
        """可卸的空闲模型：非 resident 按最久未用先卸，resident 垫底。"""
        skip = set(exclude)
        idle = [item for key, item in self.loaded.items() if key not in skip and item.running == 0]
        idle.sort(key=lambda item: (item.spec.policy is Policy.RESIDENT, item.last_used_at))
        return [item.spec for item in idle]

    def idle_over(self, seconds: float) -> list[ModelSpec]:
        return [
            item.spec
            for item in self.loaded.values()
            if (
                item.spec.policy is Policy.ON_DEMAND
                and item.running == 0
                and item.idle_for >= seconds
            )
        ]

    def ephemeral_loaded(self) -> list[ModelSpec]:
        return [
            item.spec
            for item in self.loaded.values()
            if item.spec.policy is Policy.EPHEMERAL and item.running == 0
        ]


Unloader = Callable[[str], Awaitable[None]]
Loader = Callable[[str], Awaitable[None]]


class Admission:
    def __init__(
        self,
        *,
        registry: Registry,
        pool: Pool,
        probe: NvmlProbe,
        load: Loader,
        unload: Unloader,
        reclaim_timeout_sec: float = 10.0,
        reclaim_poll_sec: float = 0.2,
    ) -> None:
        self.registry = registry
        self.pool = pool
        self.probe = probe
        self.load = load
        self.unload = unload
        self.reserve_mib = 0
        self.reclaim_timeout_sec = reclaim_timeout_sec
        self.reclaim_poll_sec = reclaim_poll_sec

    def _free_mib(self) -> int:
        try:
            return self.probe.sample().free_mib
        except NvmlUnavailable:
            raise
        except Exception as exc:  # 其它偶发错误按 0 处理，宁可不接单
            log.warning("显存采样失败，按 free=0 处理：%s", exc)
            return 0

    async def _wait_for_free(self, needed_mib: int) -> bool:
        deadline = time.monotonic() + self.reclaim_timeout_sec
        while True:
            if self._free_mib() >= needed_mib:
                return True
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(self.reclaim_poll_sec)

    async def release_models(self, specs: Iterable[ModelSpec]) -> None:
        for spec in specs:
            before = self._free_mib()
            unloaded = False
            for _ in range(2):
                try:
                    await self.unload(spec.model_key)
                    unloaded = True
                except Exception as exc:  # 卸载失败不阻断后续，显存会再测
                    log.warning("卸载模型 %s 失败：%s", spec.model_key, exc)
                    break
                # 卸载是异步落地的（ComfyUI 先回 200 再放显存）：等 free 涨回来，没涨就再补一次。
                if await self._wait_for_free_rise(before + min(512, max(64, spec.need_mib // 8))):
                    break
            # 外部进程可能瞬间抢回显存，`free` 没涨不代表没卸；成功调过 unload 就销账。
            if unloaded:
                self.pool.mark_unloaded(spec.model_key)
        if not self.pool.loaded:
            self.probe.clear_managed_floor()

    async def _wait_for_free_rise(self, target_mib: int, timeout_sec: float = 1.5) -> bool:
        deadline = time.monotonic() + timeout_sec
        while time.monotonic() < deadline:
            if self._free_mib() >= target_mib:
                return True
            await asyncio.sleep(self.reclaim_poll_sec)
        return self._free_mib() >= target_mib

    async def admit(self, model_key: str) -> Outcome:
        spec = self.registry.get(model_key)
        need = spec.need_mib + self.reserve_mib
        headroom = spec.runtime_headroom_mib + self.reserve_mib

        if self.pool.is_loaded(model_key):
            if self._free_mib() >= headroom:
                return Outcome.ACCEPTED
            # 目标已加载但余量不够：先让其他空闲模型走人，再测一次。
            await self.release_models(self.pool.unload_order(exclude={model_key}))
            if self._free_mib() >= headroom:
                return Outcome.ACCEPTED
            return Outcome.INSUFFICIENT

        await self.release_models(self.pool.unload_order(exclude={model_key}))
        if not await self._wait_for_free(need):
            free = self._free_mib()
            log.info("模型 %s 准入不足：需要 %dMiB，实际 free=%dMiB", model_key, need, free)
            return Outcome.INSUFFICIENT

        self.probe.begin_load_estimate()
        await self.load(model_key)
        grew = self.probe.commit_load_estimate()
        self.pool.mark_loaded(spec)
        limit = spec.need_mib + spec.runtime_headroom_mib
        if grew > limit:
            free = self._free_mib()
            log.warning("模型 %s 加载后实测 %dMiB，超过上限 %dMiB，卸载", model_key, grew, limit)
            await self.release_models([spec])
            # 差值里混着加载期间外部进程吃掉的显存；free 已经低于 reserve 就是被挤了，回队。
            if free < self.reserve_mib:
                return Outcome.INSUFFICIENT
            return Outcome.PREEMPTED
        return Outcome.ACCEPTED
