"""准入五种情形与退让顺序。"""

from __future__ import annotations

import pytest

from conftest import FakeProbe, make_spec
from dispatch_worker.admission import Admission, Outcome, Policy, Pool, Registry


class Harness:
    def __init__(self, probe: FakeProbe, *specs, reserve_mib: int = 1000) -> None:
        self.probe = probe
        self.pool = Pool()
        self.registry = Registry(specs)
        self.loaded: list[str] = []
        self.unloaded: list[str] = []
        self.admission = Admission(
            registry=self.registry,
            pool=self.pool,
            probe=probe,
            load=self.load,
            unload=self.unload,
            reclaim_timeout_sec=0.05,
            reclaim_poll_sec=0.005,
        )
        self.admission.reserve_mib = reserve_mib

    async def load(self, model_key: str) -> None:
        self.loaded.append(model_key)
        spec = self.registry.get(model_key)
        self.probe.used_mib += spec.need_mib + 10

    async def unload(self, model_key: str) -> None:
        self.unloaded.append(model_key)
        spec = self.registry.get(model_key)
        self.probe.used_mib -= spec.need_mib + 10


async def test_loaded_model_with_enough_headroom_accepts():
    probe = FakeProbe(used_mib=5000)
    h = Harness(probe, make_spec())
    h.pool.mark_loaded(make_spec())
    assert await h.admission.admit("m1") is Outcome.ACCEPTED
    assert h.loaded == []
    assert h.unloaded == []


async def test_loaded_model_without_headroom_reports_insufficient():
    # total 30000，need 1000、headroom 500、reserve 1000 → 需要 free ≥ 1500
    probe = FakeProbe(total_mib=10000, used_mib=9500)
    h = Harness(probe, make_spec())
    h.pool.mark_loaded(make_spec())
    assert await h.admission.admit("m1") is Outcome.INSUFFICIENT
    assert h.unloaded == []


async def test_switch_model_unloads_idle_then_loads():
    probe = FakeProbe(total_mib=30000, used_mib=9000)
    a = make_spec("m_old", need_mib=8000)
    b = make_spec("m1", need_mib=15000)
    h = Harness(probe, a, b)
    h.pool.mark_loaded(a)
    assert await h.admission.admit("m1") is Outcome.ACCEPTED
    assert h.unloaded == ["m_old"]
    assert h.loaded == ["m1"]
    assert h.pool.is_loaded("m1")


async def test_switch_model_insufficient_even_after_unload():
    # 外部进程占满，卸掉自己的也放不下
    probe = FakeProbe(total_mib=30000, used_mib=29800)
    a = make_spec("m_old", need_mib=9000)
    b = make_spec("m1", need_mib=15000)
    h = Harness(probe, a, b)
    h.pool.mark_loaded(a)
    assert await h.admission.admit("m1") is Outcome.INSUFFICIENT
    assert h.unloaded == ["m_old"]
    assert h.loaded == []


async def test_oversized_growth_preempts():
    probe = FakeProbe(total_mib=40000, used_mib=1000)
    spec = make_spec("m1", need_mib=10000, runtime_headroom_mib=500)
    h = Harness(probe, spec)

    async def greedy_load(model_key: str) -> None:
        h.loaded.append(model_key)
        probe.used_mib += 20000  # 比 need + headroom 多

    h.admission.load = greedy_load
    assert await h.admission.admit("m1") is Outcome.PREEMPTED
    assert h.unloaded == ["m1"]
    assert h.pool.keys() == []


async def test_running_models_not_unloaded():
    probe = FakeProbe(used_mib=29000)
    a = make_spec("m_old", need_mib=8000)
    b = make_spec("m1", need_mib=2000)
    h = Harness(probe, a, b)
    h.pool.mark_loaded(a)
    h.pool.mark_running("m_old")
    assert await h.admission.admit("m1") is Outcome.INSUFFICIENT
    assert h.unloaded == []


def test_unload_order_prefers_non_resident_then_resident():
    pool = Pool()
    resident = make_spec("resident", policy=Policy.RESIDENT)
    on_demand = make_spec("ondemand", policy=Policy.ON_DEMAND)
    ephemeral = make_spec("ephemeral", policy=Policy.EPHEMERAL)
    pool.mark_loaded(resident)
    pool.mark_loaded(on_demand)
    pool.mark_loaded(ephemeral)
    order = [spec.model_key for spec in pool.unload_order()]
    assert order[-1] == "resident"
    assert set(order[:2]) == {"ondemand", "ephemeral"}
    running = make_spec("busy")
    pool.mark_loaded(running)
    pool.mark_running("busy")
    assert "busy" not in [spec.model_key for spec in pool.unload_order()]


def test_idle_and_ephemeral_selection():
    pool = Pool()
    on_demand = make_spec("ondemand")
    resident = make_spec("resident", policy=Policy.RESIDENT)
    ephemeral = make_spec("ephemeral", policy=Policy.EPHEMERAL)
    for spec in (on_demand, resident, ephemeral):
        pool.mark_loaded(spec)
    pool.loaded["ondemand"].last_used_at -= 1000
    pool.loaded["resident"].last_used_at -= 1000
    assert [s.model_key for s in pool.idle_over(10)] == ["ondemand"]
    assert [s.model_key for s in pool.ephemeral_loaded()] == ["ephemeral"]
    pool.mark_running("ephemeral")
    assert pool.ephemeral_loaded() == []


async def test_unknown_model_raises():
    h = Harness(FakeProbe(), make_spec())
    with pytest.raises(LookupError, match="未配置"):
        await h.admission.admit("nope")


async def test_release_clears_floor_when_pool_empty():
    probe = FakeProbe()
    h = Harness(probe, make_spec())
    h.pool.mark_loaded(make_spec())
    probe.floor_mib = 500
    await h.admission.release_models([make_spec()])
    assert probe.floor_mib == 0


async def test_load_grew_over_limit_because_external_took_vram_reports_insufficient():
    """外部进程在加载期间抢走显存：加载“成功”了但 free 已经低于 reserve，
    这单算放不下，不能报 vram_preempted 烧重试。"""
    probe = FakeProbe(total_mib=30000, used_mib=2000)
    h = Harness(probe, make_spec())

    async def load_steal(model_key: str) -> None:
        h.loaded.append(model_key)
        probe.used_mib += 27500

    h.admission.load = load_steal
    assert await h.admission.admit("m1") is Outcome.INSUFFICIENT
    assert h.unloaded == ["m1"]
    assert h.pool.keys() == []
