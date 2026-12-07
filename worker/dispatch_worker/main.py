"""dispatch-worker：启动校验、注册、心跳、领单、执行、退出。

一行一条日志，带 job/worker id；控制面 4xx 记原因不静默；401 直接退出 1。
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import os
import re
import signal
import sys
import time
from dataclasses import dataclass
from pathlib import Path

from . import __version__
from .admission import Admission, ModelSpec, Outcome, Pool
from .client import ControlPlane, ControlPlaneError, Unauthorized
from .config import (  # noqa: F401 -- tests and callers use these
    FALLBACK_ID_FILE,
    Config,
    ConfigError,
    generate_worker_id,
    resolve_worker_id,
)
from .nvml import NvmlProbe, NvmlUnavailable, Sample
from .runner import (
    RunnerConfig,
    RunnerCrashed,
    RunnerError,
    RunnerEvent,
    RunnerManager,
    load_config,
)

log = logging.getLogger("dispatch_worker")

PROTOCOL_VERSION = 1
SAMPLE_INTERVAL_SEC = 2.0
ARTIFACT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
SHUTDOWN_GRACE_SEC = 20.0
REGISTER_RETRY_DELAYS = (2.0, 5.0)
HEARTBEAT_RETRY_DELAYS = (2.0, 5.0)

@dataclass
class Progress:
    stage: str = "loading_model"
    progress: float | None = None
    step: int | None = None
    total_steps: int | None = None
    eta_sec: int | None = None
    message: str | None = None

    def payload(self) -> dict:
        out: dict = {"stage": self.stage}
        for key, value in (
            ("progress", self.progress),
            ("step", self.step),
            ("totalSteps", self.total_steps),
            ("etaSec", self.eta_sec),
            ("message", self.message),
        ):
            if value is not None:
                out[key] = value
        return out

    def feed(self, data: dict) -> None:
        self.progress = data.get("progress", self.progress)
        self.step = data.get("step", self.step)
        self.total_steps = data.get("totalSteps", self.total_steps)
        self.eta_sec = data.get("etaSec", self.eta_sec)
        self.message = data.get("message", self.message)


class Worker:
    def __init__(
        self,
        cfg: Config,
        *,
        client: ControlPlane,
        probe: NvmlProbe,
        runners: RunnerManager,
        runner_cfg: RunnerConfig,
    ) -> None:
        self.cfg = cfg
        self.client = client
        self.client.set_worker_id(cfg.worker_id)
        self.probe = probe
        self.runners = runners
        self.pool = Pool()
        self.admission = Admission(
            registry=runner_cfg.registry(),
            pool=self.pool,
            probe=probe,
            load=self.runners.load,
            unload=self.runners.unload,
        )
        self.reserve_mib = runner_cfg.reserve_mib
        self.admission.reserve_mib = self.reserve_mib
        self.idle_release_sec = runner_cfg.idle_release_sec
        self.heartbeat_sec = 5.0
        self.poll_hold_sec = 20.0
        self.lease_sec = 10.0
        self.sample: Sample | None = None
        self.state = "ready"
        self.draining = False
        self.stop = asyncio.Event()
        self.cancel = asyncio.Event()
        self.current: dict | None = None
        self.progress = Progress()
        self.burst_count = 0
        self.exit_code = 0
        self._maintenance = False
        self._sampler: asyncio.Task | None = None
        self._heartbeat: asyncio.Task | None = None
        self._job: asyncio.Task | None = None

    # ---------- 状态与上报 ----------

    def status_payload(self) -> dict:
        sample = self.sample
        return {
            "freeMib": sample.free_mib if sample else 0,
            "usedMib": sample.used_mib if sample else 0,
            "externalUsedMib": sample.external_mib if sample else 0,
            "managedUsedMib": sample.managed_mib if sample else 0,
            "loadedModels": self.pool.keys(),
            "currentModel": self.current["modelKey"] if self.current else None,
            "burstCount": self.burst_count,
            "runningJobs": [self.current["jobId"]] if self.current else [],
            "state": self.state,
        }

    def refresh_sample(self) -> bool:
        try:
            self.sample = self.probe.sample(self.runners.live_pids())
        except Exception as exc:
            if self.state != "error":
                log.warning("worker %s 采样失败：%s", self.cfg.worker_id, exc)
            self.sample = None
            self.state = "error"
            return False
        return True

    def registration_payload(self, runners_cfg: RunnerConfig) -> dict:
        models = []
        for spec in runners_cfg.runners.values():
            models.append(
                {
                    "modelKey": spec.model_key,
                    "needMib": spec.need_mib,
                    "runtimeHeadroomMib": spec.runtime_headroom_mib,
                    "loadSecEst": spec.load_sec_est,
                    "policy": spec.policy.value,
                }
            )
        return {
            "workerId": self.cfg.worker_id,
            "name": self.cfg.name,
            "gpuName": self.probe.name,
            "vramTotalMib": self.sample.total_mib if self.sample else 0,
            "version": __version__,
            "models": models,
        }

    async def _register(self, runners_cfg: RunnerConfig) -> dict:
        delays = list(REGISTER_RETRY_DELAYS)
        while True:
            try:
                return await self.client.register(self.registration_payload(runners_cfg))
            except Unauthorized as exc:
                log.error("worker %s 注册鉴权失败：%s", self.cfg.worker_id, exc)
                raise
            except ControlPlaneError as exc:
                if not delays:
                    raise
                delay = delays.pop(0)
                log.warning("worker %s 注册失败，%ss 后重试：%s", self.cfg.worker_id, delay, exc)
                await asyncio.sleep(delay)

    def _apply_registration(self, resp: dict) -> bool:
        protocol = resp.get("protocol")
        if protocol != PROTOCOL_VERSION:
            log.error(
                "worker %s 控制面协议 %s 与本机 %d 不一致，退出",
                self.cfg.worker_id,
                protocol,
                PROTOCOL_VERSION,
            )
            return False
        self.reserve_mib = int(resp.get("reserveMib", self.reserve_mib))
        self.admission.reserve_mib = self.reserve_mib
        self.heartbeat_sec = float(resp.get("heartbeatSec", self.heartbeat_sec))
        self.poll_hold_sec = float(resp.get("pollHoldSec", self.poll_hold_sec))
        self.lease_sec = float(resp.get("leaseSec", self.lease_sec))
        self.idle_release_sec = float(resp.get("idleReleaseSec", self.idle_release_sec))
        return True

    # ---------- 循环 ----------

    def _restore_state(self) -> None:
        self.state = "draining" if self.draining else "ready"

    async def _heartbeat_loop(self) -> None:
        delays = list(HEARTBEAT_RETRY_DELAYS)
        while not self.stop.is_set():
            try:
                resp = await self.client.heartbeat(self.cfg.worker_id, self.status_payload())
            except Unauthorized as exc:
                log.error("worker %s 心跳鉴权失败：%s", self.cfg.worker_id, exc)
                self.exit_code = 1
                self.stop.set()
                return
            except ControlPlaneError as exc:
                delay = delays.pop(0) if delays else self.heartbeat_sec
                log.warning("worker %s 心跳失败，%ss 后重试：%s", self.cfg.worker_id, delay, exc)
                await self._sleep_interruptible(delay)
                continue
            delays = list(HEARTBEAT_RETRY_DELAYS)
            for job_id in resp.get("cancels", []):
                if self.current and job_id == self.current["jobId"]:
                    log.info("任务 %s 收到心跳取消（worker %s）", job_id, self.cfg.worker_id)
                    self.cancel.set()
            if resp.get("drain") and not self.draining:
                log.info("worker %s 被控制面置为 drain，停止领单", self.cfg.worker_id)
                self.draining = True
                self.state = "draining"
            await self._sleep_interruptible(self.heartbeat_sec)

    async def _sleep_interruptible(self, seconds: float) -> None:
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self.stop.wait(), seconds)

    async def _sample_loop(self) -> None:
        while not self.stop.is_set():
            await self._sleep_interruptible(SAMPLE_INTERVAL_SEC)
            if self.stop.is_set():
                return
            if self.refresh_sample() and self.state == "error":
                self._restore_state()
            try:
                await self._idle_maintenance()
            except NvmlUnavailable:
                self.sample = None
                self.state = "error"

    async def _idle_maintenance(self) -> None:
        if (
            self.current is not None
            or self._maintenance
            or self.sample is None
            or self.state == "error"
        ):
            return
        self._maintenance = True
        try:
            victims: dict[str, ModelSpec] = {}
            for spec in self.pool.ephemeral_loaded() + self.pool.idle_over(self.idle_release_sec):
                victims[spec.model_key] = spec
            if self.sample is not None and self.sample.free_mib < self.reserve_mib:
                # 只在确实不够时退让；按 needMib 预估，够回了就不再动下一个，resident 最后。
                projected = self.sample.free_mib
                for spec in self.pool.unload_order():
                    if projected >= self.reserve_mib:
                        break
                    victims.setdefault(spec.model_key, spec)
                    projected += spec.need_mib
            if not victims:
                return
            log.info(
                "worker %s 空闲退让，卸载 %s（free=%sMiB reserve=%dMiB）",
                self.cfg.worker_id,
                sorted(victims),
                self.sample.free_mib if self.sample else "?",
                self.reserve_mib,
            )
            self.state = "unloading"
            try:
                await self.admission.release_models(victims.values())
            except NvmlUnavailable:
                self.sample = None
                self.state = "error"
                return
            if self.refresh_sample():
                self._restore_state()
        finally:
            self._maintenance = False

    async def _poll_loop(self) -> None:
        while not self.stop.is_set():
            if self.current is not None or self._maintenance or self.draining:
                await self._sleep_interruptible(0.2)
                continue
            resp = await self._poll_once()
            if resp is None:
                if self.stop.is_set():
                    return
                # 瞬时 204 至少退避 100ms，别把控制面和 SQLite 刷满。
                await self._sleep_interruptible(0.1)
                continue
            self._job = asyncio.create_task(self._execute(resp["job"]))
            with contextlib.suppress(asyncio.CancelledError):
                await self._job

    async def _poll_once(self) -> dict | None:
        """长轮询一次；退出信号会和轮询赛跑，避免 shutdown 后再接单。"""
        poll_call = asyncio.create_task(
            self.client.poll(self.cfg.worker_id, self.status_payload(), self.poll_hold_sec)
        )
        stop_wait = asyncio.create_task(self.stop.wait())
        done: set[asyncio.Task] = set()
        try:
            done, _ = await asyncio.wait(
                {poll_call, stop_wait}, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            stop_wait.cancel()
            if poll_call not in done:
                poll_call.cancel()
        if poll_call in done:
            try:
                return poll_call.result()
            except Unauthorized as exc:
                log.error("worker %s 领单鉴权失败：%s", self.cfg.worker_id, exc)
                self.exit_code = 1
                self.stop.set()
                return None
            except ControlPlaneError as exc:
                log.warning("worker %s 领单失败：%s", self.cfg.worker_id, exc)
                await self._sleep_interruptible(REGISTER_RETRY_DELAYS[0])
                return None
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await poll_call
        return None

    # ---------- 任务 ----------

    async def _execute(self, job: dict) -> None:
        job_id = job["jobId"]
        model_key = job["modelKey"]
        self.current = job
        self.cancel.clear()
        self.progress = Progress()
        load_started = time.monotonic()
        deadline = load_started + float(job.get("timeoutSec") or 300)
        self.refresh_sample()
        log.info("worker %s 领到任务 %s（模型 %s）", self.cfg.worker_id, job_id, model_key)
        lease_task = asyncio.create_task(self._lease_loop(job_id))
        marked_running = False
        try:
            outcome = await self._admit(job_id, model_key)
            if outcome is None:
                return
            if outcome is Outcome.CANCELLED or self.cancel.is_set():
                await self._report_with_retry(lambda: self.client.cancelled(job_id, "user"))
                log.info("任务 %s 加载期间被取消（worker %s）", job_id, self.cfg.worker_id)
                return
            if outcome is Outcome.INSUFFICIENT:
                self.burst_count += 1
                self.refresh_sample()
                free = self.sample.free_mib if self.sample else 0
                await self.client.insufficient(job_id, free, self.pool.keys())
                log.info("任务 %s 报 insufficient（worker %s）", job_id, self.cfg.worker_id)
                return
            if outcome is Outcome.PREEMPTED:
                await self._fail(job_id, "vram_preempted", True, f"模型 {model_key} 加载后显存超限")
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                await self._fail(job_id, "timeout", False, "任务在加载阶段就超时")
                return
            self.burst_count = 0
            self.progress.stage = "running"
            self.pool.mark_running(model_key)
            marked_running = True
            self.state = "ready"
            load_ms = int((time.monotonic() - load_started) * 1000)
            await self._run_job(job, load_ms, remaining)
        except Unauthorized as exc:
            log.error("任务 %s 调用控制面鉴权失败：%s", job_id, exc)
            self.exit_code = 1
            self.stop.set()
        except ControlPlaneError as exc:
            log.warning("任务 %s 控制面调用失败：%s", job_id, exc)
        finally:
            lease_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await lease_task
            if marked_running:
                self.pool.mark_idle(model_key)
            await self._release_ephemeral(model_key)
            self.current = None
            self.cancel.clear()

    async def _admit(self, job_id: str, model_key: str) -> Outcome | None:
        admit = asyncio.create_task(self.admission.admit(model_key))
        cancel = asyncio.create_task(self.cancel.wait())
        try:
            done, _ = await asyncio.wait(
                {admit, cancel},
                timeout=self.cfg.loading_timeout_sec,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:  # timeout
                admit.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await admit
                await self._fail(
                    job_id,
                    "loading_timeout",
                    False,
                    f"模型 {model_key} 加载超过 {self.cfg.loading_timeout_sec}s",
                )
                return None
            if cancel in done and not admit.done():
                admit.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await admit
                return Outcome.CANCELLED
            return await admit
        except LookupError as exc:
            await self._fail(job_id, "unknown_model", False, str(exc))
            return None
        except NvmlUnavailable as exc:
            await self._fail(job_id, "nvml_unavailable", False, f"显存采样失败：{exc}")
            return None
        except (RunnerCrashed, RunnerError) as exc:
            # 准入看时够、加载中外部进程把显存吃光：这就是放不下，回队而不是烧重试。
            self.refresh_sample()
            free = self.sample.free_mib if self.sample else 0
            # 加载失败后 ComfyUI 会先放掉部分显存，外部进程可能瞬间又抢回去：隔一下再量，取小的。
            await asyncio.sleep(0.5)
            self.refresh_sample()
            if self.sample is not None:
                free = min(free, self.sample.free_mib)
            spec = self.admission.registry.get(model_key)
            if free < spec.need_mib + self.reserve_mib:
                log.info(
                    "模型 %s 加载时显存被外部进程吃掉（free=%dMiB）：%s", model_key, free, exc
                )
                # 失败的那次可能已经吃掉一部分显存，先放掉再回队，别让下一次接着撞。
                victims = [item.spec for item in self.pool.loaded.values()]
                if model_key not in self.pool.loaded:
                    victims.append(self.admission.registry.get(model_key))
                with contextlib.suppress(Exception):
                    await self.admission.release_models(victims)
                return Outcome.INSUFFICIENT
            await self._fail(job_id, "runner_crashed", True, f"加载模型失败：{exc}")
            return None
        finally:
            cancel.cancel()

    async def _release_ephemeral(self, model_key: str) -> None:
        spec = self.pool.loaded.get(model_key)
        if spec is None or spec.spec.policy.value != "ephemeral":
            return
        try:
            await self.admission.release_models([spec.spec])
        except Exception as exc:
            log.warning("任务结束卸载 ephemeral 模型 %s 失败：%s", model_key, exc)

    async def _lease_loop(self, job_id: str) -> None:
        while True:
            sample = self.sample
            payload = self.progress.payload()
            payload.update(
                loadedModels=self.pool.keys(),
                freeMib=sample.free_mib if sample else 0,
                externalUsedMib=sample.external_mib if sample else 0,
            )
            try:
                resp = await self.client.lease(job_id, payload)
            except Unauthorized:
                self.exit_code = 1
                self.stop.set()
                return
            except ControlPlaneError as exc:
                log.warning("任务 %s 租约失败：%s", job_id, exc)
            else:
                if resp.get("cancel"):
                    log.info("任务 %s 收到租约取消（worker %s）", job_id, self.cfg.worker_id)
                    self.cancel.set()
            if self.cancel.is_set():
                return
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self.cancel.wait(), self.lease_sec)

    async def _run_job(self, job: dict, load_ms: int, timeout: float) -> None:
        job_id = job["jobId"]
        artifacts: list[dict] = []
        run_started = time.monotonic()
        run_deadline = run_started + timeout
        stream = self.runners.stream_run(job)
        cancel_wait = asyncio.create_task(self.cancel.wait())
        next_event: asyncio.Task | None = None
        try:
            while True:
                next_event = asyncio.create_task(anext(stream))
                done, _ = await asyncio.wait(
                    {next_event, cancel_wait},
                    timeout=max(0.0, run_deadline - time.monotonic()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not done:
                    log.warning("任务 %s 运行超过 %ss，中断", job_id, timeout)
                    await self._interrupt_and_wait(job, next_event)
                    await self._fail(job_id, "timeout", False, "Runner 运行超时")
                    return
                if cancel_wait in done:
                    await self._interrupt_and_wait(job, next_event)
                    await self._report_with_retry(lambda: self.client.cancelled(job_id, "user"))
                    log.info("任务 %s 已取消（worker %s）", job_id, self.cfg.worker_id)
                    return
                try:
                    event = next_event.result()
                except StopAsyncIteration:
                    await self._fail(job_id, "runner_crashed", True, "Runner 事件流意外结束")
                    return
                except (RunnerCrashed, RunnerError) as exc:
                    await self._fail(job_id, "runner_crashed", True, str(exc))
                    return
                next_event = None
                if await self._handle_event(job, event, artifacts, run_started, load_ms):
                    return
        except (RunnerCrashed, RunnerError) as exc:
            await self._fail(job_id, "runner_crashed", True, str(exc))
        finally:
            cancel_wait.cancel()
            if next_event is not None and not next_event.done():
                next_event.cancel()
            with contextlib.suppress(Exception):
                await stream.aclose()

    async def _handle_event(
        self, job: dict, event: RunnerEvent, artifacts: list[dict], run_started: float, load_ms: int
    ) -> bool:
        """返回 True 表示任务已到终态。"""
        job_id = job["jobId"]
        if event.kind == "progress":
            self.progress.feed(event.data)
            return False
        if event.kind == "artifact":
            self.progress.stage = "uploading"
            try:
                meta = await self._upload(job_id, event.data)
            except Unauthorized:
                raise
            except ControlPlaneError as exc:
                await self._fail(job_id, "transient_network", True, f"产物上传失败：{exc}")
                return True
            except OSError as exc:
                await self._fail(job_id, "artifact_missing", False, f"产物读不到：{exc}")
                return True
            artifacts.append(meta)
            self.progress.stage = "running"
            return False
        if event.kind == "done":
            metrics = {"loadMs": load_ms, "runMs": int((time.monotonic() - run_started) * 1000)}
            try:
                await self._report_with_retry(
                    lambda: self.client.complete(job_id, artifacts, metrics)
                )
            except Unauthorized:
                raise
            except ControlPlaneError as exc:
                log.warning("任务 %s 完成上报重试后仍失败：%s", job_id, exc)
                return True
            log.info(
                "任务 %s 完成（worker %s，%d 个产物）", job_id, self.cfg.worker_id, len(artifacts)
            )
            return True
        if event.kind == "error":
            code = str(event.data.get("code") or "runner_error")
            retryable = bool(event.data.get("retryable", False))
            message = str(event.data.get("message") or "Runner 报错")
            await self._fail(job_id, code, retryable, message)
            return True
        log.info("任务 %s 忽略未知 Runner 事件 %s", job_id, event.kind)
        return False

    def _artifact_path(self, raw: str) -> Path:
        path = Path(raw).resolve(strict=True)
        if not path.is_file():
            raise OSError(f"不是普通文件：{path}")
        if not any(path.is_relative_to(root) for root in self.cfg.artifact_roots):
            raise OSError(f"不在产物根目录 {self.cfg.artifact_roots} 内：{path}")
        return path

    async def _upload(self, job_id: str, payload: dict) -> dict:
        name = str(payload["name"])
        if not ARTIFACT_NAME_RE.fullmatch(name):
            raise OSError(f"产物名不合法：{name}")
        mime = (
            str(payload.get("mime") or "application/octet-stream")
            .replace("\r", " ")
            .replace("\n", " ")
            .strip()
        )
        path = self._artifact_path(str(payload["path"]))
        receipt = await self.client.upload_artifact(job_id, name, mime, path)
        expected = receipt.get("sha256")
        local = receipt.get("localSha256")
        if expected and local and expected != local:
            raise ControlPlaneError(f"产物 {name} sha256 不一致：本地 {local} 服务端 {expected}")
        size = receipt.get("bytes")
        if size is None:
            size = path.stat().st_size
        log.info("任务 %s 上传产物 %s（%s 字节，sha256=%s）", job_id, name, size, local)
        return {"name": name, "mime": mime, "bytes": int(size), "sha256": local or expected or ""}

    async def _interrupt_and_wait(self, job: dict, pending: asyncio.Task | None) -> None:
        model_key = job["modelKey"]
        try:
            await self.runners.interrupt(model_key, job["jobId"])
        except RunnerError as exc:
            log.warning("任务 %s 中断 Runner 失败：%s", job["jobId"], exc)
        if pending is None:
            return
        with contextlib.suppress(Exception):
            await asyncio.wait_for(pending, 5.0)
            return
        log.warning("任务 %s 中断 5 秒未停，SIGTERM 进程组", job["jobId"])
        await self.runners.get(model_key).kill()

    async def _report_with_retry(self, action) -> None:
        delays = (0.5, 2.0)
        for attempt in range(len(delays) + 1):
            try:
                await action()
                return
            except Unauthorized:
                raise
            except ControlPlaneError:
                if attempt >= len(delays):
                    raise
                await asyncio.sleep(delays[attempt])

    async def _fail(self, job_id: str, code: str, retryable: bool, message: str) -> None:
        log.warning("任务 %s 失败 code=%s retryable=%s：%s", job_id, code, retryable, message)
        try:
            await self._report_with_retry(
                lambda: self.client.fail(job_id, code, retryable, message)
            )
        except Unauthorized:
            raise
        except ControlPlaneError as exc:
            log.warning("任务 %s 上报失败结果也失败：%s", job_id, exc)

    # ---------- 生命周期 ----------

    async def _reconcile(self) -> None:
        """启动时对齐 Runner 的真实状态：杀掉上一轮遗留的进程和容器，再把配置里的模型都卸一遍。

        账本（pool）每次启动都是空的；不清掉残留，旧模型占着显存却不在账上，准入会一直不足。
        """
        killed = await self.runners.reap_stale()
        unloaded = 0
        for model_key in self.runners.runners:
            try:
                await self.runners.unload(model_key)
                unloaded += 1
            except Exception as exc:
                log.info("启动清理模型 %s 失败（可能本来就没加载）：%s", model_key, exc)
        log.info(
            "worker %s 启动清理完成：遗留 Runner %s，%d 个模型报过 unload",
            self.cfg.worker_id,
            "、".join(killed) or "无",
            unloaded,
        )
        self.refresh_sample()

    async def run(self) -> int:
        await self._reconcile()
        await self._register_or_exit()
        self._heartbeat = asyncio.create_task(self._heartbeat_loop())
        self._sampler = asyncio.create_task(self._sample_loop())
        poll_task = asyncio.create_task(self._poll_loop())

        await self.stop.wait()
        log.info("worker %s 开始退出", self.cfg.worker_id)
        drain_task = asyncio.create_task(self._drain())
        try:
            await asyncio.wait_for(drain_task, SHUTDOWN_GRACE_SEC)
        except TimeoutError:
            log.warning("worker %s 优雅退出超过 %ss，强退", self.cfg.worker_id, SHUTDOWN_GRACE_SEC)
            self.exit_code = self.exit_code or 1
            poll_task.cancel()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.runners.kill_all(), 5)
        poll_task.cancel()
        for task in (poll_task, self._heartbeat, self._sampler):
            if task is not None:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
        return self.exit_code

    async def _register_or_exit(self) -> None:
        self.refresh_sample()
        try:
            resp = await self._register(self.runners.config)
        except Unauthorized:
            self.exit_code = 1
            self.stop.set()
            return
        except ControlPlaneError as exc:
            log.error("worker %s 注册最终失败：%s", self.cfg.worker_id, exc)
            self.exit_code = 1
            self.stop.set()
            return
        if not self._apply_registration(resp):
            self.exit_code = 1
            self.stop.set()
            return
        log.info(
            "worker %s 已注册（GPU %s，%d 个模型）",
            self.cfg.worker_id,
            self.probe.name,
            len(self.runners.config.runners),
        )

    async def _drain(self) -> None:
        self.draining = True
        self.state = "draining"
        with contextlib.suppress(ControlPlaneError, Unauthorized):
            await self.client.heartbeat(self.cfg.worker_id, self.status_payload(), timeout=5)
        while self.current is not None or self._maintenance:
            await asyncio.sleep(0.2)
        await self.runners.kill_all()
        try:
            await self.client.unregister(self.cfg.worker_id)
            log.info("worker %s 已注销", self.cfg.worker_id)
        except (ControlPlaneError, Unauthorized) as exc:
            log.warning("worker %s 注销失败：%s", self.cfg.worker_id, exc)


def _setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stdout,
    )


async def run(cfg: Config) -> int:
    runner_cfg = load_config(cfg.runners_path)
    probe = NvmlProbe(runner_cfg.gpu_index)
    try:
        probe.open()
    except NvmlUnavailable as exc:
        log.error("worker %s NVML 初始化失败：%s", cfg.worker_id, exc)
        return 1
    client = ControlPlane(cfg.control_plane_url, cfg.token)
    runners = RunnerManager(runner_cfg, cfg.id_file.parent)
    worker = Worker(cfg, client=client, probe=probe, runners=runners, runner_cfg=runner_cfg)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, worker.stop.set)
    try:
        return await worker.run()
    finally:
        await client.close()
        probe.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dispatch_worker",
        description="vram-dispatch GPU worker：注册到控制面，按显存准入执行模型任务",
    )
    parser.add_argument("--version", action="version", version=f"dispatch-worker {__version__}")
    parser.add_argument(
        "--log-level", default=None, help="覆盖 LOG_LEVEL（DEBUG/INFO/WARNING/ERROR）"
    )
    parser.add_argument(
        "--worker-id-file",
        default=None,
        help="worker id 持久化路径，默认 /var/lib/vram-dispatch/worker-id",
    )
    parser.add_argument(
        "--check-config", action="store_true", help="只校验环境变量与 runner 清单，然后退出"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    env = dict(os.environ)
    if args.worker_id_file:
        env["WORKER_ID_FILE"] = args.worker_id_file
    if args.log_level:
        env["LOG_LEVEL"] = args.log_level
    _setup_logging(env.get("LOG_LEVEL", "INFO").upper())
    try:
        cfg = Config.from_env(env)
        load_config(cfg.runners_path)
    except (ConfigError, ValueError) as exc:
        print(f"启动失败：{exc}", file=sys.stderr)
        return 1
    if args.check_config:
        print(f"配置 OK：workerId={cfg.worker_id}（GPU 索引与清单需实际启动验证）")
        return 0
    try:
        return asyncio.run(run(cfg))
    except KeyboardInterrupt:
        return 130
