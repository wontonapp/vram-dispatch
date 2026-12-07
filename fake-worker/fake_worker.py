#!/usr/bin/env python3
"""假 Worker：按 docs/protocol.md 与控制面交互，供 CI 和 gen-studio 联调。

显存、耗时、失败模式全部由环境变量或管理面控制，不依赖真实 GPU。
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import random
import signal
import sys
import threading
import time
from collections.abc import Mapping
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx

PROTOCOL_VERSION = 1
VERSION = "fake-1.0.0"
DEFAULT_MODELS: list[dict[str, Any]] = [
    {"modelKey": "fake-image", "needMib": 23500, "policy": "on_demand"}
]
FAIL_MODES = {"none", "runner_crashed", "invalid_input", "oom_input_too_large"}
POLICIES = {"on_demand", "resident", "ephemeral"}
DEFAULT_RESERVE_MIB = 2048
DEFAULT_HEADROOM_MIB = 1500
TICK_SEC = 0.05
LOAD_SIM_SEC = 0.1
TOTAL_STEPS = 10
BASE36 = "0123456789abcdefghijklmnopqrstuvwxyz"
log = logging.getLogger("fake-worker")
def base36(data: bytes, length: int) -> str:
    number = int.from_bytes(data, "big")
    digits = []
    while number:
        digits.append(BASE36[number % 36])
        number //= 36
    return "".join(reversed(digits)).rjust(length, "0")[-length:]

def worker_id_for(name: str) -> str:
    """同一名字始终得到同一个 worker id，重启不发散。"""
    return "wkr_" + base36(hashlib.sha256(name.encode("utf-8")).digest(), 24)

class ConfigError(Exception):
    """配置不合法，启动阶段直接退出。"""

@dataclass(frozen=True)
class ModelSpec:
    model_key: str
    need_mib: int
    runtime_headroom_mib: int = DEFAULT_HEADROOM_MIB
    policy: str = "on_demand"

    def as_register_payload(self) -> dict[str, Any]:
        return {
            "modelKey": self.model_key,
            "needMib": self.need_mib,
            "runtimeHeadroomMib": self.runtime_headroom_mib,
            "loadSecEst": 1,
            "policy": self.policy,
        }

def _int_env(env: Mapping[str, str], key: str, default: int | None) -> int:
    raw = env.get(key)
    if raw is None or raw == "":
        if default is None:
            raise ConfigError(f"缺少必填环境变量 {key}")
        return default
    try:
        return int(raw)
    except ValueError as exc:
        raise ConfigError(f"{key} 必须是整数，收到 {raw!r}") from exc

def _float_env(env: Mapping[str, str], key: str, default: float) -> float:
    raw = env.get(key)
    if raw is None or raw == "":
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigError(f"{key} 必须是数字，收到 {raw!r}") from exc

def parse_models(raw: str | None) -> tuple[ModelSpec, ...]:
    if not raw:
        payload: Any = DEFAULT_MODELS
    else:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ConfigError(f"FAKE_MODELS 不是合法 JSON: {exc}") from exc
    if not isinstance(payload, list) or not payload:
        raise ConfigError("FAKE_MODELS 必须是非空 JSON 数组")
    models: list[ModelSpec] = []
    for index, item in enumerate(payload):
        if not isinstance(item, dict):
            raise ConfigError(f"FAKE_MODELS[{index}] 必须是对象")
        key = item.get("modelKey")
        if not isinstance(key, str) or not key:
            raise ConfigError(f"FAKE_MODELS[{index}].modelKey 必须是非空字符串")
        need = item.get("needMib")
        if not isinstance(need, int) or need <= 0:
            raise ConfigError(f"FAKE_MODELS[{index}].needMib 必须是正整数")
        policy = item.get("policy", "on_demand")
        if policy not in POLICIES:
            raise ConfigError(f"FAKE_MODELS[{index}].policy 必须是 {sorted(POLICIES)}")
        headroom = item.get("runtimeHeadroomMib", DEFAULT_HEADROOM_MIB)
        if not isinstance(headroom, int) or headroom < 0:
            raise ConfigError(f"FAKE_MODELS[{index}].runtimeHeadroomMib 必须是非负整数")
        models.append(ModelSpec(key, need, headroom, policy))
    return tuple(models)

@dataclass(frozen=True)
class Settings:
    control_plane_url: str
    worker_token: str
    name: str
    worker_id: str
    total_mib: int
    free_mib: int
    external_mib: int
    job_sec: float
    fail_mode: str
    fail_rate: float
    seed: int
    admin_port: int
    admin_host: str
    models: tuple[ModelSpec, ...]

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        source = os.environ if env is None else env
        base_url = (source.get("CONTROL_PLANE_URL") or "").rstrip("/")
        if not base_url:
            raise ConfigError("缺少必填环境变量 CONTROL_PLANE_URL")
        if not base_url.startswith(("http://", "https://")):
            raise ConfigError("CONTROL_PLANE_URL 必须以 http:// 或 https:// 开头")
        token = source.get("WORKER_TOKEN") or ""
        if not token:
            raise ConfigError("缺少必填环境变量 WORKER_TOKEN")
        name = source.get("FAKE_NAME") or "fake-1"
        total = _int_env(source, "FAKE_TOTAL_MIB", 32768)
        if total < 0:
            raise ConfigError("FAKE_TOTAL_MIB 不能为负")
        free = _int_env(source, "FAKE_FREE_MIB", 30000)
        if not 0 <= free <= total:
            raise ConfigError("FAKE_FREE_MIB 必须在 0..FAKE_TOTAL_MIB 之间")
        external = _int_env(source, "FAKE_EXTERNAL_MIB", 0)
        if not 0 <= external <= total:
            raise ConfigError("FAKE_EXTERNAL_MIB 必须在 0..FAKE_TOTAL_MIB 之间")
        job_sec = _float_env(source, "FAKE_JOB_SEC", 3.0)
        if job_sec <= 0:
            raise ConfigError("FAKE_JOB_SEC 必须大于 0")
        fail_mode = source.get("FAKE_FAIL_MODE") or "none"
        if fail_mode not in FAIL_MODES:
            raise ConfigError(f"FAKE_FAIL_MODE 必须是 {sorted(FAIL_MODES)}")
        fail_rate = _float_env(source, "FAKE_FAIL_RATE", 0.0)
        if not 0.0 <= fail_rate <= 1.0:
            raise ConfigError("FAKE_FAIL_RATE 必须在 0..1 之间")
        seed = _int_env(source, "FAKE_SEED", 0)
        admin_port = _int_env(source, "FAKE_ADMIN_PORT", 3719)
        if not 0 <= admin_port <= 65535:
            raise ConfigError("FAKE_ADMIN_PORT 必须在 0..65535 之间")
        admin_host = source.get("FAKE_ADMIN_HOST") or "127.0.0.1"
        models = parse_models(source.get("FAKE_MODELS"))
        return cls(
            base_url, token, name, worker_id_for(name), total, free, external,
            job_sec, fail_mode, fail_rate, seed, admin_port, admin_host, models,
        )

@dataclass
class RuntimeState:
    total_mib: int
    free_mib: int
    external_mib: int
    job_sec: float
    fail_mode: str
    fail_rate: float
    seed: int
    loaded: dict[str, int] = field(default_factory=dict)
    unloads: list[dict[str, Any]] = field(default_factory=list)
    idle_since: dict[str, float] = field(default_factory=dict)
    current_job: str | None = None
    current_model: str | None = None
    last_result: dict[str, Any] | None = None
    last_job: dict[str, Any] | None = None
    crashed: bool = False
    oom_armed: bool = False
    lock: threading.RLock = field(default_factory=threading.RLock)

    def managed_mib(self) -> int:
        return sum(self.loaded.values())

    def free_for_real(self) -> int:
        """FAKE_FREE_MIB 是没有自己模型时的空闲量，自己加载的模型从里面扣。"""
        return max(0, min(self.free_mib, self.total_mib) - self.managed_mib())

    def presence(self, burst: int, running: bool = False) -> dict[str, Any]:
        with self.lock:
            free = self.free_for_real()
            used = max(0, self.total_mib - free)
            external = min(self.external_mib, used)
            body = {
                "freeMib": free, "usedMib": used, "externalUsedMib": external,
                "managedUsedMib": used - external, "loadedModels": sorted(self.loaded),
                "currentModel": self.current_model, "burstCount": burst, "state": "ready",
            }
            if running and self.current_job:
                body["runningJobs"] = [self.current_job]
            return body

    def snapshot(self) -> dict[str, Any]:
        with self.lock:
            return {
                "totalMib": self.total_mib, "freeMib": self.free_for_real(),
                "externalMib": self.external_mib, "managedMib": self.managed_mib(),
                "loadedModels": sorted(self.loaded), "unloads": list(self.unloads),
                "currentJob": self.current_job,
                "runningJobs": [self.current_job] if self.current_job else [],
                "lastJob": self.last_job, "lastResult": self.last_result,
                "crashed": self.crashed, "oomArmed": self.oom_armed,
                "jobSec": self.job_sec, "failMode": self.fail_mode,
                "failRate": self.fail_rate, "seed": self.seed,
            }

class AdminServer:
    """默认只绑 127.0.0.1；容器里要发布端口时用 FAKE_ADMIN_HOST=0.0.0.0。"""

    def __init__(self, worker: FakeWorker, port: int, host: str = "127.0.0.1") -> None:
        self._httpd = ThreadingHTTPServer((host, port), AdminHandler)
        self._httpd.daemon_threads = True
        self._httpd.worker = worker  # type: ignore[attr-defined]
        self.port = self._httpd.server_address[1]
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._httpd.serve_forever, name="admin", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is not None:
            self._httpd.shutdown()
        self._httpd.server_close()

class AdminHandler(BaseHTTPRequestHandler):
    server: ThreadingHTTPServer
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args: Any) -> None:
        log.debug("admin %s", fmt % args)

    def _worker(self) -> FakeWorker:
        return self.server.worker  # type: ignore[attr-defined]

    def _send(self, status: int, payload: dict[str, Any]) -> None:
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        data = json.loads(self.rfile.read(length) if length else b"{}")
        if not isinstance(data, dict):
            raise ConfigError("请求体必须是 JSON 对象")
        return data

    def do_GET(self) -> None:
        if self.path != "/admin/state":
            self._send(404, {"error": "未知路径"})
            return
        self._send(200, self._worker().admin_state())

    def do_POST(self) -> None:
        worker = self._worker()
        try:
            if self.path == "/admin/config":
                self._send(200, worker.apply_config(self._read_json()))
            elif self.path == "/admin/crash":
                self._send(200, worker.set_crashed(True))
            elif self.path == "/admin/recover":
                self._send(200, worker.set_crashed(False))
            elif self.path == "/admin/oom":
                self._send(200, worker.arm_oom())
            else:
                self._send(404, {"error": "未知路径"})
        except ConfigError as exc:
            self._send(400, {"error": str(exc)})
        except json.JSONDecodeError as exc:
            self._send(400, {"error": f"请求体不是合法 JSON: {exc}"})

class FakeWorker:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.name = settings.name
        self.log = logging.getLogger(f"fake-worker.{settings.name}")
        self.state = RuntimeState(
            total_mib=settings.total_mib,
            free_mib=settings.free_mib,
            external_mib=settings.external_mib,
            job_sec=settings.job_sec,
            fail_mode=settings.fail_mode,
            fail_rate=settings.fail_rate,
            seed=settings.seed,
        )
        self.models = {model.model_key: model for model in settings.models}
        self.client = httpx.Client(
            base_url=settings.control_plane_url,
            headers={"X-Worker-Token": settings.worker_token, "X-Worker-Id": settings.worker_id},
            timeout=30.0,
            trust_env=False,
        )
        self.reserve_mib = DEFAULT_RESERVE_MIB
        self.heartbeat_sec = 5.0
        self.poll_hold_sec = 20.0
        self.lease_sec = 5.0
        self.idle_release_sec = 600.0
        self.burst = 0
        self.rng = random.Random(settings.seed)
        self.stop_event = threading.Event()
        self.resume_event = threading.Event()
        self.cancel_event = threading.Event()
        self.admin = AdminServer(self, settings.admin_port, settings.admin_host)

    # 生命周期
    def run(self) -> None:
        try:
            self.register()
            self.admin.start()
            for target in (self._heartbeat_loop, self._poll_loop):
                threading.Thread(target=target, name=target.__name__, daemon=True).start()
            self.log.info("worker=%s 已启动，管理面 127.0.0.1:%s", self.name, self.admin.port)
            self.stop_event.wait()
        finally:
            self._shutdown()

    def request_stop(self) -> None:
        self.cancel_event.set()
        self.stop_event.set()

    def _shutdown(self) -> None:
        self.log.info("worker=%s 收到退出信号，等待在跑任务收尾", self.name)
        deadline = time.monotonic() + 3
        while self.state.current_job and time.monotonic() < deadline:
            time.sleep(0.01)
        try:
            self.client.post(f"/internal/workers/{self.settings.worker_id}/unregister")
        except httpx.HTTPError as exc:
            self.log.warning("worker=%s 注销失败: %s", self.name, exc)
        self.admin.stop()
        self.client.close()

    def _sleep(self, seconds: float) -> None:
        self.stop_event.wait(seconds)

    # 协议
    def register(self) -> None:
        body = {
            "workerId": self.settings.worker_id,
            "name": self.name,
            "gpuName": f"Fake GPU ({self.name})",
            "vramTotalMib": self.state.total_mib,
            "version": VERSION,
            "models": [model.as_register_payload() for model in self.models.values()],
        }
        response = self.client.post("/internal/workers/register", json=body)
        data = response.raise_for_status().json()
        if data.get("protocol") != PROTOCOL_VERSION:
            raise ConfigError(f"控制面协议版本 {data.get('protocol')} 与 worker 的 {PROTOCOL_VERSION} 不一致")
        session = data.get("sessionToken")
        if isinstance(session, str) and session:
            self.client.headers["X-Worker-Token"] = session
        self.reserve_mib = int(data.get("reserveMib", DEFAULT_RESERVE_MIB))
        self.heartbeat_sec = max(0.05, float(data.get("heartbeatSec", 5)))
        self.poll_hold_sec = float(data.get("pollHoldSec", 20))
        self.lease_sec = max(0.05, float(data.get("leaseSec", 5)))
        self.idle_release_sec = float(data.get("idleReleaseSec", 600))
        self.log.info("worker=%s 注册成功 id=%s", self.name, self.settings.worker_id)

    def _heartbeat_loop(self) -> None:
        while not self.stop_event.is_set():
            if self.state.crashed:
                self.resume_event.wait(0.2)
                continue
            try:
                response = self.client.post(
                    f"/internal/workers/{self.settings.worker_id}/heartbeat",
                    json=self.state.presence(self.burst, True),
                )
                if response.status_code == 200:
                    for job_id in response.json().get("cancels", []):
                        self._cancel_from_control(job_id, "心跳")
                elif response.status_code != 401:
                    self.log.warning("心跳被拒: HTTP %s", response.status_code)
            except httpx.HTTPError as exc:
                self.log.warning("worker=%s 心跳失败: %s", self.name, exc)
            self._sleep(self.heartbeat_sec)

    def _poll_loop(self) -> None:
        while not self.stop_event.is_set():
            if self.state.crashed:
                self.resume_event.wait(0.2)
                continue
            if self.state.current_job:
                self._sleep(0.1)
                continue
            self._release_idle()
            try:
                response = self.client.post(
                    f"/internal/workers/{self.settings.worker_id}/poll",
                    json=self.state.presence(self.burst),
                )
            except httpx.HTTPError as exc:
                self.log.warning("worker=%s 轮询失败: %s", self.name, exc)
                self._sleep(1)
                continue
            if response.status_code == 204:
                self._sleep(0.02)
                continue
            if response.status_code != 200:
                self.log.warning("轮询被拒: HTTP %s", response.status_code)
                self._sleep(1)
                continue
            data = response.json()
            for job_id in data.get("cancels", []):  # 可能是刚领到那单的旧执行取消
                self._cancel_from_control(job_id, "轮询")
            job = data.get("job")
            if job:
                self._handle_job(job)

    # 任务
    def _handle_job(self, job: dict[str, Any]) -> None:
        job_id = job.get("jobId", "")
        model_key = job.get("modelKey", "")
        self.log.info("worker=%s job=%s 领到任务 model=%s", self.name, job_id, model_key)
        model = self.models.get(model_key)
        if self.state.crashed:
            self.log.info("job=%s 到达时已 crash，回队", job_id)
            if model is None:
                self._report_fail(job_id, "invalid_input", False, "本 worker 未注册该模型")
            else:
                self._report_insufficient(job_id, model)
            return
        with self.state.lock:
            self.state.current_job = job_id
            self.state.current_model = model_key
            self.state.last_job = {"jobId": job_id, "modelKey": model_key, "at": int(time.time())}
        self.cancel_event.clear()
        try:
            if model is None:
                self.log.warning("job=%s 模型 %s 未注册，报 invalid_input", job_id, model_key)
                self._report_fail(job_id, "invalid_input", False, "本 worker 未注册该模型")
                return
            if not self._admit(model):
                self._report_insufficient(job_id, model)
                return
            fail_code, fail_message, fail_step = self._decide_failure()
            self._run_job(job, model, fail_code, fail_message, fail_step)
        finally:
            with self.state.lock:
                self.state.current_job = None
                self.state.current_model = None

    def _required_for(self, model: ModelSpec, loaded: bool) -> int:
        need = model.runtime_headroom_mib if loaded else model.need_mib
        return need + self.reserve_mib

    def _admit(self, model: ModelSpec) -> bool:
        with self.state.lock:
            loaded = model.model_key in self.state.loaded
        if not loaded:
            # 换模型必须先腾空自己所有空闲模型，再按 needMib + reserve 复测。
            with self.state.lock:
                targets = list(self.state.loaded)
            for other in targets:
                self._unload(other)
        with self.state.lock:
            free = self.state.free_for_real()
            required = self._required_for(model, loaded)
        if free >= required:
            return self._confirm_model(model, loaded)
        if loaded:
            with self.state.lock:
                targets = [key for key in self.state.loaded if key != model.model_key]
            for other in targets:
                self._unload(other)
            with self.state.lock:
                free = self.state.free_for_real()
                required = self._required_for(model, True)
            if free >= required:
                return self._confirm_model(model, True)
            self._unload(model.model_key)
            with self.state.lock:
                free = self.state.free_for_real()
                required = self._required_for(model, False)
            if free >= required:
                return self._confirm_model(model, False)
        self.log.info("worker=%s 显存不足 model=%s free=%s required=%s", self.name, model.model_key, free, required)
        return False

    def _confirm_model(self, model: ModelSpec, loaded: bool) -> bool:
        if loaded:
            with self.state.lock:
                self.state.idle_since.pop(model.model_key, None)
            return True
        return self._load_model(model)

    def _load_model(self, model: ModelSpec) -> bool:
        self.log.info("worker=%s 加载模型 %s", self.name, model.model_key)
        self._sleep(LOAD_SIM_SEC)
        with self.state.lock:
            self.state.loaded[model.model_key] = model.need_mib
            self.state.idle_since.pop(model.model_key, None)
        return True

    def _unload(self, model_key: str) -> None:
        with self.state.lock:
            if model_key not in self.state.loaded:
                return
            del self.state.loaded[model_key]
            self.state.idle_since.pop(model_key, None)
            self.state.unloads.append({"modelKey": model_key, "at": int(time.time())})
            self.state.unloads = self.state.unloads[-50:]

    def _release_idle(self) -> None:
        with self.state.lock:
            below_reserve = self.state.free_for_real() < self.reserve_mib
            expired = [
                key
                for key, since in self.state.idle_since.items()
                if time.monotonic() - since >= self.idle_release_sec
            ]
            candidates = list(self.state.loaded) if below_reserve else expired
        for model_key in candidates:
            spec = self.models.get(model_key)
            if spec and spec.policy != "resident":
                self._unload(model_key)

    def _decide_failure(self) -> tuple[str | None, str, int]:
        with self.state.lock:
            oom = self.state.oom_armed
            self.state.oom_armed = False
            mode = self.state.fail_mode
            rate = self.state.fail_rate
        if oom:
            return "vram_preempted", "模拟 OOM：运行中被外部进程抢占显存", 1
        if mode == "runner_crashed":
            return "runner_crashed", "模拟 Runner 崩溃（FAKE_FAIL_MODE=runner_crashed）", 5
        if mode == "invalid_input":
            return "invalid_input", "模拟非法输入：任务参数无法处理", 5
        if mode == "oom_input_too_large":
            return "vram_preempted", "模拟显存膨胀：超出 needMib + runtimeHeadroomMib", 5
        if rate > 0 and self.rng.random() < rate:
            return "runner_crashed", "按 FAKE_FAIL_RATE 随机模拟失败", 5
        return None, "", 0

    def _run_job(self, job, model, fail_code, fail_message, fail_step) -> None:
        job_id = job["jobId"]
        started = time.monotonic()
        step_length = self.state.job_sec / TOTAL_STEPS
        next_lease = started
        next_step = started + step_length
        step = 0
        try:
            self._lease(job_id, model, "running", 0, "准备运行")
            while step < TOTAL_STEPS:
                if self.cancel_event.is_set():
                    self._report_cancelled(job_id)
                    return
                if fail_code and step >= fail_step:
                    retryable = fail_code != "invalid_input"
                    self._report_fail(job_id, fail_code, retryable, fail_message)
                    return
                now = time.monotonic()
                if now >= next_lease:
                    self._lease(job_id, model, "running", step, f"第 {step}/{TOTAL_STEPS} 步")
                    next_lease = now + self.lease_sec
                if now >= next_step:
                    step += 1
                    self._lease(job_id, model, "running", step, f"第 {step}/{TOTAL_STEPS} 步")
                    next_step += step_length
                    continue
                self._sleep(max(0.0, min(TICK_SEC, next_step - now)))
            if self.cancel_event.is_set():
                self._report_cancelled(job_id)
                return
            self._lease(job_id, model, "uploading", TOTAL_STEPS, "上传产物")
            artifact = self._upload(job_id, job)
            if self.cancel_event.is_set():
                self._report_cancelled(job_id)
                return
            response = self.client.post(
                f"/internal/jobs/{job_id}/complete",
                json={
                    "artifacts": [artifact],
                    "metrics": {
                        "loadMs": int(LOAD_SIM_SEC * 1000),
                        "runMs": int((time.monotonic() - started) * 1000),
                        "steps": TOTAL_STEPS,
                    },
                },
            )
            response.raise_for_status()
            self._record_result("succeeded", job_id)
        except httpx.HTTPError as exc:
            self.log.warning("job=%s 运行中 HTTP 失败: %s", job_id, exc)
            self._report_fail(job_id, "transient_network", True, f"与控制面通信失败: {exc}")
        finally:
            if model.policy == "ephemeral":
                self._unload(model.model_key)
            elif model.policy == "on_demand":
                with self.state.lock:
                    self.state.idle_since[model.model_key] = time.monotonic()

    def _upload(self, job_id: str, job: dict[str, Any]) -> dict[str, Any]:
        name = f"fake-{job_id}.txt"
        content = f"fake artifact\njob={job_id}\nworker={self.name}\nmodel={job.get('modelKey')}\n"
        content += f"input={json.dumps(job.get('input'), ensure_ascii=False)}\n"
        content = content.encode("utf-8")
        response = self.client.put(
            f"/internal/jobs/{job_id}/artifacts/{name}",
            content=content,
            headers={"Content-Type": "application/octet-stream", "X-Artifact-Mime": "text/plain"},
        )
        response.raise_for_status()
        data = response.json()
        self.log.info("job=%s 已上传产物 %s (%s 字节)", job_id, name, len(content))
        return {
            "name": data.get("name", name),
            "mime": "text/plain",
            "bytes": data.get("bytes", len(content)),
            "sha256": data.get("sha256") or hashlib.sha256(content).hexdigest(),
        }

    def _lease(self, job_id: str, model: ModelSpec, stage: str, step: int, message: str) -> None:
        with self.state.lock:
            free = self.state.free_for_real()
            loaded = sorted(self.state.loaded)
            job_sec = self.state.job_sec
        response = self.client.post(
            f"/internal/jobs/{job_id}/lease",
            json={
                "stage": stage,
                "progress": step / TOTAL_STEPS,
                "step": step,
                "totalSteps": TOTAL_STEPS,
                "etaSec": max(0, int((TOTAL_STEPS - step) * job_sec / TOTAL_STEPS)),
                "message": message,
                "loadedModels": loaded,
                "freeMib": free,
                "externalUsedMib": self.state.external_mib,
            },
        )
        if response.status_code == 200 and response.json().get("cancel"):
            self.log.info("job=%s 收到租约取消", job_id)
            self.cancel_event.set()

    def _cancel_from_control(self, job_id: str, source: str) -> None:
        if self.state.current_job == job_id:
            self.log.info("job=%s 收到%s取消", job_id, source)
            self.cancel_event.set()

    def _post_safe(self, path: str, payload: dict[str, Any]) -> bool:
        try:
            self.client.post(path, json=payload).raise_for_status()
            return True
        except (httpx.HTTPError, RuntimeError) as exc:
            self.log.warning("POST %s 失败: %s", path, exc)
            return False

    def _report_insufficient(self, job_id: str, model: ModelSpec) -> None:
        with self.state.lock:
            free = self.state.free_for_real()
            loaded = sorted(self.state.loaded)
        self._post_safe(
            f"/internal/jobs/{job_id}/insufficient",
            {"freeMib": free, "loadedModels": loaded},
        )
        self.log.info("job=%s 报 insufficient model=%s free=%s", job_id, model.model_key, free)

    def _record_result(
        self, status: str, job_id: str, code: str | None = None, message: str = ""
    ) -> None:
        payload: dict[str, Any] = {"status": status, "jobId": job_id, "at": int(time.time())}
        if code:
            payload["code"] = code
            payload["message"] = message
        with self.state.lock:
            self.state.last_result = payload

    def _report_fail(self, job_id: str, code: str, retryable: bool, message: str) -> None:
        self._post_safe(
            f"/internal/jobs/{job_id}/fail",
            {"code": code, "retryable": retryable, "message": message},
        )
        self._record_result("failed", job_id, code, message)
        self.log.info("job=%s 报失败 code=%s retryable=%s", job_id, code, retryable)

    def _report_cancelled(self, job_id: str) -> None:
        if self._post_safe(f"/internal/jobs/{job_id}/cancelled", {"reason": "user"}):
            self.log.info("job=%s 已报 cancelled", job_id)
        self._record_result("cancelled", job_id)

    # 管理面
    def admin_state(self) -> dict[str, Any]:
        payload = {
            "name": self.name, "workerId": self.settings.worker_id,
            "adminPort": self.admin.port, "controlPlaneUrl": self.settings.control_plane_url,
            "reserveMib": self.reserve_mib,
            "models": [m.as_register_payload() for m in self.models.values()],
        }
        payload.update(self.state.snapshot())
        return payload

    def set_crashed(self, crashed: bool) -> dict[str, Any]:
        with self.state.lock:
            self.state.crashed = crashed
        if crashed:
            self.resume_event.clear()
            self.log.info("worker=%s 进入 crash：停心跳和轮询", self.name)
        else:
            self.resume_event.set()
            self.log.info("worker=%s 恢复：继续心跳和轮询", self.name)
        return self.admin_state()

    def arm_oom(self) -> dict[str, Any]:
        with self.state.lock:
            self.state.oom_armed = True
        self.log.info("worker=%s 已布置下次运行 OOM", self.name)
        return self.admin_state()

    def apply_config(self, data: dict[str, Any]) -> dict[str, Any]:
        allowed = {"freeMib", "externalMib", "totalMib", "jobSec", "failMode", "failRate", "seed"}
        unknown = sorted(set(data) - allowed)
        if unknown:
            raise ConfigError(f"未知配置项: {', '.join(unknown)}")
        with self.state.lock:
            total = data.get("totalMib", self.state.total_mib)
            if not isinstance(total, int) or total < 0:
                raise ConfigError("totalMib 必须是非负整数")
            free = data.get("freeMib", min(self.state.free_mib, total))
            if not isinstance(free, int) or not 0 <= free <= total:
                raise ConfigError("freeMib 必须是 0..totalMib 的整数")
            external = data.get("externalMib", min(self.state.external_mib, total))
            if not isinstance(external, int) or not 0 <= external <= total:
                raise ConfigError("externalMib 必须是 0..totalMib 的整数")
            job_sec = data.get("jobSec", self.state.job_sec)
            if not isinstance(job_sec, (int, float)) or job_sec <= 0:
                raise ConfigError("jobSec 必须是正数")
            fail_mode = data.get("failMode", self.state.fail_mode)
            if fail_mode not in FAIL_MODES:
                raise ConfigError(f"failMode 必须是 {sorted(FAIL_MODES)}")
            fail_rate = data.get("failRate", self.state.fail_rate)
            if not isinstance(fail_rate, (int, float)) or not 0 <= fail_rate <= 1:
                raise ConfigError("failRate 必须在 0..1 之间")
            seed = data.get("seed", self.state.seed)
            if not isinstance(seed, int):
                raise ConfigError("seed 必须是整数")
            self.state.total_mib = total
            self.state.free_mib = free
            self.state.external_mib = external
            self.state.job_sec = float(job_sec)
            self.state.fail_mode = fail_mode
            self.state.fail_rate = float(fail_rate)
            self.state.seed = seed
        self.rng = random.Random(seed)
        self.log.info("worker=%s 管理面配置已更新: %s", self.name, data)
        return self.admin_state()

def main() -> int:
    logging.basicConfig(
        level=os.environ.get("FAKE_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        settings = Settings.from_env()
    except ConfigError as exc:
        print(f"配置错误: {exc}", file=sys.stderr)
        return 1
    worker = FakeWorker(settings)

    def _stop(_signum: int, _frame: Any) -> None:
        worker.request_stop()

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, _stop)
    try:
        worker.run()
    except (ConfigError, httpx.HTTPError) as exc:
        print(f"启动失败: {exc}", file=sys.stderr)
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
