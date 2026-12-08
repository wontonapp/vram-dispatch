"""Runner 进程管理：YAML 清单、按需拉起、SSE 解析、中断与杀进程组。

容器 Runner 不是 worker 子进程（docker CLI 是，容器内进程不是），所以 managed 显存
靠加载前后差值兜底（见 nvml.py）。杀 Runner 一律对整个进程组 SIGTERM，2 秒后 SIGKILL。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import signal
import socket
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import httpx
import yaml

from .admission import ModelSpec, Policy, Registry

log = logging.getLogger(__name__)

MODEL_KEY_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}$")
DEFAULT_HEADROOM_MIB = 1500
DEFAULT_HEALTH_SEC = 120
DEFAULT_LOAD_SEC_EST = 30
INFO_TIMEOUT_SEC = 5.0
CALL_TIMEOUT_SEC = 30.0
TERM_GRACE_SEC = 2.0


class RunnerConfigError(ValueError):
    """RUNNERS_CONFIG 内容不合法。"""


class RunnerError(RuntimeError):
    """Runner 探活/加载/运行失败。"""


class RunnerCrashed(RunnerError):
    """Runner 进程不在了。"""


@dataclass(frozen=True)
class RunnerConfig:
    reserve_mib: int
    gpu_index: int
    idle_release_sec: float
    runners: dict[str, ModelSpec]

    def registry(self) -> Registry:
        return Registry(self.runners.values())


def _as_int(raw: object, field_name: str, default: int | None = None) -> int:
    if raw is None:
        if default is None:
            raise RunnerConfigError(f"缺少 {field_name}")
        return default
    if isinstance(raw, bool) or not isinstance(raw, (int, str)):
        raise RunnerConfigError(f"{field_name} 必须是整数，实际是 {type(raw).__name__}")
    try:
        return int(raw)
    except ValueError:
        raise RunnerConfigError(f"{field_name} 必须是整数，实际是 {raw!r}") from None


def _parse_runner(raw: object, index: int) -> ModelSpec:
    if not isinstance(raw, dict):
        raise RunnerConfigError(f"runners[{index}] 必须是对象")
    model_key = raw.get("modelKey")
    if not isinstance(model_key, str) or not MODEL_KEY_RE.match(model_key):
        raise RunnerConfigError(f"runners[{index}].modelKey 不合法：{model_key!r}")
    url = raw.get("url")
    if url is not None:
        if not isinstance(url, str) or urlparse(url).scheme not in ("http", "https"):
            raise RunnerConfigError(f"{model_key}.url 必须是 http(s) 地址：{url!r}")
        if not urlparse(url).port:
            raise RunnerConfigError(f"{model_key}.url 必须带端口：{url!r}")
    command = raw.get("command")
    if command is not None:
        if not isinstance(command, list) or not command or not all(
            isinstance(part, str) for part in command
        ):
            raise RunnerConfigError(f"{model_key}.command 必须是非空字符串列表")
        command = [str(part) for part in command]
    if url is None and command is None:
        raise RunnerConfigError(f"{model_key} 至少要写 url 或 command")
    if url is None and not any("{port}" in part for part in command or []):
        raise RunnerConfigError(f"{model_key} 只有 command 时命令里必须用 {{port}} 占位")
    policy_raw = raw.get("policy", Policy.ON_DEMAND.value)
    try:
        policy = Policy(str(policy_raw))
    except ValueError:
        raise RunnerConfigError(
            f"{model_key}.policy 只能是 on_demand/resident/ephemeral：{policy_raw!r}"
        ) from None
    return ModelSpec(
        model_key=model_key,
        need_mib=_as_int(raw.get("needMib"), f"{model_key}.needMib"),
        runtime_headroom_mib=_as_int(
            raw.get("runtimeHeadroomMib"), f"{model_key}.runtimeHeadroomMib", DEFAULT_HEADROOM_MIB
        ),
        load_sec_est=_as_int(
            raw.get("loadSecEst"), f"{model_key}.loadSecEst", DEFAULT_LOAD_SEC_EST
        ),
        policy=policy,
        url=url,
        command=command,
        health_sec=_as_int(raw.get("healthSec"), f"{model_key}.healthSec", DEFAULT_HEALTH_SEC),
    )


def load_config(path: Path) -> RunnerConfig:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise RunnerConfigError(f"读不到 RUNNERS_CONFIG {path}：{exc}") from exc
    try:
        doc = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise RunnerConfigError(f"{path} 不是合法 YAML：{exc}") from exc
    if not isinstance(doc, dict):
        raise RunnerConfigError(f"{path} 顶层必须是映射")
    reserve = _as_int(doc.get("reserveMib"), "reserveMib")
    if reserve < 0:
        raise RunnerConfigError("reserveMib 不能为负")
    raw_runners = doc.get("runners")
    if not isinstance(raw_runners, list) or not raw_runners:
        raise RunnerConfigError("runners 必须是非空列表")
    specs = [_parse_runner(item, i) for i, item in enumerate(raw_runners)]
    keys = [spec.model_key for spec in specs]
    dupes = {key for key in keys if keys.count(key) > 1}
    if dupes:
        raise RunnerConfigError(f"runner modelKey 重复：{sorted(dupes)}")
    return RunnerConfig(
        reserve_mib=reserve,
        gpu_index=_as_int(doc.get("gpuIndex"), "gpuIndex", 0),
        idle_release_sec=float(_as_int(doc.get("idleReleaseSec"), "idleReleaseSec", 600)),
        runners={spec.model_key: spec for spec in specs},
    )


@dataclass
class RunnerEvent:
    kind: str
    data: dict


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def inject_cidfile(command: list[str], path: Path) -> list[str]:
    """给 docker run 加 --cidfile，worker 被 kill 后新进程能按 id 停掉遗留容器。"""
    if command[:2] != ["docker", "run"] or "--cidfile" in command:
        return command
    return [command[0], command[1], "--cidfile", str(path), *command[2:]]


class Runner:
    def __init__(self, spec: ModelSpec, pid_file: Path | None = None) -> None:
        self.spec = spec
        self.url = spec.url
        self.container = bool(spec.command and spec.command[0] == "docker")
        self.pid_file = pid_file
        self.cid_file = pid_file.with_suffix(".cid") if pid_file is not None else None
        self.proc: asyncio.subprocess.Process | None = None
        self._pumps: list[asyncio.Task] = []


    @property
    def pid(self) -> int | None:
        if self.proc is None or self.proc.returncode is not None:
            return None
        return self.proc.pid

    @property
    def alive(self) -> bool:
        return self.pid is not None

    def _spawn_command(self) -> tuple[list[str], str]:
        command = list(self.spec.command or [])
        if self.url:
            port = urlparse(self.url).port
            url = self.url
        else:
            port = _free_port()
            url = f"http://127.0.0.1:{port}"
        resolved = [part.replace("{port}", str(port)) for part in command]
        if self.cid_file is not None:
            resolved = inject_cidfile(resolved, self.cid_file)
        return resolved, url

    async def _pump(self, stream: asyncio.StreamReader | None, label: str) -> None:
        if stream is None:
            return
        while line := await stream.readline():
            text = line.decode("utf-8", "replace").rstrip()
            log.info("[runner %s] %s", self.spec.model_key, text)

    async def _clear_stale_cid(self) -> None:
        """docker run refuses an existing --cidfile; remove the old container first."""
        if self.cid_file is None or not self.cid_file.exists():
            return
        try:
            cid = self.cid_file.read_text(encoding="ascii").strip()
        except OSError:
            cid = ""
        self.cid_file.unlink(missing_ok=True)
        if not cid:
            return
        try:
            proc = await asyncio.create_subprocess_exec(
                "docker", "rm", "-f", cid,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
        except OSError:
            return
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), 15)

    async def spawn(self) -> None:
        await self._clear_stale_cid()
        command, url = self._spawn_command()
        log.info("拉起 Runner %s：%s", self.spec.model_key, " ".join(command))
        self.proc = await asyncio.create_subprocess_exec(
            *command,
            start_new_session=True,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        self.url = url
        if self.pid_file is not None:
            with contextlib.suppress(OSError):
                self.pid_file.write_text(f"{self.proc.pid}\n", encoding="ascii")
        self._pumps = [
            asyncio.create_task(self._pump(self.proc.stdout, "stdout")),
            asyncio.create_task(self._pump(self.proc.stderr, "stderr")),
        ]

    async def info(self) -> dict:
        if self.url is None:
            raise RunnerError(f"Runner {self.spec.model_key} 没有 url")
        try:
            async with httpx.AsyncClient(timeout=INFO_TIMEOUT_SEC) as client:
                resp = await client.get(f"{self.url}/runner/info")
        except httpx.HTTPError as exc:
            raise RunnerError(f"探活 {self.url}/runner/info 失败：{exc}") from exc
        if resp.status_code != 200:
            raise RunnerError(f"探活 {self.url}/runner/info 返回 {resp.status_code}")
        try:
            return resp.json()
        except ValueError:
            raise RunnerError(f"{self.url}/runner/info 不是 JSON") from None

    async def wait_healthy(self) -> None:
        deadline = asyncio.get_running_loop().time() + self.spec.health_sec
        last = "未知"
        while asyncio.get_running_loop().time() < deadline:
            if self.proc is not None and self.proc.returncode is not None:
                raise RunnerCrashed(
                    f"Runner {self.spec.model_key} 探活前就退出，返回码 {self.proc.returncode}"
                )
            try:
                info = await self.info()
            except RunnerError as exc:
                last = str(exc)
                await asyncio.sleep(1.0)
                continue
            models = [
                item.get("modelKey") for item in info.get("models", []) if isinstance(item, dict)
            ]
            if self.spec.model_key in models:
                return
            last = f"/runner/info 不含该模型：{models}"
            await asyncio.sleep(1.0)
        raise RunnerError(
            f"Runner {self.spec.model_key} {self.spec.health_sec}s 内没探活成功：{last}"
        )

    async def ensure(self) -> None:
        if self.proc is not None and self.proc.returncode is not None:
            # 崩溃过的进程留着返回码，重新拉起
            self.proc = None
        if self.url is not None:
            try:
                await self.info()
                return
            except RunnerError:
                if not self.spec.command:
                    raise
                log.info("Runner %s 探活失败，按配置拉起", self.spec.model_key)
        if self.url is None and not self.spec.command:
            raise RunnerError(f"Runner {self.spec.model_key} 既没有 url 也没有 command")
        await self.spawn()
        await self.wait_healthy()

    async def _post(self, path: str, payload: dict, timeout: float) -> dict:
        if self.url is None:
            raise RunnerError(f"Runner {self.spec.model_key} 没有 url")
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                resp = await client.post(f"{self.url}{path}", json=payload)
        except httpx.HTTPError as exc:
            if self.proc is not None and self.proc.returncode is not None:
                raise RunnerCrashed(
                    f"Runner {self.spec.model_key} 进程已退出（返回码 {self.proc.returncode}）"
                ) from exc
            raise RunnerError(f"调用 {path} 失败：{exc}") from exc
        if resp.status_code != 200:
            raise RunnerError(f"调用 {path} 返回 {resp.status_code}：{resp.text[:200]}")
        try:
            return resp.json()
        except ValueError:
            return {}

    async def load(self) -> None:
        await self.ensure()
        timeout = max(CALL_TIMEOUT_SEC, self.spec.load_sec_est * 3.0)
        await self._post("/runner/load", {"modelKey": self.spec.model_key}, timeout)

    async def unload(self) -> None:
        await self._post("/runner/unload", {"modelKey": self.spec.model_key}, CALL_TIMEOUT_SEC)

    async def interrupt(self, job_id: str) -> None:
        await self._post("/runner/interrupt", {"jobId": job_id}, 5.0)

    async def stream_run(self, job: dict) -> AsyncIterator[RunnerEvent]:
        if self.url is None:
            raise RunnerError(f"Runner {self.spec.model_key} 没有 url")
        payload = {
            "jobId": job["jobId"],
            "modelKey": job["modelKey"],
            "input": job.get("input", {}),
        }
        timeout = httpx.Timeout(CALL_TIMEOUT_SEC, read=None)
        try:
            async with (
                httpx.AsyncClient(timeout=timeout) as client,
                client.stream("POST", f"{self.url}/runner/run", json=payload) as resp,
            ):
                if resp.status_code != 200:
                    body = (await resp.aread())[:200].decode("utf-8", "replace")
                    raise RunnerError(f"/runner/run 返回 {resp.status_code}：{body}")
                event = ""
                data: list[str] = []
                async for line in resp.aiter_lines():
                    if not line:
                        if event:
                            yield self._event(event, data)
                            if event in ("done", "error"):
                                return
                        event, data = "", []
                        continue
                    if line.startswith(":"):
                        continue
                    key, _, value = line.partition(":")
                    value = value.removeprefix(" ")
                    if key == "event":
                        event = value
                    elif key == "data":
                        data.append(value)
        except httpx.HTTPError as exc:
            if self.proc is not None and self.proc.returncode is not None:
                raise RunnerCrashed(
                    f"Runner {self.spec.model_key} 进程已退出（返回码 {self.proc.returncode}）"
                ) from exc
            raise RunnerError(f"读取 /runner/run 流失败：{exc}") from exc

    @staticmethod
    def _event(kind: str, data: list[str]) -> RunnerEvent:
        payload: dict = {}
        raw = "\n".join(data)
        if raw:
            try:
                parsed = json.loads(raw)
            except ValueError:
                payload = {"message": raw}
            else:
                payload = parsed if isinstance(parsed, dict) else {"value": parsed}
        return RunnerEvent(kind, payload)

    async def kill(self) -> None:
        proc = self.proc
        try:
            if proc is None or proc.returncode is not None:
                return
            self._signal_group(proc.pid, signal.SIGTERM)
            try:
                await asyncio.wait_for(proc.wait(), TERM_GRACE_SEC)
            except TimeoutError:
                log.warning("Runner %s 2 秒没退出，SIGKILL 进程组", self.spec.model_key)
                self._signal_group(proc.pid, signal.SIGKILL)
                await proc.wait()
            await self._drain_pumps()
        finally:
            for path in (self.pid_file, self.cid_file):
                if path is not None:
                    path.unlink(missing_ok=True)

    @staticmethod
    def _signal_group(pid: int, sig: int) -> None:
        with contextlib.suppress(ProcessLookupError):
            os.killpg(os.getpgid(pid), sig)

    async def _drain_pumps(self) -> None:
        for task in self._pumps:
            if not task.done():
                task.cancel()
        self._pumps = []


class RunnerManager:
    def __init__(self, config: RunnerConfig, state_dir: Path | None = None) -> None:
        self.config = config
        self.state_dir = state_dir
        self.runners: dict[str, Runner] = {
            key: Runner(spec, state_dir / f"runner-{key}.pid" if state_dir else None)
            for key, spec in config.runners.items()
        }

    async def reap_stale(self) -> list[str]:
        """杀掉上一个 worker 留下的 Runner 和容器。

        worker 被 kill -9 时子进程不会跟着退（容器更是 dockerd 的孩子），新 worker 再拉一份
        会双份显存、旧模型又不在账上，准入永远不足。pid 文件对不上命令行就不杀，防 pid 复用。
        """
        reaped = []
        for key, runner in self.runners.items():
            pid_file = runner.pid_file
            if pid_file is not None and pid_file.exists():
                try:
                    pid = int(pid_file.read_text(encoding="ascii").strip())
                except (OSError, ValueError):
                    pid = 0
                if pid > 0 and self._is_our_process(pid, runner.spec):
                    with contextlib.suppress(ProcessLookupError):
                        os.killpg(os.getpgid(pid), signal.SIGKILL)
                    reaped.append(key)
                pid_file.unlink(missing_ok=True)
            if runner.cid_file is not None and runner.cid_file.exists():
                await self._remove_container(runner.cid_file)
        if reaped:
            log.info("清理上一轮遗留的 Runner：%s", "、".join(reaped))
        return reaped

    @staticmethod
    def _strip_cidfile(command: list[str]) -> list[str]:
        out = list(command)
        while "--cidfile" in out:
            index = out.index("--cidfile")
            out = out[:index] + out[index + 2 :]
        return out

    @classmethod
    def _matches(cls, actual: list[str], expected: list[str]) -> bool:
        if expected[:2] == ["docker", "run"] and "--cidfile" not in expected:
            actual = cls._strip_cidfile(actual)
        if len(actual) != len(expected):
            return False
        for index, (pattern, arg) in enumerate(zip(expected, actual, strict=True)):
            if "{port}" in pattern:
                regex = "^" + re.escape(pattern).replace(r"\{port\}", r"\d+") + "$"
                if re.fullmatch(regex, arg) is None:
                    return False
            elif index == 0:
                if Path(pattern).name != Path(arg).name:
                    return False
            elif pattern != arg:
                return False
        return True

    @classmethod
    def _is_our_process(cls, pid: int, spec: ModelSpec) -> bool:
        if not spec.command:
            return False
        try:
            if os.getpgid(pid) != pid:
                return False
            raw = Path(f"/proc/{pid}/cmdline").read_bytes()
        except OSError:
            return False
        actual = [part.decode("utf-8", "replace") for part in raw.split(b"\0") if part]
        return cls._matches(actual, spec.command)

    @staticmethod
    async def _remove_container(cid_file: Path) -> None:
        try:
            cid = cid_file.read_text(encoding="ascii").strip()
        except OSError:
            return
        finally:
            cid_file.unlink(missing_ok=True)
        if not cid:
            return
        proc = await asyncio.create_subprocess_exec(
            "docker", "rm", "-f", cid,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(proc.wait(), 15)
        log.info("删掉上一轮遗留的容器 %s", cid[:12])

    def get(self, model_key: str) -> Runner:
        try:
            return self.runners[model_key]
        except KeyError:
            raise LookupError(f"未配置模型 {model_key}") from None

    async def load(self, model_key: str) -> None:
        await self.get(model_key).load()

    async def unload(self, model_key: str) -> None:
        await self.get(model_key).unload()

    async def interrupt(self, model_key: str, job_id: str) -> None:
        await self.get(model_key).interrupt(job_id)

    def stream_run(self, job: dict) -> AsyncIterator[RunnerEvent]:
        return self.get(job["modelKey"]).stream_run(job)

    def live_pids(self) -> set[int]:
        return {runner.pid for runner in self.runners.values() if runner.pid is not None}

    async def kill_all(self) -> None:
        await asyncio.gather(*(runner.kill() for runner in self.runners.values()))
