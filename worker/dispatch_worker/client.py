"""控制面 HTTP 客户端：所有走 httpx，401 抛 Unauthorized，4xx 记日志。"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import AsyncIterator
from pathlib import Path
from urllib.parse import quote

import httpx

log = logging.getLogger(__name__)

ARTIFACT_CHUNK = 256 * 1024


class ControlPlaneError(RuntimeError):
    """控制面调用失败（网络或非 2xx）。"""


class Unauthorized(ControlPlaneError):
    """WORKER_TOKEN 不对，启动期直接退出。"""


class ProtocolMismatch(ControlPlaneError):
    """协议主版本不一致。"""


class ControlPlane:
    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        timeout_sec: float = 30.0,
    ) -> None:
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers={"X-Worker-Token": token},
            timeout=httpx.Timeout(timeout_sec),
            transport=transport,
        )

    def set_worker_id(self, worker_id: str) -> None:
        self._client.headers["X-Worker-Id"] = worker_id

    async def close(self) -> None:
        await self._client.aclose()

    @staticmethod
    def _error_text(resp: httpx.Response) -> str:
        try:
            body = resp.json()
            err = body.get("error", {})
            return f"{err.get('code', '')}: {err.get('message', '')}"
        except (ValueError, AttributeError):
            return resp.text[:200]

    async def _request(
        self,
        method: str,
        path: str,
        *,
        payload: dict | None = None,
        timeout: float | None = None,
    ) -> httpx.Response:
        kwargs: dict = {}
        if payload is not None:
            kwargs["json"] = payload
        if timeout is not None:
            kwargs["timeout"] = timeout
        try:
            resp = await self._client.request(method, path, **kwargs)
        except httpx.HTTPError as exc:
            raise ControlPlaneError(f"{method} {path} 网络错误：{exc}") from exc
        if resp.status_code == 401:
            raise Unauthorized(f"{method} {path} 401：{self._error_text(resp)}")
        if resp.status_code >= 400:
            log.warning("%s %s 返回 %d：%s", method, path, resp.status_code, self._error_text(resp))
            raise ControlPlaneError(
                f"{method} {path} → {resp.status_code} {self._error_text(resp)}"
            )
        return resp

    async def register(self, payload: dict) -> dict:
        resp = await self._request("POST", "/internal/workers/register", payload=payload)
        body = resp.json()
        session = body.get("sessionToken")
        if isinstance(session, str) and session:
            self._client.headers["X-Worker-Token"] = session
        return body

    async def heartbeat(self, worker_id: str, payload: dict, timeout: float | None = None) -> dict:
        resp = await self._request(
            "POST", f"/internal/workers/{worker_id}/heartbeat", payload=payload, timeout=timeout
        )
        return resp.json()

    async def poll(self, worker_id: str, payload: dict, hold_sec: float) -> dict | None:
        resp = await self._request(
            "POST",
            f"/internal/workers/{worker_id}/poll",
            payload=payload,
            timeout=hold_sec + 10,
        )
        if resp.status_code == 204:
            return None
        return resp.json()

    async def insufficient(self, job_id: str, free_mib: int, loaded_models: list[str]) -> None:
        await self._request(
            "POST",
            f"/internal/jobs/{job_id}/insufficient",
            payload={"freeMib": free_mib, "loadedModels": loaded_models},
        )

    async def lease(self, job_id: str, payload: dict) -> dict:
        resp = await self._request("POST", f"/internal/jobs/{job_id}/lease", payload=payload)
        return resp.json()

    async def upload_artifact(self, job_id: str, name: str, mime: str, path: Path) -> dict:
        """流式 PUT，边读边算 sha256；返回服务端回执。"""
        digest = hashlib.sha256()

        async def body() -> AsyncIterator[bytes]:
            with path.open("rb") as fh:
                while chunk := fh.read(ARTIFACT_CHUNK):
                    digest.update(chunk)
                    yield chunk

        try:
            resp = await self._client.put(
                f"/internal/jobs/{job_id}/artifacts/{quote(name, safe='')}",
                content=body(),
                headers={"Content-Type": "application/octet-stream", "X-Artifact-Mime": mime},
            )
        except httpx.HTTPError as exc:
            raise ControlPlaneError(f"上传产物 {name} 网络错误：{exc}") from exc
        if resp.status_code == 401:
            raise Unauthorized(f"上传产物 {name} 401")
        if resp.status_code >= 400:
            log.warning("上传产物 %s 返回 %d：%s", name, resp.status_code, self._error_text(resp))
            raise ControlPlaneError(f"上传产物 {name} → {resp.status_code}")
        receipt = resp.json()
        receipt["localSha256"] = digest.hexdigest()
        return receipt

    async def complete(self, job_id: str, artifacts: list[dict], metrics: dict) -> None:
        await self._request(
            "POST",
            f"/internal/jobs/{job_id}/complete",
            payload={"artifacts": artifacts, "metrics": metrics},
        )

    async def fail(self, job_id: str, code: str, retryable: bool, message: str) -> None:
        await self._request(
            "POST",
            f"/internal/jobs/{job_id}/fail",
            payload={"code": code, "retryable": retryable, "message": message},
        )

    async def cancelled(self, job_id: str, reason: str) -> None:
        await self._request(
            "POST", f"/internal/jobs/{job_id}/cancelled", payload={"reason": reason}
        )

    async def unregister(self, worker_id: str) -> None:
        await self._request("POST", f"/internal/workers/{worker_id}/unregister")


def dumps(payload: dict) -> str:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
