# 协议契约

控制面、Worker、Runner 之间的全部接口。三份契约：

1. **客户端 → 控制面**：提交、查询、取消、进度。
2. **控制面 → Worker**：注册、心跳、领单、租约、取消、产物、结束。
3. **Worker → Runner**：本机模型进程的 5 个端点。

改这份文档等于改对外契约：字段只增不改，删除或改语义要升 `protocol` 版本。

- 当前版本：`1`
- 所有 JSON 字段为 camelCase；时间戳是秒级 Unix 整数（`createdAt` 等）。
- 所有请求体上限 1 MiB（产物上传除外），上传产物上限由 `ARTIFACT_MAX_BYTES` 决定。
- 未列出的字段请求方可以发，控制面忽略并原样存进 `input` 之外的元数据？不：只有 `input` 内部自由。

## 1. 状态机

```
queued ──► assigned ──► loading_model ──► running ──► uploading ──► succeeded
   │           │              │              │            │
   │           │              │              │            └──► failed
   │           │              │              └──► cancelling ──► cancelled
   │           │              └──► (worker 报 insufficient，回 queued，不计次数)
   │           └──► (租约 30s 不续，worker_lost，按重试规则回 queued 或 failed)
   ├──► cancelled（排队中取消，立即）
   └──► failed（超时、不可重试错误、重试次数用尽）
```

终态：`succeeded`、`failed`、`cancelled`。

## 2. 通用

- 控制面基址：`CONTROL_PLANE_URL`（默认 `http://127.0.0.1:3700`）。
- `GET /healthz` 公开，返回 `{"ok":true}`。
- 公开（不鉴权，仅供状态页）：`GET /`、`GET /status`、`GET /manifest.webmanifest`、`GET /icon.svg`、`GET /v1/cluster/status`、`GET /v1/cluster/events`。
- 其余客户端接口：`Authorization: Bearer $API_TOKEN`。用户身份取 `X-On-Behalf-Of`（优先）或请求体 `userId`，二者都有时必须一致，否则 422。
- Worker 接口：`X-Worker-Token: $WORKER_TOKEN`，不认 Bearer。
- 令牌比较用常量时间；缺失或不匹配返回 401 `{"error":{"code":"unauthorized","message":"..."}}`。
- 错误体统一：

```json
{ "error": { "code": "quota_exceeded", "message": "每人最多排队 5 个", "retryAfterSec": 30 } }
```

错误码：

| HTTP | code | 场景 |
|---|---|---|
| 400 | `invalid_json` | 请求体不是 JSON |
| 401 | `unauthorized` | 令牌缺失/错误 |
| 403 | `forbidden` | 用户不匹配 |
| 404 | `not_found` | 任务/worker 不存在 |
| 409 | `conflict` | 终态上再次操作 |
| 422 | `invalid_request` | 字段校验失败 |
| 429 | `quota_exceeded` | 排队数或当日额度超限 |
| 429 | `rate_limited` | 同一用户提交过快（可选） |
| 500 | `internal` | 控制面自身错误 |
| 503 | `unavailable` | 数据库/磁盘不可用 |

- 任务 id：`job_` + 24 位小写 base36；worker id：`wkr_` 前缀同理，由 worker 生成并持久化。

## 3. 客户端 API

### 3.1 提交任务

```http
POST /v1/jobs
Authorization: Bearer $API_TOKEN
X-On-Behalf-Of: u_alice          # 或请求体 userId
Content-Type: application/json

{
  "modelKey": "minimax-h3-image",
  "userId": "u_alice",
  "priority": "normal",           // high | normal | low，默认 normal
  "kind": "image",                // image | video | music | upscale，默认 image
  "timeoutSec": 180,              // 可选，上限 3600
  "idempotencyKey": "req_01J...", // 可选，同一用户内唯一
  "costUnits": 1,                 // 可选，缺省按 kind/duration 计算
  "webhookUrl": "https://gen.example.com/internal/webhooks/dispatch",
  "input": { "prompt": "...", "seed": 42 }
}
```

- `modelKey`：`[a-z0-9][a-z0-9._-]{0,127}`。
- `input`：任意 JSON 对象，≤ 900 KiB，控制面不解包。
- `webhookUrl`：只允许 `http(s)`。
- `idempotencyKey`：≤ 128 字符。重复提交返回原任务（202），内容不同也返回原任务。
- 同用户活跃任务（`queued`/`assigned`/`loading_model`/`running`/`uploading`/`cancelling`）≥ `MAX_QUEUED_PER_USER` → 429 `quota_exceeded`，带 `retryAfterSec`。
- 当日消耗 + 本单代价超过 `DAILY_COST_UNITS` → 429 同上。
- 代价：`image` 1、`music` 3、`upscale` 3；`video` 4（≤5 秒）或 8（>5 秒）；`costUnits` 可覆盖，范围 1–100。
- 默认超时：`image` 180、`video` 600、`music` 300、`upscale` 300 秒。

202：

```json
{ "jobId": "job_...", "status": "queued", "queuePosition": 2, "estimatedWaitSec": 95, "createdAt": 1796355600 }
```

- `queuePosition` 是该用户视角在全部排队任务中的序号（1 起）；`estimatedWaitSec` 基于已加载模型和近期样本粗估，只用于展示。

### 3.2 查询与公开状态

`GET /v1/jobs/:id`（鉴权 + `X-On-Behalf-Of`）→ 200，用户不符 403：

```json
{
  "id": "job_...",
  "modelKey": "minimax-h3-image",
  "userId": "u_alice",
  "priority": "normal",
  "kind": "image",
  "status": "running",
  "queuePosition": null,
  "progress": { "stage": "running", "progress": 0.4, "step": 8, "totalSteps": 20, "etaSec": 30, "message": "第 8/20 步" },
  "workerId": "wkr_...",
  "attempts": 1,
  "createdAt": 1796355600,
  "assignedAt": 1796355605,
  "startedAt": 1796355610,
  "finishedAt": null,
  "error": null,
  "artifacts": [{ "name": "out.png", "mime": "image/png", "bytes": 12345, "sha256": "..." }]
}
```

`GET /v1/jobs/:id/status`（鉴权 + `X-On-Behalf-Of`，用户不符 403）：只含 `id`、`status`、`progress`、`queuePosition`、`createdAt`、`finishedAt`、`error`。

### 3.3 取消

任务相关接口都要求业务令牌加 `X-On-Behalf-Of`，且必须等于 `job.user_id`，否则 403。

`POST /v1/jobs/:id/cancel`（鉴权 + `X-On-Behalf-Of`）→ 202：

```json
{ "id": "job_...", "status": "cancelling" }
```

- `queued` 立即变 `cancelled` 并释放配额。
- 运行中变 `cancelling`，Worker 在下一次租约响应里收到 `cancel: true`，转发 Runner `/runner/interrupt`，5 秒不退则 SIGKILL 该 Runner 子进程，随后报 `cancelled`。
- 已取消的再取消返回 200 当前状态；已成功/已失败返回 409 `conflict`。

### 3.4 任务事件 SSE

`GET /v1/jobs/:id/events`（鉴权）：`text/event-stream`。

```
id: 17
event: progress
data: {"stage":"running","progress":0.4,"step":8,"totalSteps":20,"etaSec":30}

```

事件类型：`snapshot`、`queue`、`stage`、`progress`、`done`、`error`。`snapshot` 只在连接建立时发一次（完整任务视图）。`done` 的 `data` 是 `{"status":"succeeded"}` 或 `{"status":"cancelled"}`；`error` 是 `{"code":"...","message":"...","retryable":false}`。

- 支持 `Last-Event-ID`：重连时补发该 id 之后的事件。
- 每 15 秒发 `: ping` 注释保活；终态后补完事件即关闭。
- 排队位次变化发 `queue`：`{"position":3,"estimatedWaitSec":120}`。

### 3.5 产物下载

`GET /v1/jobs/:id/artifacts/:name`（鉴权 + `X-On-Behalf-Of`）→ 200/206，`Content-Type` 用上传时声明的 mime，支持 `Range: bytes=start-end`，返回 `Accept-Ranges: bytes`、`ETag`（sha256）。未完成或不存在 404。

### 3.6 集群状态（公开）

`GET /v1/cluster/status`：

```json
{
  "generatedAt": 1796355600,
  "queue": {
    "total": 3,
    "byModel": [{ "modelKey": "minimax-h3-image", "queued": 3 }],
    "jobs": [{ "modelKey": "minimax-h3-image", "kind": "image", "priority": "normal", "waitingSec": 95 }]
  },
  "workers": [{
    "index": 0,
    "gpuName": "NVIDIA GeForce RTX 5090",
    "vramTotalMib": 32768,
    "freeMib": 20100,
    "externalUsedMib": 6000,
    "managedUsedMib": 6000,
    "state": "ready",
    "loadedModels": ["minimax-h3-image"],
    "running": [{ "modelKey": "minimax-h3-image", "progress": 0.4, "startedAt": 1796355610 }],
    "lastSeenAt": 1796355600
  }],
  "recentFailures": [{ "modelKey": "...", "code": "runner_crashed", "at": 1796355500 }]
}
```

- 不含 prompt、用户 id、jobId、worker id/真实主机名和原始错误文本；worker 用数组序号标识。
- 只列最近 24 小时的失败，最多 20 条。
- 已判定失联超过 30 秒的 worker 仍在列表里，`state` 为 `offline`。

`GET /v1/cluster/events`（公开 SSE）：连接时发 `snapshot`（同上的完整结构），之后每 2 秒或状态变化发 `cluster` 事件（同上）。15 秒 `: ping`。

### 3.7 Webhook

配置了 `webhookUrl` 的任务在进入终态时 POST。地址必须在提交时能解析到公网地址；回环、RFC1918、link-local 和云元数据地址一律 422（避免控制面被当 SSRF 跳板）：

```json
{ "jobId": "...", "status": "succeeded", "modelKey": "...", "artifacts": [...], "error": null, "finishedAt": 1796355700 }
```

- 头 `X-Dispatch-Signature: sha256=<hex>`，内容是 body 的 HMAC-SHA256；密钥 `WEBHOOK_SECRET`，未配置则不发签名。
- `WEBHOOK_TIMEOUT_SEC` 超时，最多 3 次（间隔 2s/10s），全部失败只记日志，不影响任务状态。

## 4. Worker API

### 4.1 注册

```http
POST /internal/workers/register
X-Worker-Token: $WORKER_TOKEN

{
  "workerId": "wkr_...",
  "name": "gpu-5090",
  "gpuName": "NVIDIA GeForce RTX 5090",
  "vramTotalMib": 32768,
  "version": "1.0.0",
  "models": [{
    "modelKey": "minimax-h3-image",
    "needMib": 23500,
    "runtimeHeadroomMib": 1500,
    "loadSecEst": 45,
    "policy": "on_demand"          // on_demand | resident | ephemeral
  }]
}
```

200：

```json
{
  "protocol": 1,
  "sessionToken": "…",
  "reserveMib": 2048,
  "heartbeatSec": 5,
  "pollHoldSec": 20,
  "leaseSec": 10,
  "leaseTtlSec": 30,
  "idleReleaseSec": 600
}
```

注册成功后后续所有 worker 调用改用响应里的 `sessionToken` 作 `X-Worker-Token`，并带 `X-Worker-Id`；共享的 `WORKER_TOKEN` 只用于注册。同一 `workerId` 仍在线时重复注册回 409。`vramTotalMib` 为 0 的 worker 不参与派发（可用于纯 Runner 机）。

### 4.2 心跳

每 `heartbeatSec` 一次：

```http
POST /internal/workers/:workerId/heartbeat
X-Worker-Token: $SESSION_TOKEN
X-Worker-Id: $WORKER_ID

{
  "freeMib": 20100,
  "usedMib": 12600,
  "externalUsedMib": 6000,
  "managedUsedMib": 6600,
  "loadedModels": ["minimax-h3-image"],
  "currentModel": "minimax-h3-image",
  "burstCount": 2,
  "runningJobs": ["job_..."],
  "state": "ready"                 // ready | draining | unloading | error
}
```

200：`{ "cancels": ["job_..."], "drain": false }`。

- 30 秒没有心跳的 worker 记失联；其 `assigned`/`loading_model`/`running`/`uploading` 任务按 `worker_lost` 重排或失败。
- 心跳里的 `freeMib` 只用于状态页和预判，实际准入以 worker 自己为准。
- 控制面判 `drain` 后不再派新单，worker 报 204 空。

### 4.3 长轮询领单

```http
POST /internal/workers/:workerId/poll
X-Worker-Token: $SESSION_TOKEN
X-Worker-Id: $WORKER_ID

{ "freeMib": 20100, "usedMib": 12600, "externalUsedMib": 6000, "managedUsedMib": 6600,
  "loadedModels": [], "currentModel": null, "burstCount": 0, "state": "ready" }
```

- 挂起至多 `pollHoldSec` 秒。有单：200：

```json
{
  "job": {
    "jobId": "job_...",
    "modelKey": "minimax-h3-image",
    "input": { "prompt": "..." },
    "timeoutSec": 180,
    "costUnits": 1
  },
  "cancels": []
}
```

- 没单：204，响应没有 body；200 的 body 里一定有 `job`。
- 领到单只是 `assigned`，worker 必须先做准入（§6），不够就 `insufficient`。
- 所有按任务的操作（insufficient、lease、artifact、complete、fail、cancelled）都要带 `X-Worker-Id: <workerId>` 与会话令牌；控制面据此拒绝被顶替的旧 worker。
- 同一 worker 同时只会有 1 个未完成任务；`poll` 在它有任务时仍可调用，返回 204。
- 待下发取消单也走 heartbeat 的 `cancels`，不靠 poll 的空回复捎带。

### 4.4 准入失败

```http
POST /internal/jobs/:jobId/insufficient
X-Worker-Token: $WORKER_TOKEN

{ "freeMib": 9000, "loadedModels": ["minimax-h3-image"] }
```

200 `{"status":"queued"}`。任务回队，`attempts` 不减，`retryAt = now + 2s`，本 worker 30 秒内不再被考虑这个模型（避免死循环）。

### 4.5 租约与进度

每 `leaseSec` 一次，直到任务结束：

```http
POST /internal/jobs/:jobId/lease
X-Worker-Token: $WORKER_TOKEN

{
  "stage": "running",              // loading_model | running | uploading
  "progress": 0.4, "step": 8, "totalSteps": 20, "etaSec": 30, "message": "第 8/20 步",
  "loadedModels": ["minimax-h3-image"], "freeMib": 12000, "externalUsedMib": 6000
}
```

200：`{ "cancel": false }`。`cancel: true` 后 worker 必须中断并把任务报 `cancelled`。租约 TTL `leaseTtlSec`，过期视为 worker 失联。

### 4.6 产物上传

```http
PUT /internal/jobs/:jobId/artifacts/:name
X-Worker-Token: $WORKER_TOKEN
Content-Type: application/octet-stream
X-Artifact-Mime: image/png
X-Artifact-Sha256: <hex>       # 可选，带上就校验

<二进制>
```

- `name`：`[A-Za-z0-9][A-Za-z0-9._-]{0,127}`；重复同名覆盖。
- 200：`{ "name": "...", "bytes": 12345, "sha256": "..." }`。
- 服务端边收边算 sha256，超过 `ARTIFACT_MAX_BYTES` 返回 413 并删除半截文件。

### 4.7 完成

```http
POST /internal/jobs/:jobId/complete
X-Worker-Token: $WORKER_TOKEN

{ "artifacts": [{ "name": "out.png", "mime": "image/png", "bytes": 12345, "sha256": "..." }],
  "metrics": { "loadMs": 44000, "runMs": 30000 } }
```

- 产物列表必须与已上传的一致（名字、字节、sha256），否则 422；控制面据此把任务置 `succeeded`。
- `metrics` 任意对象，仅存档。

### 4.8 失败 / 已取消

```http
POST /internal/jobs/:jobId/fail
{ "code": "runner_crashed", "retryable": true, "message": "..." }

POST /internal/jobs/:jobId/cancelled
{ "reason": "user" }
```

可重试码：`worker_lost`、`vram_preempted`、`runner_crashed`、`transient_network`。其余直接失败。重试由控制面做，worker 报完就丢任务。

### 4.9 退出

`POST /internal/workers/:workerId/unregister`，200。其未完成任务立即按 `worker_lost` 处理。

## 5. 重试、超时、配额

- 自动重试：仅上述可重试码；`MAX_RETRIES` 默认 2，退避 5s、15s；用尽后 `failed`。
- 超时：从 `assignedAt` 起算 `timeoutSec`；到点先下发取消，再置 `failed`（`code=timeout`，不重试）。
- 加载阶段单独上限 300 秒（`LOADING_TIMEOUT_SEC`），超时同样 `failed`。
- 排队中取消不消耗重试。
- 配额按用户：活跃任务数、当日代价（自然日，按完成时间计）。超限 429。

## 6. Worker 准入与退让

Worker 每次启动的账本都是空的。登记前先杀掉上一轮遗留的 Runner 进程和容器（pid/cid 落盘，命令行对得上才杀），再把清单里的模型都 `/runner/unload` 一遍；不清就把上一轮加载的显存算成“外部占用”，准入会一直不够。

Worker 每 2 秒用 NVML 采集：

- `managed`：自己拉起的 Runner 进程的显存；
- `external`：同卡其他进程；
- `free = total - managed - external`。

规则（按顺序）：

1. 目标模型已加载：`free >= runtimeHeadroomMib + reserve` 才接单；`runtimeHeadroomMib` 缺省 1500。
2. 需要换模型：先卸载自己所有空闲模型，重测 `free`，仍要 `free >= needMib + reserve` 才加载；否则报 `insufficient`，绝不硬起。
3. `needMib` 是模型在卡上的峰值估算，worker 应在加载后实测并拒绝超过 `needMib + runtimeHeadroomMib` 的膨胀（`vram_preempted`）。
4. 没有任务且 `free < reserve` 时，主动卸掉自己空闲的模型，把显存还给外部进程。
5. `resident` 策略不因空闲卸载，但外部压力下让路；`ephemeral` 跑完立即卸；`on_demand` 空闲 `idleReleaseSec` 后卸。
6. 有任务在跑时不卸正在用的模型；外部压力只影响下一个任务。

## 7. Worker ↔ Runner

Runner 是监听 `127.0.0.1:<port>` 的本地进程或容器，由 worker 拉起或预先起好。所有端点 JSON，Worker 超时 30 秒（`run` 除外）。

- `GET /runner/info` → `{ "models": [{ "modelKey", "needMib", "runtimeHeadroomMib", "loadSecEst", "policy" }] }`
- `POST /runner/load` `{ "modelKey" }` → 200 `{}`（加载完才返回）
- `POST /runner/unload` `{ "modelKey" }` → 200 `{}`（释放并 `empty_cache`）
- `POST /runner/run` `{ "jobId", "modelKey", "input" }` → `text/event-stream`，事件：
  - `event: progress` `data: {"progress":0.1,"step":1,"totalSteps":10,"message":"..."}`
  - `event: artifact` `data: {"name":"out.png","mime":"image/png","path":"/abs/path"}`
  - `event: done` 空 data；`event: error` `data: {"code":"runner_crashed","retryable":true,"message":"..."}`
- `POST /runner/interrupt` `{ "jobId" }` → 200 `{}`；5 秒内 `run` 流未结束，worker SIGTERM 再 SIGKILL。

`needMib`/`runtimeHeadroomMib` 缺省取配置。Runner 崩溃由 worker 报 `runner_crashed`。

## 8. 配置里的 Runner 清单

`RUNNERS_CONFIG` 指向 YAML：

```yaml
reserveMib: 2048
gpuIndex: 0
idleReleaseSec: 600
runners:
  - modelKey: minimax-h3-image
    url: http://127.0.0.1:8188
    command: ["docker", "run", "--rm", "--gpus", "all", "-p", "127.0.0.1:8188:8188", "comfyui:latest"]
    healthSec: 120
```

- `url` 已有进程就不写 `command`；写了两者都有则先探活，探不到就按 `command` 拉起。
- `command` 的 `{port}` 占位符由 worker 替换。
- 一个模型一个 Runner；同 `gpuIndex` 下串行。

## 9. 版本与兼容

- 注册/心跳返回 `protocol`。worker 与控制面主版本不同直接拒绝运行并在日志说明。
- 新增字段向后兼容；改语义升版本。
