# vram-dispatch

一台或多台 GPU 上排队跑生成任务，按显存余量决定什么时候换模型。同一张卡上还跑着别人的服务时，它会先把自己的模型卸掉给人家让路，余量不够就绝不硬加载。

它只负责排队和调度，不认识具体模型：图片、视频、音乐、超分都行，只要能包成一个本机 HTTP 小服务（Runner）。

## 装起来

需要 Docker 与 Docker Compose。

```bash
cp .env.example .env
# 改掉 .env 里的 API_TOKEN 和 WORKER_TOKEN，各生成一个：
#   openssl rand -hex 24
docker compose up -d
```

打开 `http://localhost:3700` 就是只读状态页。默认附带两个假 GPU 机器，没有显卡也能把提交、排队、进度、取消走一遍。

有显卡时把 `.env` 的 `COMPOSE_PROFILES` 改成 `gpu`（还想留着假机器就写 `fake,gpu`），并把 `DOCKER_GID` 改成宿主 `docker` 组的 gid（`getent group docker`；worker 容器用普通用户访问 socket），再把 `worker/config.example.yaml` 改成自己的 Runner 清单，重新 `docker compose up -d`。

## 怎么用

业务方拿着 `API_TOKEN` 提交任务：

```bash
curl -X POST http://localhost:3700/v1/jobs \
  -H "Authorization: Bearer $API_TOKEN" \
  -H "X-On-Behalf-Of: alice" \
  -H "Content-Type: application/json" \
  -d '{"modelKey":"fake-image","kind":"image","input":{"prompt":"一只猫"}}'
```

返回 `jobId` 后，带同样的令牌和 `X-On-Behalf-Of`，用 `GET /v1/jobs/:id` 查状态，`GET /v1/jobs/:id/events` 订阅进度（SSE），`POST /v1/jobs/:id/cancel` 取消，`GET /v1/jobs/:id/artifacts/:name` 下载产物。

完整字段、错误码和 Worker 接口在 [docs/protocol.md](docs/protocol.md)。

每人默认最多同时排 5 个任务、每天 100 点额度（图 1、音乐/超分 3、视频 4 或 8），超了返回 429。数值在 `.env` 里改。

## 状态页

`http://localhost:3700`：排队多少、每台机器还剩多少空间、正在做什么、最近失败。页面只读：显示排队、机器和最近失败可标已读、展开技术详情；机器点开是详情抽屉。不含提示词、用户 id、任务 id、机器 id/真实主机名和原始报错。手机打开也能用，支持亮/暗主题和添加到主屏。

## GPU 机器

Worker 每 2 秒读一次 NVML：自己 Runner 占多少、别人占多少、还剩多少。它的规则：

- 目标模型已经加载，余量够才接单；
- 要换模型，先卸掉自己空闲的模型，重测仍不够就报“放不下”，绝不硬起；
- 没有任务、显存又被外部进程吃掉时，主动卸掉自己的空闲模型；
- 单卡同一时间只跑一个任务。

Runner 是监听 `127.0.0.1:<端口>` 的进程或容器，实现 5 个端点（`/runner/info`、`load`、`unload`、`run`、`interrupt`），由 `runners.yaml` 配置。示例见 `worker/config.example.yaml`，部署细节见 [worker/README.md](worker/README.md)。

## 假 worker

联调和 CI 用它，行为与真 worker 一样，可调显存、耗时和故障：

```bash
cd fake-worker
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
CONTROL_PLANE_URL=http://localhost:3700 WORKER_TOKEN=... FAKE_NAME=fake-3 \
  .venv/bin/python fake_worker.py
```

管理接口和参数见 [fake-worker/README.md](fake-worker/README.md)。

## 开发

控制面是 TypeScript + Fastify + SQLite（WAL）；worker 是 Python + `nvidia-ml-py`。

```bash
cd control-plane
npm ci
npm test          # 单元与行为测试，全部用假 worker / 假 Runner
npm run typecheck
npm run lint
npm run dev       # 读 .env 里的令牌，监听 3700

cd ../fake-worker
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest -q

cd ../worker
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/pytest -q
```

没有显卡时 worker 的测试只跑假 NVML。CI 在 GitHub 托管的 Ubuntu 上跑 lint、类型检查、测试、双假 worker 并发集成测试和镜像构建。

## 目录

```
control-plane/   控制面（API、调度、SQLite、状态页）
worker/          真 GPU worker（NVML、准入、Runner 管理）
fake-worker/     CI 与联调用的假 worker
docs/protocol.md 三份协议契约
```

## 多机与扩容

在新机器上再起一个 worker，指向同一个 `CONTROL_PLANE_URL`、用同一个 `WORKER_TOKEN` 即可。控制面按机器上报的模型和实时显存派单。

产物默认存控制面本地盘，按 14 天/200 GB 回收。多机大文件可以继续用本地盘 + 反向代理，接口层已经支持 Range。

## 许可

本仓库是自有代码；运行在独立容器里的上游项目保留它们自己的许可证（例如 Runner 常用 ComfyUI，GPL-3.0，不链接进本仓库）。

代码依赖许可证：fastify（MIT）、@fastify/static（MIT）、zod（MIT）、httpx（BSD-3-Clause）、PyYAML（MIT）、nvidia-ml-py（BSD-3-Clause）。以上都不含 GPL/AGPL。

界面图标来自 [kubai-icons](https://github.com/kubai087/kubai-icons) 0.21.1（MIT），拉丁字体来自 Geist（OFL），许可证随文件放在 `control-plane/public/`。
