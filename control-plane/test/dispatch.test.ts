import { afterEach, describe, expect, it } from 'vitest'
import { API, WORKER_ID, completeJob, harness, heartbeat, job, poll, registerWorker, submit, takeJob, type Harness } from './helpers.js'

let current: Harness | null = null
afterEach(async () => {
  await current?.close()
  current = null
})

async function start(overrides = {}): Promise<Harness> {
  current = await harness(overrides)
  return current
}

describe('调度', () => {
  it('终态后的迟到租约不把任务改回 running', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    await completeJob(h, id)
    const res = await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running' },
    })
    expect(res.statusCode).toBe(200)
    expect((await job(h, id)).status).toBe('succeeded')
  })

  it('没单时 poll 回 204', async () => {
    const h = await start()
    await registerWorker(h)
    const res = await h.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/poll`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: {
        freeMib: 30_000,
        usedMib: 2_768,
        externalUsedMib: 0,
        managedUsedMib: 0,
        loadedModels: [],
        currentModel: null,
        burstCount: 0,
        runningJobs: [],
        state: 'ready',
      },
    })
    expect(res.statusCode).toBe(204)
  })

  it('A 交 10 单、B 交 1 单时 B 在第 2 轮被调度', async () => {
    const h = await start({ maxQueuedPerUser: 20 })
    await registerWorker(h)
    const first = await submit(h, 'u_a')
    const b = await submit(h, 'u_b')
    for (let i = 0; i < 9; i += 1) await submit(h, 'u_a')
    await h.built.scheduler.tick()
    const handed = await poll(h)
    expect((handed?.job as { jobId: string }).jobId).toBe(first)
    await completeJob(h, first)
    await heartbeat(h)
    await h.built.scheduler.tick()
    const second = await poll(h)
    expect((second?.job as { jobId: string }).jobId).toBe(b)
  })

  it('同一用户的热模型优先于换装，超过饥饿上限后换别的模型', async () => {
    const h = await start()
    await registerWorker(h, [
      { modelKey: 'm', needMib: 20_000 },
      { modelKey: 'n', needMib: 20_000 },
    ])
    const hot = await takeJob(h, 'u_a', 'm')
    await completeJob(h, hot)
    await heartbeat(h, 30_000, { loadedModels: ['m'], currentModel: 'm', burstCount: 1 })
    const cold = await submit(h, 'u_a', 'n')
    const again = await submit(h, 'u_a', 'm')
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(again)
    expect((await job(h, hot)).status).toBe('succeeded')
    expect((await job(h, cold)).status).toBe('queued')
  })

  it('排队最久的其他模型超过 maxStarveSec 时插队', async () => {
    const h = await start({ maxStarveSec: 0 })
    await registerWorker(h, [
      { modelKey: 'm', needMib: 20_000 },
      { modelKey: 'n', needMib: 20_000 },
    ])
    const hot = await takeJob(h, 'u_a', 'm')
    await completeJob(h, hot)
    const cold = await submit(h, 'u_a', 'n')
    await submit(h, 'u_a', 'm')
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(cold)
  })

  it('resident 模型也算进可回收显存，能换大模型', async () => {
    const h = await start()
    await registerWorker(h, [
      { modelKey: 'big', needMib: 20_000, policy: 'resident' },
      { modelKey: 'other', needMib: 10_000 },
    ])
    const resident = await takeJob(h, 'u_a', 'big')
    await completeJob(h, resident)
    await heartbeat(h, 4_000, { loadedModels: ['big'] })
    const id = await submit(h, 'u_a', 'other')
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(id)
  })

  it('饥饿判断先过滤本机不支持的模型', async () => {
    const h = await start({ maxStarveSec: 0 })
    await registerWorker(h, [
      { modelKey: 'p', needMib: 10_000 },
      { modelKey: 'm', needMib: 10_000 },
    ])
    const hot = await takeJob(h, 'u_a', 'p')
    await completeJob(h, hot)
    await heartbeat(h, 30_000, { loadedModels: ['p'] })
    h.clock.advance(1)
    await submit(h, 'u_a', 'nope')
    h.clock.advance(1)
    const cold = await submit(h, 'u_a', 'm')
    const hotAgain = await submit(h, 'u_a', 'p')
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(cold)
    expect((await job(h, hotAgain)).status).toBe('queued')
  })

  it('显存不够时绝不派单，worker 报 insufficient 后回队并冷却', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await submit(h, 'u_a')
    await heartbeat(h, 10_000)
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('queued')

    await heartbeat(h, 30_000)
    await h.built.scheduler.tick()
    const handed = await poll(h)
    expect((handed?.job as { jobId: string }).jobId).toBe(id)
    const refused = await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/insufficient`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { workerId: WORKER_ID },
    })
    expect(refused.statusCode).toBe(200)
    expect((await job(h, id)).status).toBe('queued')

    await h.built.scheduler.tick()
    expect((await poll(h))?.job).toBeUndefined()
    h.clock.advance(31)
    await heartbeat(h, 30_000)
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(id)
  })

  it('失联但未到租约超时的 worker 重注册会释放旧单', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    h.clock.advance(20)
    const again = await h.built.app.inject({
      method: 'POST',
      url: '/internal/workers/register',
      headers: { 'x-worker-token': h.config.workerToken },
      payload: { workerId: WORKER_ID, name: 'again', gpuName: 'x', vramTotalMib: 30_000, models: [{ modelKey: 'fake-image', needMib: 23_500 }] },
    })
    expect(again.statusCode).toBe(200)
    h.workerToken = (again.json() as { sessionToken: string }).sessionToken
    await heartbeat(h, 30_000)
    expect((await job(h, id)).status).toBe('queued')
    h.clock.advance(6)
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(id)
  })

  it('重注册清空旧显存和已加载快照', async () => {
    const h = await start()
    await registerWorker(h)
    await heartbeat(h, 12_345, { loadedModels: ['fake-image'] })
    h.clock.advance(20)
    await h.built.app.inject({
      method: 'POST',
      url: '/internal/workers/register',
      headers: { 'x-worker-token': h.config.workerToken },
      payload: { workerId: WORKER_ID, name: 'again', gpuName: 'x', vramTotalMib: 30_000, models: [] },
    })
    const row = h.built.db.prepare('SELECT free_mib, loaded_models, current_model, burst_count FROM workers WHERE id = ?').get(WORKER_ID) as unknown as {
      free_mib: number | null
      loaded_models: string
      current_model: string | null
      burst_count: number
    }
    expect(row.free_mib).toBeNull()
    expect(row.loaded_models).toBe('[]')
    expect(row.current_model).toBeNull()
    expect(row.burst_count).toBe(0)
  })

  it('worker 失联 30 秒后任务重排，重试次数用尽后失败', async () => {
    const h = await start({ maxRetries: 1 })
    await registerWorker(h)
    const id = await takeJob(h)
    h.clock.advance(31)
    await h.built.scheduler.tick()
    let row = await job(h, id)
    expect(row.status).toBe('queued')
    expect(row.error).toMatchObject({ code: 'worker_lost', retryable: true })
    expect(row.attempts).toBe(1)

    h.clock.advance(6)
    await heartbeat(h, 30_000, { state: 'ready' })
    await h.built.scheduler.tick()
    await poll(h)
    h.clock.advance(31)
    await h.built.scheduler.tick()
    row = await job(h, id)
    expect(row.status).toBe('failed')
    expect((row.error as { code: string }).code).toBe('worker_lost')
  })

  it('超时任务直接失败且不重试', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    h.clock.advance(179)
    await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running', progress: 0.5 },
    })
    h.clock.advance(2)
    await h.built.scheduler.tick()
    const row = await job(h, id)
    expect(row.status).toBe('failed')
    expect(row.error).toMatchObject({ code: 'timeout', retryable: false })
    expect(row.attempts).toBe(1)
  })

  it('排队中取消立即生效并释放配额', async () => {
    const h = await start({ maxQueuedPerUser: 1 })
    const id = await submit(h, 'u_a')
    const cancel = await h.built.app.inject({
      method: 'POST',
      url: `/v1/jobs/${id}/cancel`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    expect(cancel.statusCode).toBe(200)
    expect((await job(h, id)).status).toBe('cancelled')
    // 配额已释放，可以再交。
    await submit(h, 'u_a')
  })

  it('运行中取消经心跳下发，worker 回报后成功取消', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    const cancel = await h.built.app.inject({
      method: 'POST',
      url: `/v1/jobs/${id}/cancel`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    expect(cancel.statusCode).toBe(202)
    const beat = await heartbeat(h, 30_000, { runningJobs: [id] })
    expect(beat.cancels).toContain(id)
    const ack = await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/cancelled`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { reason: 'user' },
    })
    expect(ack.statusCode).toBe(200)
    expect((await job(h, id)).status).toBe('cancelled')
  })

  it('还没领走的 assigned 任务直接取消', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await submit(h, 'u_a')
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('assigned')
    const cancel = await h.built.app.inject({
      method: 'POST',
      url: `/v1/jobs/${id}/cancel`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    expect(cancel.statusCode).toBe(200)
    expect((await job(h, id)).status).toBe('cancelled')
    expect(await poll(h)).toBeNull()
  })

  it('cancelling 丢失租约也会被回收，不用等到整单超时', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    await h.built.app.inject({
      method: 'POST',
      url: `/v1/jobs/${id}/cancel`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    h.clock.advance(31)
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('cancelled')
  })

  it('取消后的收尾从取消时刻算 60 秒，不是整单 deadline', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    await h.built.app.inject({
      method: 'POST',
      url: `/v1/jobs/${id}/cancel`,
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
    })
    h.clock.advance(61)
    // 每 20 秒续一次租约，避免走失联回收，专门测取消超时。
    for (let i = 0; i < 4; i += 1) {
      await h.built.app.inject({
        method: 'POST',
        url: `/internal/jobs/${id}/lease`,
        headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
        payload: { stage: 'running', progress: 0.2 },
      })
      h.clock.advance(20)
    }
    h.clock.advance(1)
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('cancelled')
  })

  it('心跳上报空 currentModel 不冲掉调度器记的亲和', async () => {
    const h = await start()
    await registerWorker(h, [
      { modelKey: 'm', needMib: 10_000 },
      { modelKey: 'n', needMib: 10_000 },
    ])
    const first = await takeJob(h, 'u_a', 'm')
    await completeJob(h, first)
    await heartbeat(h, 30_000, { loadedModels: ['m'], currentModel: null, burstCount: 0 })
    const cold = await submit(h, 'u_a', 'n')
    h.clock.advance(1)
    const hot = await submit(h, 'u_a', 'm')
    await h.built.scheduler.tick()
    expect(((await poll(h))?.job as { jobId: string }).jobId).toBe(hot)
    expect((await job(h, cold)).status).toBe('queued')
  })

  it('终态失败的迟到租约仍要求 worker 停下', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    h.clock.advance(179)
    await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running', progress: 0.5 },
    })
    h.clock.advance(2)
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('failed')
    const lease = await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running', progress: 0.9 },
    })
    expect((lease.json() as { cancel: boolean }).cancel).toBe(true)
  })

  it('加载超时保留 loading_timeout 错误码', async () => {
    const h = await start()
    await registerWorker(h)
    const id = await takeJob(h)
    h.clock.advance(299)
    await h.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'loading_model', progress: 0 },
    })
    h.clock.advance(2)
    await h.built.scheduler.tick()
    expect((await job(h, id)).error).toMatchObject({ code: 'loading_timeout' })
  })

  it('每日额度把在途任务算进去', async () => {
    const h = await start({ dailyCostUnits: 2 })
    await submit(h, 'u_a')
    await submit(h, 'u_a')
    const third = await h.built.app.inject({
      method: 'POST',
      url: '/v1/jobs',
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      payload: { modelKey: 'fake-image', input: {} },
    })
    expect(third.statusCode).toBe(429)
  })

  it('没单时 poll 不会在控制面立刻回 204', async () => {
    const h = await start({ pollHoldSec: 1 })
    await registerWorker(h)
    const started = performance.now()
    const res = await h.built.app.inject({
      method: 'POST',
      url: `/internal/workers/${WORKER_ID}/poll`,
      headers: { 'x-worker-token': h.workerToken, 'x-worker-id': WORKER_ID },
      payload: { freeMib: 30_000, usedMib: 2_768, state: 'ready' },
    })
    expect(res.statusCode).toBe(204)
    expect(performance.now() - started).toBeGreaterThan(800)
  })

  it('取消后 60 秒没收尾也收敛为已取消', async () => {
    const h = await start({ maxRetries: 0 })
    await registerWorker(h)
    const id = await takeJob(h)
    await h.built.app.inject({ method: 'POST', url: `/v1/jobs/${id}/cancel`, headers: { authorization: API, 'x-on-behalf-of': 'u_a' } })
    // 租约续着，worker 也一直不说取消完。
    await heartbeat(h, 30_000, { runningJobs: [id] })
    h.clock.advance(241)
    await heartbeat(h, 30_000, { runningJobs: [id] })
    await h.built.scheduler.tick()
    expect((await job(h, id)).status).toBe('cancelled')
  })
})
