import { afterEach, describe, expect, it } from 'vitest'
import { API, WORKER_ID, completeJob, harness, poll, registerWorker, submit, takeJob, type Harness } from './helpers.js'

let current: Harness | null = null
afterEach(async () => {
  await current?.close()
  current = null
})

/** Reads a fetch stream until `needle` shows up, so tests never hang on SSE. */
async function readUntil(reader: ReadableStreamDefaultReader<Uint8Array>, needle: string): Promise<string> {
  const decoder = new TextDecoder()
  let seen = ''
  for (let i = 0; i < 200; i += 1) {
    const timeout = new Promise<null>((resolve) => setTimeout(() => resolve(null), 2000))
    const chunk = await Promise.race([reader.read(), timeout])
    if (chunk === null) break
    if (chunk.done) break
    seen += decoder.decode(chunk.value, { stream: true })
    if (seen.includes(needle)) return seen
  }
  return seen
}

describe('任务事件流', () => {
  it('先发快照，再随阶段和进度推送', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await submit(current, 'u_a')
    const base = await current.built.app.listen({ host: '127.0.0.1', port: 0 })
    const controller = new AbortController()
    const response = await fetch(`${base}/v1/jobs/${id}/events`, {
      headers: { authorization: API, 'x-on-behalf-of': 'u_a' },
      signal: controller.signal,
    })
    expect(response.status).toBe(200)
    expect(response.headers.get('content-type')).toContain('text/event-stream')
    const reader = response.body!.getReader()
    const snapshot = await readUntil(reader, 'event: snapshot')
    expect(snapshot).toContain('"status":"queued"')

    await current.built.scheduler.tick()
    await poll(current)
    await current.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running', progress: 0.4, step: 4, totalSteps: 10 },
    })
    const progress = await readUntil(reader, 'event: progress')
    expect(progress).toContain('"progress":0.4')
    controller.abort()
  })

  it('终态任务连上后补完即关', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    await current.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/fail`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { code: 'invalid_input', retryable: false, message: '输入不对' },
    })
    const base = await current.built.app.listen({ host: '127.0.0.1', port: 0 })
    const response = await fetch(`${base}/v1/jobs/${id}/events`, { headers: { authorization: API, 'x-on-behalf-of': 'u_a' } })
    const text = await response.text()
    expect(text).toContain('event: snapshot')
    expect(text).toContain('event: error')
    expect(text).toContain('invalid_input')
  })
})

describe('任务事件流收尾', () => {
  it('成功时推 done 并关闭连接', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    const base = await current.built.app.listen({ host: '127.0.0.1', port: 0 })
    const response = await fetch(`${base}/v1/jobs/${id}/events`, { headers: { authorization: API, 'x-on-behalf-of': 'u_a' } })
    const reader = response.body!.getReader()
    await readUntil(reader, 'event: snapshot')
    await completeJob(current, id, 'bye')
    const rest = await readUntil(reader, 'event: done')
    expect(rest).toContain('"status":"succeeded"')
    const end = await reader.read()
    expect(end.done).toBe(true)
  })
})

describe('断线重放', () => {
  it('Last-Event-ID 之后的事件会补发', async () => {
    current = await harness()
    await registerWorker(current)
    const id = await takeJob(current)
    await current.built.app.inject({
      method: 'POST',
      url: `/internal/jobs/${id}/lease`,
      headers: { 'x-worker-token': current.workerToken, 'x-worker-id': WORKER_ID },
      payload: { stage: 'running', progress: 0.5, step: 5, totalSteps: 10 },
    })
    const last = (current.built.db.prepare('SELECT MAX(id) AS id FROM job_events WHERE job_id = ?').get(id) as { id: number }).id
    await completeJob(current, id, 'replay')
    const base = await current.built.app.listen({ host: '127.0.0.1', port: 0 })
    const response = await fetch(`${base}/v1/jobs/${id}/events`, {
      headers: { authorization: API, 'x-on-behalf-of': 'u_a', 'last-event-id': String(last - 1) },
    })
    const text = await response.text()
    expect(text).toContain('event: progress')
    expect(text).toContain('"progress":0.5')
    expect(text).toContain('event: done')
  })
})
