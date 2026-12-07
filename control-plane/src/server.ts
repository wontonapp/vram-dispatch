import Fastify, { type FastifyError, type FastifyInstance } from 'fastify'
import fastifyStatic from '@fastify/static'
import { mkdirSync } from 'node:fs'
import { clusterStatus } from './cluster.js'
import type { Config } from './config.js'
import { openDb, type Db } from './db.js'
import { EventHub } from './events.js'
import { HttpError } from './http.js'
import { JobService } from './jobs.js'
import { clientRoutes } from './routes/client.js'
import { publicRoutes } from './routes/public.js'
import { workerRoutes } from './routes/workers.js'
import { Scheduler } from './scheduler.js'
import { LocalArtifactStore } from './storage.js'
import { WorkerService } from './workers.js'

export interface Built {
  app: FastifyInstance
  db: Db
  hub: EventHub
  scheduler: Scheduler
  store: LocalArtifactStore
  close: () => Promise<void>
}

export async function buildServer(config: Config, now: () => number = () => Math.floor(Date.now() / 1000)): Promise<Built> {
  mkdirSync(config.artifactsDir, { recursive: true })
  const db = openDb(config.dbPath)
  const hub = new EventHub(db)
  const store = new LocalArtifactStore(config.artifactsDir, config.artifactMaxFileBytes, config.artifactRetentionDays, config.artifactTotalBytes)
  const app = Fastify({ logger: { level: config.logLevel }, trustProxy: config.trustProxy, bodyLimit: 1200 * 1024 })
  const jobs = new JobService(db, config, hub, store, now, app.log)
  const scheduler = new Scheduler(db, config, jobs, hub, now)
  const workers = new WorkerService(db, config, hub, jobs, scheduler, now)

  app.addContentTypeParser('application/octet-stream', (_request, payload, done) => done(null, payload))
  // Cancel/complete style calls may legitimately have no body; Fastify's
  // default JSON parser rejects an empty one.
  app.addContentTypeParser('application/json', { parseAs: 'string' }, (_request, body, done) => {
    if (body === '') {
      done(null, undefined)
      return
    }
    try {
      done(null, JSON.parse(body as string))
    } catch (error) {
      done(error as Error)
    }
  })
  app.addHook('onSend', async (_request, reply) => {
    reply.header('access-control-allow-origin', '*')
    reply.header('access-control-allow-headers', 'authorization,content-type,x-on-behalf-of,x-worker-token,x-worker-id,x-artifact-mime,x-artifact-sha256')
    reply.header('access-control-allow-methods', 'GET,POST,PUT,OPTIONS')
  })
  app.options('/*', (_request, reply) => reply.status(204).send())

  app.setErrorHandler((error, _request, reply) => {
    // Fastify types this as unknown in the generic overload; the runtime error always carries FastifyError fields.
    const failure = error as FastifyError
    if (failure instanceof HttpError) {
      if (failure.retryAfterSec !== undefined) reply.header('retry-after', String(failure.retryAfterSec))
      reply.status(failure.status).send({
        error: { code: failure.code, message: failure.message, ...(failure.retryAfterSec === undefined ? {} : { retryAfterSec: failure.retryAfterSec }) },
      })
      return
    }
    if (failure.statusCode === 413) {
      reply.status(413).send({ error: { code: 'too_large', message: '请求体太大' } })
      return
    }
    if (failure.statusCode === 400) {
      reply.status(400).send({ error: { code: 'invalid_json', message: '请求体不是合法 JSON' } })
      return
    }
    app.log.error(failure)
    reply.status(failure.statusCode ?? 500).send({ error: { code: 'internal', message: '控制面内部错误' } })
  })

  app.setNotFoundHandler((request, reply) => {
    if (request.url.startsWith('/v1/') || request.url.startsWith('/internal/')) {
      reply.status(404).send({ error: { code: 'not_found', message: '没有这个接口' } })
      return
    }
    reply.status(404).send({ error: { code: 'not_found', message: '没有这个文件' } })
  })

  await app.register(fastifyStatic, {
    root: config.publicDir,
    index: false,
    cacheControl: false,
    setHeaders: (reply, pathName) => {
      if (pathName.endsWith('sw.js') || pathName.endsWith('index.html')) reply.setHeader('cache-control', 'no-cache')
      else reply.setHeader('cache-control', 'public, max-age=3600')
    },
  })

  publicRoutes(app, { db, hub, config, now })
  clientRoutes(app, { config, db, hub, jobs, store, now })
  workerRoutes(app, { config, db, hub, jobs, workers, scheduler, store, now })

  const cleanup = setInterval(() => {
    void store.cleanup().catch((error: unknown) => app.log.warn(`产物清理失败：${String(error)}`))
  }, 3_600_000)
  cleanup.unref()

  const panel = setInterval(() => {
    hub.publishCluster(clusterStatus(db, now(), config.workerLostSec))
  }, 2000)
  panel.unref()
  return {
    app,
    db,
    hub,
    scheduler,
    store,
    close: async () => {
      clearInterval(cleanup)
      clearInterval(panel)
      scheduler.stop()
      await app.close()
      db.close()
    },
  }
}
