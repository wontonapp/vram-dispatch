import type { FastifyInstance } from 'fastify'
import type { Db } from '../db.js'
import type { EventHub } from '../events.js'
import { route } from '../http.js'
import { clusterStatus } from '../cluster.js'
import type { Config } from '../config.js'

export function publicRoutes(app: FastifyInstance, deps: { db: Db; hub: EventHub; config: Config; now: () => number }): void {
  app.get('/healthz', (_request, reply) => reply.send({ ok: true }))

  app.get(
    '/v1/cluster/status',
    route(async (_request, reply) => {
      reply.header('cache-control', 'no-store').send(clusterStatus(deps.db, deps.now(), deps.config.workerLostSec))
    }),
  )

  app.get(
    '/v1/cluster/events',
    route(async (_request, reply) => {
      reply.hijack()
      reply.raw.writeHead(200, {
        'content-type': 'text/event-stream',
        'cache-control': 'no-cache, no-transform',
        connection: 'keep-alive',
        'x-accel-buffering': 'no',
      })
      let closed = false
      const sink = {
        write: (chunk: string) => {
          if (!closed) reply.raw.write(chunk)
          return true
        },
        close: () => {
          closed = true
          reply.raw.end()
        },
      }
      sink.write(`event: snapshot\ndata: ${JSON.stringify(clusterStatus(deps.db, deps.now(), deps.config.workerLostSec))}\n\n`)
      const unsubscribe = deps.hub.subscribeCluster(sink)
      const ping = setInterval(() => sink.write(': ping\n\n'), 15_000)
      reply.raw.on('close', () => {
        closed = true
        clearInterval(ping)
        unsubscribe()
      })
    }),
  )

  app.get('/', (_request, reply) => reply.sendFile('index.html'))
  app.get('/status', (_request, reply) => reply.sendFile('index.html'))
}
