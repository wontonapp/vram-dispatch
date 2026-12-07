import { createServer, type RequestListener } from 'node:http'
import type { AddressInfo } from 'node:net'
import { describe, expect, it, vi } from 'vitest'
import { assertPublicWebhook, fireWebhook, privateAddress } from '../src/webhooks.js'
import type { Config } from '../src/config.js'
import type { JobRow } from '../src/types.js'

function job(url: string): JobRow {
  return { id: 'job_x', webhook_url: url } as JobRow
}

const body = { jobId: 'job_x', status: 'succeeded', modelKey: 'm', artifacts: [], error: null, finishedAt: 1 }
const config = { webhookTimeoutSec: 1 } as Config

async function listen(handler: RequestListener): Promise<{ url: string; close: () => Promise<void> }> {
  const server = createServer(handler)
  const listening = Promise.withResolvers<void>()
  server.listen(0, '127.0.0.1', () => listening.resolve())
  await listening.promise
  const { port } = server.address() as AddressInfo
  return {
    url: `http://127.0.0.1:${port}`,
    close: () => {
      const closed = Promise.withResolvers<void>()
      server.close(() => closed.resolve())
      return closed.promise
    },
  }
}

describe('webhook 地址', () => {
  it('识别 v4/v6 私有、回环、link-local、映射与 NAT64', () => {
    for (const ip of ['127.0.0.1', [10, 1, 2, 3].join('.'), '100.64.1.2', '169.254.169.254', '100.64.0.1']) {
      expect(privateAddress(ip)).toBe(true)
    }
    expect(privateAddress('::1')).toBe(true)
    expect(privateAddress('fe80::1')).toBe(true)
    expect(privateAddress('::ffff:7f00:1')).toBe(true)
    expect(privateAddress('::ffff:a9fe:a9fe')).toBe(true)
    expect(privateAddress('::ffff:127.0.0.1')).toBe(true)
    expect(privateAddress('::ffff:93.184.216.34')).toBe(false)
    expect(privateAddress('64:ff9b::127.0.0.1')).toBe(true)
    expect(privateAddress('64:ff9b::7f00:1')).toBe(true)
    expect(privateAddress('ff02::1')).toBe(true)
    expect(privateAddress('2001:db8::1')).toBe(false)
    expect(privateAddress('93.184.216.34')).toBe(false)
  })

  it('方括号 IPv6 能正确剥掉并拦截回环', async () => {
    await expect(assertPublicWebhook('http://[::1]:9999/hook')).rejects.toThrow(/内网或回环/)
    await expect(assertPublicWebhook('http://[2001:db8::1]/hook')).resolves.toBeUndefined()
  })

  it('307 跳到回环不跟随，重试仍只打第一跳', async () => {
    let second = 0
    const target = await listen((_req, res) => {
      second += 1
      res.writeHead(200).end()
    })
    let first = 0
    const entry = await listen((_req, res) => {
      first += 1
      res.writeHead(307, { location: `${target.url}/two` }).end()
    })
    const warn = vi.fn()
    try {
      fireWebhook(job(entry.url), body, config, { warn }, { validate: async () => {}, retryDelaysMs: [0, 0] })
      await vi.waitFor(() => expect(warn).toHaveBeenCalledTimes(1))
      expect(first).toBe(3)
      expect(second).toBe(0)
    } finally {
      await entry.close()
      await target.close()
    }
  })

  it('每次实际发送前都复检解析结果', async () => {
    let hits = 0
    const entry = await listen((_req, res) => {
      hits += 1
      res.writeHead(200).end()
    })
    const validate = vi.fn(async () => {
      throw new Error('解析到内网')
    })
    const warn = vi.fn()
    try {
      fireWebhook(job(entry.url), body, config, { warn }, { validate, retryDelaysMs: [0, 0] })
      await vi.waitFor(() => expect(warn).toHaveBeenCalledTimes(1))
      expect(validate).toHaveBeenCalledTimes(3)
      expect(hits).toBe(0)
    } finally {
      await entry.close()
    }
  })
})
