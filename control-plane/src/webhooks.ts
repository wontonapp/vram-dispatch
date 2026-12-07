import { createHmac } from 'node:crypto'
import { lookup } from 'node:dns/promises'
import { isIP } from 'node:net'
import type { Config } from './config.js'
import type { JobRow } from './types.js'

export interface WebhookJob {
  jobId: string
  status: string
  modelKey: string
  artifacts: { name: string; mime: string; bytes: number; sha256: string }[]
  error: { code: string; message: string } | null
  finishedAt: number
}

const RETRY_DELAYS_MS = [2000, 10_000]

function privateV4(ip: string): boolean {
  const [a, b] = ip.split('.').map(Number) as [number, number]
  return (
    a === 0 ||
    a === 10 ||
    a === 127 ||
    (a === 100 && b >= 64 && b <= 127) ||
    (a === 169 && b === 254) ||
    (a === 172 && b >= 16 && b <= 31) ||
    (a === 192 && b === 168) ||
    a >= 224
  )
}

function mappedV4(tail: string): string | null {
  if (isIP(tail) === 4) return tail
  const parts = tail.split(':')
  if (parts.length !== 2) return null
  const high = Number.parseInt(parts[0]!, 16)
  const low = Number.parseInt(parts[1]!, 16)
  if (!Number.isFinite(high) || !Number.isFinite(low)) return null
  return `${high >> 8}.${high & 255}.${low >> 8}.${low & 255}`
}

export function privateAddress(ip: string): boolean {
  if (isIP(ip) === 4) return privateV4(ip)
  const low = ip.toLowerCase()
  if (low === '::1' || low === '::') return true
  if (low.startsWith('ff') || low.startsWith('fe8') || low.startsWith('fe9') || low.startsWith('fea') || low.startsWith('feb')) {
    return true
  }
  if (low.startsWith('fc') || low.startsWith('fd')) return true
  if (low.startsWith('::ffff:')) {
    const v4 = mappedV4(low.slice(7))
    return v4 ? privateV4(v4) : true
  }
  // NAT64 前缀通常把 IPv4 藏在最后 32 位。
  if (low.startsWith('64:ff9b::')) {
    const v4 = mappedV4(low.split(':').slice(-2).join(':'))
    return v4 ? privateV4(v4) : true
  }
  return false
}

/** Webhooks are called by the control plane; do not let them hit its own network. */
export async function assertPublicWebhook(url: string): Promise<void> {
  const host = new URL(url).hostname.replace(/^\[|\]$/g, '')
  const addresses = await lookup(host, { all: true, verbatim: true }).catch(() => [])
  if (addresses.length === 0) throw new Error('回调地址解析不到')
  if (addresses.some((entry) => privateAddress(entry.address))) {
    throw new Error('回调地址落在内网或回环地址')
  }
}

export interface FireOptions {
  /** Re-checked before every attempt; injectable for tests. */
  validate?: (url: string) => Promise<void>
  retryDelaysMs?: number[]
}

/** Terminal-state webhook with HMAC and bounded retries; never blocks a job. */
export function fireWebhook(
  job: JobRow,
  body: WebhookJob,
  config: Config,
  log: { warn: (msg: string) => void },
  options: FireOptions = {},
): void {
  if (!job.webhook_url) return
  const payload = JSON.stringify(body)
  const signature = config.webhookSecret
    ? `sha256=${createHmac('sha256', config.webhookSecret).update(payload).digest('hex')}`
    : null
  const validate = options.validate ?? assertPublicWebhook
  const delays = options.retryDelaysMs ?? RETRY_DELAYS_MS
  const attempt = async (round: number): Promise<void> => {
    try {
      await validate(job.webhook_url!)
      const response = await fetch(job.webhook_url!, {
        method: 'POST',
        redirect: 'error',
        headers: {
          'content-type': 'application/json',
          ...(signature ? { 'x-dispatch-signature': signature } : {}),
        },
        body: payload,
        signal: AbortSignal.timeout(config.webhookTimeoutSec * 1000),
      })
      if (!response.ok) throw new Error(`HTTP ${response.status}`)
    } catch (error) {
      if (round < delays.length) {
        setTimeout(() => void attempt(round + 1), delays[round])
        return
      }
      log.warn(`webhook ${job.id} 失败：${error instanceof Error ? error.message : String(error)}`)
    }
  }
  void attempt(0)
}
