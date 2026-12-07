import path from 'node:path'
import { describe, expect, it } from 'vitest'
import { loadConfig } from '../src/config.js'

const base = {
  API_TOKEN: 'a1b2c3d4e5f6g7h8i9j0',
  WORKER_TOKEN: 'k1l2m3n4o5p6q7r8s9t0',
}

describe('配置', () => {
  it('缺令牌直接报错', () => {
    expect(() => loadConfig({})).toThrow()
  })

  it('.env 里的空可选项按缺省值走', () => {
    const config = loadConfig({ ...base, PUBLIC_DIR: '', WEBHOOK_SECRET: '', PORT: '3701' })
    expect(config.publicDir).toBe(path.resolve(new URL('../public', import.meta.url).pathname))
    expect(config.webhookSecret).toBeUndefined()
    expect(config.port).toBe(3701)
  })

  it('拒绝示例/低熵令牌和相同的两个令牌', () => {
    expect(() => loadConfig({ API_TOKEN: 'change-me-service-token-1', WORKER_TOKEN: 'b'.repeat(20) })).toThrow(/占位/)
    expect(() => loadConfig({ API_TOKEN: 'a'.repeat(20), WORKER_TOKEN: 'a'.repeat(20) })).toThrow(/相同/)
    expect(() => loadConfig({ API_TOKEN: 'aaaaaaaaaaaaaaaaaaaa', WORKER_TOKEN: 'b'.repeat(20) })).toThrow(/熵/)
  })

  it('退避时间校验', () => {
    expect(() => loadConfig({ ...base, RETRY_BACKOFF_SEC: '5,x' })).toThrow(/RETRY_BACKOFF_SEC/)
  })
})
