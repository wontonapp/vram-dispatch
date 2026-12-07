import { createHash } from 'node:crypto'
import { mkdtemp, mkdir, readFile, readdir, stat, utimes, writeFile } from 'node:fs/promises'
import os from 'node:os'
import path from 'node:path'
import { describe, expect, it } from 'vitest'
import { LocalArtifactStore } from '../src/storage.js'

async function makeJob(root: string, id: string, bytes: number, ageDays: number): Promise<void> {
  const dir = path.join(root, '2026', '01', id)
  await mkdir(dir, { recursive: true })
  await writeFile(path.join(dir, 'out.bin'), Buffer.alloc(bytes))
  const at = new Date(Date.now() - ageDays * 86_400_000)
  await utimes(dir, at, at)
}

describe('产物落盘', () => {
  it('摘要不符不覆盖旧文件、不留临时文件', async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'vram-store-'))
    const store = new LocalArtifactStore(root, 100, 14, 1000)
    const good = Buffer.from('good')
    const at = new Date('2026-01-02T00:00:00Z')
    await store.save('job_a', 'out.bin', (async function* () { yield good })(), at, createHash('sha256').update(good).digest('hex'))
    const bad = Buffer.from('bad')
    await expect(
      store.save('job_a', 'out.bin', (async function* () { yield bad })(), at, '0'.repeat(64)),
    ).rejects.toMatchObject({ status: 422 })
    expect((await readFile(store.pathFor('job_a', 'out.bin', at))).toString()).toBe('good')
    const dir = path.dirname(store.pathFor('job_a', 'out.bin', at))
    expect((await readdir(dir)).filter((name) => name.includes('.part-'))).toEqual([])
  })
})

describe('产物回收', () => {
  it('超过总上限时先删最旧的', async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'vram-store-'))
    const store = new LocalArtifactStore(root, 100, 14, 30)
    await makeJob(root, 'job_old', 20, 0.2)
    await makeJob(root, 'job_new', 20, 0)
    const removed = await store.cleanup()
    expect(removed).toBe(1)
    await expect(stat(path.join(root, '2026', '01', 'job_old'))).rejects.toThrow()
    expect((await stat(path.join(root, '2026', '01', 'job_new'))).isDirectory()).toBe(true)
  })

  it('过期的不论大小都删', async () => {
    const root = await mkdtemp(path.join(os.tmpdir(), 'vram-store-'))
    const store = new LocalArtifactStore(root, 100, 1, 1000)
    await makeJob(root, 'job_old', 1, 2)
    await makeJob(root, 'job_new', 1, 0)
    expect(await store.cleanup()).toBe(1)
    await expect(stat(path.join(root, '2026', '01', 'job_old'))).rejects.toThrow()
  })
})
