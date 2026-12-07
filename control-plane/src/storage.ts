import { createHash } from 'node:crypto'
import { createReadStream, createWriteStream } from 'node:fs'
import { mkdir, readdir, rename, rm, stat } from 'node:fs/promises'
import { pipeline } from 'node:stream/promises'
import { Transform } from 'node:stream'
import path from 'node:path'
import type { Db } from './db.js'
import { HttpError } from './http.js'

const SAFE_NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/

export interface StoredFile {
  bytes: number
  sha256: string
}

function safeName(name: string): string {
  if (!SAFE_NAME.test(name) || name === '.' || name === '..') {
    throw new HttpError(422, 'invalid_request', `产物名不合法：${name}`)
  }
  return name
}

/** Local disk artifacts with a size ceiling and a daily sweeper. */
export class LocalArtifactStore {
  constructor(
    readonly root: string,
    readonly maxFileBytes: number,
    readonly retentionDays: number,
    readonly totalBytes: number,
  ) {}

  /** Paths are date-sharded so a day's cleanup is one directory walk. */
  pathFor(jobId: string, name: string, at = new Date()): string {
    const yyyy = String(at.getUTCFullYear())
    const mm = String(at.getUTCMonth() + 1).padStart(2, '0')
    return path.join(this.root, yyyy, mm, jobId, safeName(name))
  }

  async save(
    jobId: string,
    name: string,
    stream: AsyncIterable<Buffer>,
    at?: Date,
    expectedSha256?: string,
  ): Promise<StoredFile> {
    const target = this.pathFor(jobId, name, at)
    await mkdir(path.dirname(target), { recursive: true })
    const temp = `${target}.part-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2)}`
    const hash = createHash('sha256')
    let bytes = 0
    const limit = this.maxFileBytes
    const meter = new Transform({
      transform(chunk: Buffer, _encoding, callback) {
        bytes += chunk.length
        if (bytes > limit) {
          callback(new HttpError(413, 'too_large', `产物超过 ${limit} 字节`))
          return
        }
        hash.update(chunk)
        callback(null, chunk)
      },
    })
    try {
      await pipeline(stream, meter, createWriteStream(temp, { flags: 'wx' }))
      const sha256 = hash.digest('hex')
      if (expectedSha256 && expectedSha256 !== sha256) {
        throw new HttpError(422, 'invalid_request', 'sha256 和声明的不一致')
      }
      await rename(temp, target)
      return { bytes, sha256 }
    } catch (error) {
      await rm(temp, { force: true })
      throw error
    }
  }

  async open(jobId: string, name: string, at?: Date) {
    const file = this.pathFor(jobId, name, at)
    return { file, stats: await stat(file).catch(() => null) }
  }

  stream(file: string, start?: number, end?: number) {
    return createReadStream(file, { start, end })
  }

  /** Drops shard directories older than the retention window. */
  async cleanup(now = Date.now()): Promise<number> {
    const cutoff = now - this.retentionDays * 86_400_000
    let removed = 0
    const years = await readdir(this.root, { withFileTypes: true }).catch(() => [])
    const jobDirs: { dir: string; size: number; mtimeMs: number }[] = []
    for (const year of years) {
      const monthsForSize = await readdir(path.join(this.root, year.name), { withFileTypes: true }).catch(() => [])
      for (const month of monthsForSize) {
        if (!month.isDirectory()) continue
        const monthDir = path.join(this.root, year.name, month.name)
        for (const job of await readdir(monthDir, { withFileTypes: true }).catch(() => [])) {
          if (!job.isDirectory()) continue
          const full = path.join(monthDir, job.name)
          const info = await stat(full).catch(() => null)
          if (!info) continue
          const files = await readdir(full, { withFileTypes: true }).catch(() => [])
          let size = 0
          for (const file of files) {
            if (file.isFile()) size += (await stat(path.join(full, file.name)).catch(() => ({ size: 0 }))).size
          }
          jobDirs.push({ dir: full, size, mtimeMs: info.mtimeMs })
        }
      }
    }
    let total = jobDirs.reduce((sum, row) => sum + row.size, 0)
    for (const row of jobDirs.sort((a, b) => a.mtimeMs - b.mtimeMs)) {
      if (total <= this.totalBytes && row.mtimeMs >= cutoff) continue
      await rm(row.dir, { recursive: true, force: true })
      total -= row.size
      removed += 1
    }
    for (const year of years) {
      if (!year.isDirectory()) continue
      const months = await readdir(path.join(this.root, year.name), { withFileTypes: true }).catch(() => [])
      for (const month of months) {
        if (!month.isDirectory()) continue
        const dir = path.join(this.root, year.name, month.name)
        const jobs = await readdir(dir, { withFileTypes: true }).catch(() => [])
        for (const job of jobs) {
          if (!job.isDirectory()) continue
          const full = path.join(dir, job.name)
          const info = await stat(full).catch(() => null)
          if (info && info.mtimeMs < cutoff) {
            await rm(full, { recursive: true, force: true })
          }
        }
        const leftover = await readdir(dir).catch(() => [])
        if (leftover.length === 0) await rm(dir, { recursive: true, force: true }).catch(() => undefined)
      }
    }
    return removed
  }

  /** Deletes artifact rows and files for a job (used when a job is retried). */
  async dropJob(db: Db, jobId: string, createdAt: number): Promise<void> {
    db.prepare('DELETE FROM artifacts WHERE job_id = ?').run(jobId)
    const yyyy = String(new Date(createdAt * 1000).getUTCFullYear())
    const mm = String(new Date(createdAt * 1000).getUTCMonth() + 1).padStart(2, '0')
    await rm(path.join(this.root, yyyy, mm, jobId), { recursive: true, force: true })
  }
}
