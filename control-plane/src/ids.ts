import { randomBytes } from 'node:crypto'

const ALPHABET = '0123456789abcdefghijklmnopqrstuvwxyz'

/** 24 random base36 characters: unguessable ids without a UUID dependency. */
export function randomId(prefix: string): string {
  const bytes = randomBytes(24)
  let out = ''
  for (const byte of bytes) out += ALPHABET[byte % ALPHABET.length]
  return `${prefix}${out}`
}

export function jobId(): string {
  return randomId('job_')
}

export function workerId(): string {
  return randomId('wkr_')
}
