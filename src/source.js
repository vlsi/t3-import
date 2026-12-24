import { createReadStream, existsSync } from 'node:fs'

/** A session whose history is missing or incomplete. The message is the reason shown to the user. */
export class UnreadableSession extends Error {}

/** Prints why a session was skipped. Rethrows any error other than {@link UnreadableSession}. */
export function reportSkipped(id, error) {
  if (!(error instanceof UnreadableSession)) throw error
  console.error(`Skipping session ${id}: ${error.message}`)
}

export function requireSource(path, hint = '') {
  if (!existsSync(path)) throw Error(`Missing ${path}. Pass the source profile with --source-home${hint}.`)
  return path
}

async function* lines(path) {
  let pending = ''
  for await (const chunk of createReadStream(path, { encoding: 'utf8', highWaterMark: 512 * 1024 })) {
    const parts = chunk.split('\n')
    parts[0] = pending + parts[0]
    pending = parts.pop()
    yield* parts
  }
  if (pending) yield pending
}

/**
 * Yields each object of a JSON Lines log with its `path:line` position.
 *
 * @throws {UnreadableSession} when a line is not a JSON object
 */
export async function* jsonRows(path) {
  let number = 0
  for await (const line of lines(path)) {
    number++
    if (!line.trim()) continue
    const at = path + ':' + number
    let row
    try { row = JSON.parse(line) } catch {}
    if (!row || typeof row !== 'object') throw new UnreadableSession(at + ' is not a JSON object')
    yield { row, at }
  }
}
