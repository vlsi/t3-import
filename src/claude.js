import { readDesktop } from './desktop.js'
import { createReadStream } from 'node:fs'
import { readdir } from 'node:fs/promises'
import { basename, join } from 'node:path'

async function* jsonLines(path) {
  let pending = ''
  for await (const chunk of createReadStream(path, { encoding: 'utf8', highWaterMark: 512 * 1024 })) {
    const lines = chunk.split('\n')
    lines[0] = pending + lines[0]
    pending = lines.pop()
    yield* lines
  }
  if (pending) yield pending
}

function contentText(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content.flatMap(block => {
    if (block.type === 'text') return [block.text]
    if (block.type === 'image') return ['[image]']
    return []
  }).join('\n')
}

export async function readClaude(path) {
  const id = basename(path, '.jsonl')
  const messages = []
  const seen = new Set()
  const entrypoints = new Set()
  let custom, generated, cwd, branch, model
  let number = 0
  for await (const line of jsonLines(path)) {
    number++
    if (!line.trim()) continue
    let row
    try { row = JSON.parse(line) }
    catch {
      console.error('Skipping malformed Claude session:', path + ':' + number)
      return null
    }
    if (row.type === 'custom-title') custom = row.customTitle
    if (row.type === 'ai-title') generated = row.aiTitle
    if (row.entrypoint && (row.type === 'user' || row.type === 'assistant')) {
      entrypoints.add(row.entrypoint)
    }
    if (row.isSidechain || row.isMeta || row.isCompactSummary || row.isApiErrorMessage) continue
    if (row.type !== 'user' && row.type !== 'assistant') continue
    if (row.uuid && seen.has(row.uuid)) continue
    if (row.uuid) seen.add(row.uuid)
    const text = contentText(row.message?.content)
    if (!text.trim() || /^<(local-command-|command-name>|system-reminder>)/.test(text)) continue
    const time = Date.parse(row.timestamp)
    if (!Number.isFinite(time)) throw Error('Invalid timestamp at ' + path + ':' + number)
    cwd = row.cwd || cwd
    branch = row.gitBranch || branch
    if (row.type === 'assistant' && row.message.model && row.message.model !== '<synthetic>') {
      model = row.message.model
    }
    messages.push({ time, role: row.type, text })
  }
  if (!messages.length) return null
  return {
    cli: entrypoints.size === 1 && entrypoints.has('cli'),
    provider: 'claudeAgent', id, cwd, branch, model: model || 'claude-sonnet-4-6',
    title: custom || generated, created: messages[0].time, updated: messages.at(-1).time,
    messages: () => messages
  }
}

export async function claude(home, run, desktop) {
  const root = join(home, 'projects')
  const sessions = new Map()
  let empty = 0
  for (const dir of await readdir(root, { withFileTypes: true })) {
    if (!dir.isDirectory()) continue
    const directory = join(root, dir.name)
    for (const f of await readdir(directory, { withFileTypes: true })) {
      if (!f.isFile() || !/^[a-f0-9-]{36}\.jsonl$/i.test(f.name)) continue
      const session = await readClaude(join(directory, f.name))
      if (!session) { empty++; continue }
      const previous = sessions.get(session.id)
      const latest = previous && previous.updated >= session.updated ? previous : session
      if (previous) latest.cli = previous.cli && session.cli
      sessions.set(session.id, latest)
    }
  }
  if (empty) console.error('Claude files with no conversation text:', empty)
  if (desktop) {
    const records = await readDesktop(desktop)
    let matched = 0
    for (const s of sessions.values()) {
      const record = records.get(s.id)
      if (!record) continue
      matched++
      s.cli = false
      s.title = record.title || s.title
      s.lastActivity = record.lastActivity
      s.archived = record.archived
      s.originCwd = record.originCwd
    }
    console.error('Matched Claude Desktop sessions:', matched)
  }
  for (const session of sessions.values()) {
    const parentId = session.cwd?.match(/\/([0-9a-f-]{36})\/scratchpad(?:\/|$)/i)?.[1]
    const parent = sessions.get(parentId)
    if (parent) session.originCwd = parent.originCwd || parent.cwd
  }
  return run(sessions.values())
}
