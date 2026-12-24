import { readDesktop } from './desktop.js'
import { readdir } from 'node:fs/promises'
import { basename, join } from 'node:path'
import { jsonRows, reportSkipped, requireSource, UnreadableSession } from './source.js'

function contentText(content) {
  if (typeof content === 'string') return content
  if (!Array.isArray(content)) return ''
  return content.flatMap(block => {
    if (block.type === 'text') return [block.text]
    if (block.type === 'image') return ['[image]']
    return []
  }).join('\n')
}

/** @throws {UnreadableSession} when the log is malformed or a message has no valid timestamp */
export async function readClaude(path) {
  const id = basename(path, '.jsonl')
  const messages = []
  const seen = new Set()
  const entrypoints = new Set()
  let custom, generated, cwd, branch, model
  for await (const { row, at } of jsonRows(path)) {
    if (row.type === 'custom-title') custom = row.customTitle
    if (row.type === 'ai-title') generated = row.aiTitle
    if (row.entrypoint && (row.type === 'user' || row.type === 'assistant')) {
      entrypoints.add(row.entrypoint)
    }
    if (row.isSidechain || row.isMeta || row.isCompactSummary || row.isApiErrorMessage) continue
    if (row.type !== 'user' && row.type !== 'assistant') continue
    if (row.uuid && seen.has(row.uuid)) continue
    if (row.uuid) seen.add(row.uuid)
    // A reply can consist of tool calls alone, so the model is read before rows without text are dropped.
    if (row.type === 'assistant' && row.message?.model && row.message.model !== '<synthetic>') {
      model = row.message.model
    }
    const text = contentText(row.message?.content)
    if (!text.trim() || /^<(local-command-|command-name>|system-reminder>)/.test(text)) continue
    const time = Date.parse(row.timestamp)
    if (!Number.isFinite(time)) throw new UnreadableSession(at + ' has no valid timestamp')
    cwd = row.cwd || cwd
    branch = row.gitBranch || branch
    messages.push({ time, role: row.type, text })
  }
  if (!messages.length) return null
  return {
    cli: entrypoints.size === 1 && entrypoints.has('cli'),
    provider: 'claudeAgent', id, cwd, branch, model,
    title: custom || generated, created: messages[0].time, updated: messages.at(-1).time,
    messages: () => messages
  }
}

export async function claude(home, run, desktop) {
  const root = requireSource(join(home, 'projects'))
  const sessions = new Map()
  let empty = 0, skipped = 0
  for (const dir of await readdir(root, { withFileTypes: true })) {
    if (!dir.isDirectory()) continue
    const directory = join(root, dir.name)
    for (const f of await readdir(directory, { withFileTypes: true })) {
      if (!f.isFile() || !/^[a-f0-9-]{36}\.jsonl$/i.test(f.name)) continue
      let session
      try { session = await readClaude(join(directory, f.name)) }
      catch (error) { reportSkipped(basename(f.name, '.jsonl'), error); skipped++; continue }
      if (!session) { empty++; continue }
      const previous = sessions.get(session.id)
      const latest = previous && previous.updated >= session.updated ? previous : session
      if (previous) latest.cli = previous.cli && session.cli
      sessions.set(session.id, latest)
    }
  }
  if (empty) console.error('Claude files with no conversation text:', empty)
  if (skipped) console.error('Claude files skipped as unreadable:', skipped)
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
