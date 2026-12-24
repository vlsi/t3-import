import { DatabaseSync } from 'node:sqlite'
import { createReadStream, existsSync, readFileSync, statSync } from 'node:fs'
import { basename, dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'

const DEFAULT_MODEL = 'gemini-3.8-flash-high'
const TIMESTAMP_RE = /^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(Z|([+-])(\d{2}):?(\d{2}))?$/
const USER_REQUEST_RE = /^\s*<USER_REQUEST>\r?\n?([\s\S]*)\r?\n?<\/USER_REQUEST>\s*$/
// 9999-12-31T23:59:59Z, the google.protobuf.Timestamp and 4-digit ISO-8601 upper bound in seconds.
const MAX_PB_SECONDS = 253402300799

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

function parseTime(value) {
  if (typeof value !== 'string') return null
  const m = value.trim().match(TIMESTAMP_RE)
  if (!m) return null
  const [year, month, day, hour, minute, second] = m.slice(1, 7).map(Number)
  if (month < 1 || month > 12 || day < 1 || day > 31 || hour > 23 || minute > 59 || second > 59) return null
  const frac = m[7] ? Number(m[7].slice(0, 3).padEnd(3, '0')) : 0
  let offsetMs = 0
  if (m[8] && m[8] !== 'Z') {
    const offH = Number(m[10]), offM = Number(m[11])
    if (offH > 23 || offM > 59) return null
    offsetMs = (m[9] === '+' ? 1 : -1) * (offH * 60 + offM) * 60000
  }
  const utc = Date.UTC(year, month - 1, day, hour, minute, second, frac)
  const check = new Date(utc)
  if (check.getUTCFullYear() !== year || check.getUTCMonth() !== month - 1 || check.getUTCDate() !== day) return null
  const ms = utc - offsetMs
  return Number.isSafeInteger(ms) && ms >= 0 ? ms : null
}

function parsePbTimestamp(block) {
  const clean = block.replace(/#[^\n]*/g, '')
  const m = clean.match(/^\{\s*seconds\s*:\s*(\d+)(?:\s*,?\s*nanos\s*:\s*(\d+))?\s*\}$/)
    ?? clean.match(/^\{\s*nanos\s*:\s*(\d+)\s*,?\s*seconds\s*:\s*(\d+)\s*\}$/)
  if (!m) return null
  const reversed = /^\{\s*nanos/.test(clean)
  const seconds = Number(reversed ? m[2] : m[1])
  const nanos = Number(reversed ? m[1] : (m[2] ?? 0))
  if (!Number.isSafeInteger(seconds) || seconds > MAX_PB_SECONDS || nanos > 999999999) return null
  return seconds * 1000 + Math.floor(nanos / 1e6)
}

function unescapePb(raw) {
  const bytes = []
  const simple = { n: 10, r: 13, t: 9, '\\': 92, '"': 34, "'": 39 }
  const re = /\\(?:([nrt\\"'])|([0-7]{1,3})|x([0-9a-fA-F]{2})|u([0-9a-fA-F]{4})(?:\\u([0-9a-fA-F]{4}))?|U([0-9a-fA-F]{8}))/g
  let pos = 0
  for (const m of raw.matchAll(re)) {
    if (m.index > pos) bytes.push(...Buffer.from(raw.slice(pos, m.index), 'utf8'))
    if (m[1]) bytes.push(simple[m[1]])
    else if (m[2]) bytes.push(parseInt(m[2], 8) & 0xff)
    else if (m[3]) bytes.push(parseInt(m[3], 16))
    else if (m[4]) {
      const hi = parseInt(m[4], 16), lo = m[5] ? parseInt(m[5], 16) : 0
      if (hi >= 0xd800 && hi <= 0xdbff && lo >= 0xdc00 && lo <= 0xdfff) {
        bytes.push(...Buffer.from(String.fromCodePoint(0x10000 + ((hi - 0xd800) << 10) + (lo - 0xdc00)), 'utf8'))
      } else {
        bytes.push(...Buffer.from(String.fromCodePoint(hi >= 0xd800 && hi <= 0xdfff ? 0xfffd : hi), 'utf8'))
        if (m[5]) bytes.push(...Buffer.from(String.fromCodePoint(lo >= 0xd800 && lo <= 0xdfff ? 0xfffd : lo), 'utf8'))
      }
    } else {
      const cp = parseInt(m[6], 16)
      bytes.push(...Buffer.from(String.fromCodePoint(cp <= 0x10ffff && (cp < 0xd800 || cp > 0xdfff) ? cp : 0xfffd), 'utf8'))
    }
    pos = m.index + m[0].length
  }
  if (pos < raw.length) bytes.push(...Buffer.from(raw.slice(pos), 'utf8'))
  return Buffer.from(bytes).toString('utf8')
}

function readAnnotation(path) {
  if (!existsSync(path)) return { title: undefined, archived: undefined, archivedAt: null, lastView: null }
  const text = readFileSync(path, 'utf8')
  let title, archived, archivedAt = null, lastView = null
  let i = 0
  const skip = () => {
    while (i < text.length) {
      if (/\s/.test(text[i])) i++
      else if (text[i] === '#') while (i < text.length && text[i] !== '\n') i++
      else break
    }
  }
  const readQuoted = () => {
    const quote = text[i++]
    let out = ''
    while (i < text.length && text[i] !== quote) {
      if (text[i] === '\n' || text[i] === '\r') return null
      if (text[i] === '\\' && i + 1 < text.length) {
        if (text[i + 1] === '\n' || text[i + 1] === '\r') return null
        out += text[i] + text[i + 1]
        i += 2
      } else out += text[i++]
    }
    if (i >= text.length) return null
    i++
    return unescapePb(out)
  }
  const readBlock = () => {
    const start = i
    const closer = { '{': '}', '[': ']' }
    const stack = [closer[text[i++]]]
    let valid = true
    while (i < text.length && stack.length > 0) {
      const ch = text[i]
      if (ch === '"' || ch === "'") {
        const q = i
        if (readQuoted() == null) { valid = false; i = q + 1 }
      } else if (ch === '#') while (i < text.length && text[i] !== '\n') i++
      else if (ch in closer) { stack.push(closer[ch]); i++ }
      else if (ch === stack.at(-1)) { stack.pop(); i++ }
      else i++
    }
    return valid && stack.length === 0 ? text.slice(start, i) : null
  }
  while (i < text.length) {
    skip()
    if (i >= text.length) break
    const start = i
    while (i < text.length && /[A-Za-z0-9_]/.test(text[i])) i++
    if (i === start) {
      if (text[i] === '{' || text[i] === '[') readBlock()
      else if (text[i] === '"' || text[i] === "'") readQuoted()
      else i++
      continue
    }
    const key = text.slice(start, i)
    skip()
    if (text[i] === ':') { i++; skip() }
    if (text[i] === '{' || text[i] === '[') {
      const block = readBlock()
      if (block != null) {
        if (key === 'last_user_view_time') lastView = parsePbTimestamp(block)
        else if (key === 'archival_status_timestamp') archivedAt = parsePbTimestamp(block)
      }
    } else if (text[i] === '"' || text[i] === "'") {
      const val = readQuoted()
      if (val != null && key === 'title') title = val
    } else {
      const valStart = i
      while (i < text.length && !/[\s,;}#\]\[]/.test(text[i])) i++
      const val = text.slice(valStart, i)
      if (key === 'archived') {
        if (val === 'true') archived = true
        else if (val === 'false') archived = false
      }
    }
  }
  return { title, archived, archivedAt, lastView }
}

function workspaceCwd(urisJson) {
  if (!urisJson) return undefined
  try {
    const uris = JSON.parse(urisJson)
    if (!Array.isArray(uris)) return undefined
    for (const uri of uris) {
      if (typeof uri === 'string' && /^file:/i.test(uri)) {
        try { return resolve(fileURLToPath(uri.replace(/^file:\/\/\/([a-zA-Z])%3[aA]\//i, 'file:///$1:/'))) }
        catch {}
      }
    }
  } catch {}
  return undefined
}

function findMatchingOpen(text, open, close, closePos) {
  let depth = 1, pos = closePos
  while (pos > 0 && depth > 0) {
    const prevOpen = text.lastIndexOf(open, pos - 1)
    const prevClose = text.lastIndexOf(close, pos - 1)
    if (prevOpen === -1) return -1
    if (prevClose > prevOpen) { depth++; pos = prevClose }
    else { depth--; pos = prevOpen }
  }
  return depth === 0 ? pos : -1
}

function stripTrailingMetadata(raw) {
  let candidate = raw, committed = raw, stripped = false
  while (true) {
    const trimmed = candidate.trimEnd()
    const tag = trimmed.endsWith('</ADDITIONAL_METADATA>') ? 'ADDITIONAL_METADATA'
      : trimmed.endsWith('</USER_SETTINGS_CHANGE>') ? 'USER_SETTINGS_CHANGE' : null
    if (!tag) break
    const close = `</${tag}>`
    const start = findMatchingOpen(trimmed, `<${tag}>`, close, trimmed.length - close.length)
    if (start === -1) break
    const before = trimmed.slice(0, start)
    const beforeTrimmed = before.trimEnd()
    if (beforeTrimmed === '' || /(?:^|[\r\n])[ \t]*$/.test(before) || USER_REQUEST_RE.test(beforeTrimmed)) {
      committed = candidate = before
      stripped = true
    } else if (beforeTrimmed.endsWith('</ADDITIONAL_METADATA>') || beforeTrimmed.endsWith('</USER_SETTINGS_CHANGE>')) {
      candidate = before
    } else break
  }
  return stripped ? committed.trimEnd() : raw
}

function userText(row) {
  const parts = []
  if (typeof row.content === 'string') {
    const body = stripTrailingMetadata(row.content)
    const wrapped = body.match(USER_REQUEST_RE)
    const text = wrapped ? wrapped[1].replace(/\r?\n$/, '') : body
    if (text.trim()) parts.push(text)
  }
  if (Array.isArray(row.media)) {
    for (const item of row.media) {
      const mime = item && typeof item === 'object' && typeof item.mime_type === 'string' ? item.mime_type : ''
      parts.push(mime.startsWith('image/') ? '[image]' : '[media]')
    }
  }
  return parts.join('\n')
}

export async function readAntigravityTranscript(path) {
  const messages = []
  let model, firstTime, lastTime
  let lastStepDated = false, prevType = null, number = 0
  for await (const line of jsonLines(path)) {
    number++
    if (!line.trim()) continue
    let row
    try { row = JSON.parse(line) }
    catch {
      console.error('Skipping malformed Antigravity session:', path + ':' + number)
      return null
    }
    if (!row || typeof row !== 'object' || Array.isArray(row)) {
      console.error('Skipping malformed Antigravity session:', path + ':' + number)
      return null
    }
    const time = parseTime(row.created_at)
    lastStepDated = time != null
    if (time != null) {
      if (firstTime == null || time < firstTime) firstTime = time
      if (lastTime == null || time > lastTime) lastTime = time
    }
    if ((row.type === 'USER_INPUT' || row.type === 'PLANNER_RESPONSE') && Array.isArray(row.truncated_fields)
      && row.truncated_fields.some(f => f === 'content' || (row.type === 'USER_INPUT' && f === 'media'))) {
      console.error('Skipping truncated Antigravity session:', path + ':' + number)
      return null
    }
    let emittedPlanner = false
    if (row.type === 'USER_INPUT') {
      const text = userText(row)
      if (text.trim()) messages.push({ role: 'user', text, time: time ?? undefined })
    } else if (row.type === 'PLANNER_RESPONSE') {
      if (typeof row.model === 'string' && row.model.trim()) model = row.model
      const text = typeof row.content === 'string' ? row.content : ''
      if (text.trim()) {
        emittedPlanner = true
        const last = messages.at(-1)
        if (prevType === 'PLANNER_TEXT' && last?.role === 'assistant' && last.text === text) {
          if (time != null) {
            last.time = Number.isFinite(last.time) ? Math.max(last.time, time) : time
            last.undated = false
          } else last.undated = true
        } else messages.push({ role: 'assistant', text, time: time ?? undefined })
      }
    }
    prevType = emittedPlanner ? 'PLANNER_TEXT' : row.type
  }
  return messages.length ? { messages, model, firstTime, lastTime, lastStepDated } : null
}

function profileDirs(home, appDataDir, ownAppDirs) {
  const dirs = [home]
  if (typeof appDataDir === 'string' && !ownAppDirs.has(appDataDir)
    && /^[\w.-]+$/.test(appDataDir) && appDataDir !== '.' && appDataDir !== '..') {
    const sibling = join(dirname(resolve(home)), appDataDir)
    if (existsSync(sibling)) dirs.push(sibling)
  }
  return dirs
}

function findAnnotation(dirs, id) {
  for (const dir of dirs) {
    const path = join(dir, 'annotations', id + '.pbtxt')
    if (existsSync(path)) return readAnnotation(path)
  }
  return { title: undefined, archived: undefined, archivedAt: null, lastView: null }
}

function transcriptPath(dirs, id) {
  for (const name of ['transcript_full.jsonl', 'transcript.jsonl']) {
    for (const dir of dirs) {
      const path = join(dir, 'brain', id, '.system_generated', 'logs', name)
      if (existsSync(path)) return path
    }
  }
  return null
}

export async function antigravity(home, run) {
  const db = new DatabaseSync(join(home, 'conversation_summaries.db'), { readOnly: true })
  try {
    const archivedIds = new Set()
    if (db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'conversations_fts'").get()) {
      try {
        for (const row of db.prepare(
          "SELECT DISTINCT conversation_id FROM conversations_fts WHERE archived IN (1, '1', 'true')"
        ).iterate()) archivedIds.add(row.conversation_id)
      } catch (error) {
        console.error('Skipping Antigravity FTS archive index:', error.message)
      }
    }
    const cols = new Set(db.prepare('PRAGMA table_info(conversation_summaries)').all().map(c => c.name))
    const appDataCol = cols.has('app_data_dir') ? 'app_data_dir' : "'' AS app_data_dir"
    const nonEmpty = value => typeof value === 'string' && value.trim() ? value : undefined
    const rows = db.prepare(`
      SELECT conversation_id, title, last_modified_time, workspace_uris, source, project_id, last_user_input_time, ${appDataCol}
      FROM conversation_summaries
      WHERE coalesce(parent_conversation_id, '') = '' AND coalesce(nesting_depth, 0) = 0
      ORDER BY last_modified_time, conversation_id`).all()
    // Treat app_data_dir values owned by this home (including non-CLI "antigravity" rows in a backup copy)
    // as local so a copied profile never falls through to a live sibling directory.
    const ownAppDirs = new Set([basename(resolve(home))])
    for (const row of rows) {
      if (!row.app_data_dir) continue
      if (existsSync(join(home, 'brain', row.conversation_id))
        || existsSync(join(home, 'annotations', row.conversation_id + '.pbtxt'))
        || (row.app_data_dir === 'antigravity' && row.source !== 'CORTEX_TRAJECTORY_SOURCE_CLI')) {
        ownAppDirs.add(row.app_data_dir)
      }
    }
    const sessions = []
    for (const row of rows) {
      const id = row.conversation_id
      const dirs = profileDirs(home, row.app_data_dir, ownAppDirs)
      const ann = findAnnotation(dirs, id)
      const updated = parseTime(row.last_modified_time) ?? parseTime(row.last_user_input_time) ?? ann.lastView
      const isArchived = ann.archived ?? archivedIds.has(id)
      const cwd = workspaceCwd(row.workspace_uris)
      sessions.push({
        id,
        provider: 'antigravity',
        cwd,
        mapKey: cwd ? undefined : (row.project_id || undefined),
        cli: row.source === 'CORTEX_TRAJECTORY_SOURCE_CLI',
        model: DEFAULT_MODEL,
        title: nonEmpty(ann.title) || nonEmpty(row.title),
        created: updated,
        updated,
        archived: isArchived ? ann.archivedAt : null,
        lastActivity: isArchived ? updated : null,
        async messages() {
          const path = transcriptPath(dirs, id)
          if (!path) return []
          const parsed = await readAntigravityTranscript(path)
          if (!parsed) return []
          this.model = parsed.model || DEFAULT_MODEL
          if (parsed.lastTime != null) this.updated = Math.max(this.updated ?? 0, parsed.lastTime)
          else if (this.updated == null) this.updated = Math.floor(statSync(path).mtimeMs)
          this.created = parsed.firstTime ?? this.updated
          if (isArchived) {
            this.archived = ann.archivedAt ?? this.updated
            this.lastActivity = parsed.lastStepDated && parsed.lastTime != null ? parsed.lastTime : this.updated
          }
          return parsed.messages
        }
      })
    }
    return await run(sessions)
  } finally { db.close() }
}
