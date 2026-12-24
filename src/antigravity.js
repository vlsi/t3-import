import { DatabaseSync } from 'node:sqlite'
import { existsSync, readFileSync, statSync } from 'node:fs'
import { basename, dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { jsonRows, requireSource, UnreadableSession } from './source.js'

const DEFAULT_MODEL = 'gemini-3.8-flash-high'
const USER_REQUEST = /^\s*<USER_REQUEST>\r?\n?([\s\S]*)<\/USER_REQUEST>/
const TRAILING_METADATA = /(?:(?:^|\n)[ \t]*<(ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>[\s\S]*?<\/\1>\s*)+$/
// The tokens of protobuf text format: a field name, a string, a brace, or a scalar.
const PB_TOKEN = /(\w+)\s*:|"((?:\\.|[^"\\])*)"|([{}])|([^\s{}":]+)/g
const PB_ESCAPE = /((?:\\[0-7]{3})+)|\\u([0-9a-fA-F]{4})|\\U([0-9a-fA-F]{8})|\\(.)/g

function parseTime(value) {
  // SQLite dates without an offset are in UTC, while Date.parse reads them as local time.
  const time = Date.parse(/(?:Z|[+-]\d\d:?\d\d)$/.test(value) ? value : value + 'Z')
  return Number.isFinite(time) ? time : undefined
}

function unescapePb(raw) {
  return raw.replace(PB_ESCAPE, (_, octal, u4, u8, char) => {
    // Octal escapes are UTF-8 bytes, so a run of them is decoded together.
    if (octal) return Buffer.from(octal.slice(1).split('\\').map(byte => parseInt(byte, 8))).toString()
    if (u4 || u8) return String.fromCodePoint(parseInt(u4 ?? u8, 16))
    return { n: '\n', r: '\r', t: '\t' }[char] ?? char
  })
}

function readAnnotation(path) {
  const fields = new Map()
  const parents = []
  let name
  for (const [, field, string, brace, scalar] of readFileSync(path, 'utf8').matchAll(PB_TOKEN)) {
    if (field) name = field
    else if (brace === '{') parents.push(name)
    else if (brace) parents.pop()
    else fields.set([...parents, name].join('.'), string === undefined ? scalar : unescapePb(string))
  }
  const seconds = fields.get('archival_status_timestamp.seconds')
  const nanos = fields.get('archival_status_timestamp.nanos') ?? 0
  return {
    title: fields.get('title'),
    archived: fields.has('archived') ? fields.get('archived') === 'true' : undefined,
    archivedAt: seconds ? seconds * 1000 + Math.floor(nanos / 1e6) : null
  }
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

function userText(row) {
  const parts = []
  if (typeof row.content === 'string') {
    const wrapped = row.content.match(USER_REQUEST)
    const text = wrapped ? wrapped[1].replace(/\r?\n$/, '') : row.content.replace(TRAILING_METADATA, '')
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

/** @throws {UnreadableSession} when the log is malformed or lacks part of the imported text */
export async function readAntigravityTranscript(path) {
  const messages = []
  let model, firstTime, lastTime, prevType
  for await (const { row, at } of jsonRows(path)) {
    const time = parseTime(row.created_at)
    if (time !== undefined) {
      firstTime = Math.min(firstTime ?? time, time)
      lastTime = Math.max(lastTime ?? time, time)
    }
    if ((row.type === 'USER_INPUT' || row.type === 'PLANNER_RESPONSE') && Array.isArray(row.truncated_fields)
      && row.truncated_fields.some(f => f === 'content' || (row.type === 'USER_INPUT' && f === 'media'))) {
      throw new UnreadableSession(at + ' has truncated message text, and there is no transcript_full.jsonl')
    }
    let emittedPlanner = false
    if (row.type === 'USER_INPUT') {
      const text = userText(row)
      if (text.trim()) messages.push({ role: 'user', text, time })
    } else if (row.type === 'PLANNER_RESPONSE') {
      if (typeof row.model === 'string' && row.model.trim()) model = row.model
      const text = typeof row.content === 'string' ? row.content : ''
      if (text.trim()) {
        emittedPlanner = true
        const last = messages.at(-1)
        if (prevType === 'PLANNER_TEXT' && last.text === text) last.time = Math.max(last.time, time)
        else messages.push({ role: 'assistant', text, time })
      }
    }
    prevType = emittedPlanner ? 'PLANNER_TEXT' : row.type
  }
  return { messages, model, firstTime, lastTime }
}

function transcriptPath(dirs, id) {
  return ['transcript_full.jsonl', 'transcript.jsonl']
    .flatMap(name => dirs.map(dir => join(dir, 'brain', id, '.system_generated', 'logs', name)))
    .find(existsSync)
}

function profileDirs(home, appDataDir, ownAppDirs) {
  // The name check keeps the lookup beside the source profile.
  if (ownAppDirs.has(appDataDir) || !/^\w[\w.-]*$/.test(appDataDir)) return [home]
  return [home, join(dirname(resolve(home)), appDataDir)]
}

function findAnnotation(dirs, id) {
  const path = dirs.map(dir => join(dir, 'annotations', id + '.pbtxt')).find(existsSync)
  return path ? readAnnotation(path) : { archivedAt: null }
}

export async function antigravity(home, run) {
  const db = new DatabaseSync(requireSource(join(home, 'conversation_summaries.db'),
    ', for example --source-home ~/.gemini/antigravity-cli for the CLI'), { readOnly: true })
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
    // Antigravity's own list hides these rows, such as side questions, even when they have no parent.
    const topLevel = cols.has('non_top_level') ? 'AND non_top_level = 0' : ''
    const nonEmpty = value => typeof value === 'string' && value.trim() ? value : undefined
    const rows = db.prepare(`
      SELECT conversation_id, title, last_modified_time, workspace_uris, source, project_id, ${appDataCol}
      FROM conversation_summaries
      WHERE coalesce(parent_conversation_id, '') = '' AND coalesce(nesting_depth, 0) = 0 ${topLevel}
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
      const updated = parseTime(row.last_modified_time)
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
          if (!path) throw new UnreadableSession('no transcript file')
          const parsed = await readAntigravityTranscript(path)
          this.model = parsed.model || DEFAULT_MODEL
          if (parsed.lastTime != null) this.updated = Math.max(this.updated ?? 0, parsed.lastTime)
          else if (this.updated == null) this.updated = Math.floor(statSync(path).mtimeMs)
          this.created = parsed.firstTime ?? this.updated
          if (isArchived) {
            this.archived = ann.archivedAt ?? this.updated
            this.lastActivity = parsed.lastTime ?? this.updated
          }
          return parsed.messages
        }
      })
    }
    return await run(sessions)
  } finally { db.close() }
}
