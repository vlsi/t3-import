import { DatabaseSync } from 'node:sqlite'
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs'
import { basename, dirname, join, resolve } from 'node:path'
import { fileURLToPath } from 'node:url'
import { isDirectory } from './projects.js'
import { jsonRows, requireSource, UnreadableSession } from './source.js'

const USER_REQUEST = /^\s*<USER_REQUEST>\r?\n?([\s\S]*)<\/USER_REQUEST>/
const TRAILING_METADATA = /(?:(?:^|\n)[ \t]*<(ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>(?:(?!<\/\1>)[\s\S])*<\/\1>\s*)+$/
// The tokens of protobuf text format: a field name, a string, a brace, or a scalar.
const PB_TOKEN = /(\w+)\s*:|"((?:\\.|[^"\\])*)"|([{}])|([^\s{}":]+)/g
const PB_ESCAPE = /((?:\\[0-7]{3})+)|\\u([0-9a-fA-F]{4})|\\U([0-9a-fA-F]{8})|\\(.)/g
const TASK_MODEL_ALIASES = new Set(['flash', 'flash_lite', 'pro', 'inherit'])
// T3 Code stores the next run as a date with a four-digit year.
const MAX_RUN_TIME = Date.UTC(9999, 11, 31)
const DAY_MS = 86400000
// The directory names of live profiles. They share the sibling config directory.
const PROFILE_NAMES = ['antigravity', 'antigravity-cli', 'antigravity-ide']
const DOW_NAMES = { sun: 0, mon: 1, tue: 2, wed: 3, thu: 4, fri: 5, sat: 6 }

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

function fileUriPath(uri) {
  if (typeof uri !== 'string' || !/^file:/i.test(uri)) return undefined
  try { return resolve(fileURLToPath(uri.replace(/^file:\/\/\/([a-zA-Z])%3[aA]\//i, 'file:///$1:/'))) }
  catch { return undefined }
}

function firstFileUriPath(uris) {
  if (!Array.isArray(uris)) return undefined
  for (const uri of uris) {
    const path = fileUriPath(uri)
    if (path) return path
  }
  return undefined
}

/** Returns the distinct folders of a URI list. A URI that names no local folder stands for itself. */
function distinctFolders(uris) {
  if (!Array.isArray(uris)) return []
  return [...new Set(uris.filter(nonEmpty).map(uri => fileUriPath(uri) ?? uri))]
}

function workspaceCwd(urisJson) {
  if (!urisJson) return undefined
  try { return firstFileUriPath(JSON.parse(urisJson)) }
  catch { return undefined }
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

/** Returns the directories to search for a conversation: the source profile, then the sibling that owns it. */
function profileDirs(home, appDataDir, id) {
  // The name check keeps the lookup beside the source profile.
  if (transcriptPath([home], id) || !/^\w[\w.-]*$/.test(appDataDir)) return [home]
  return [home, join(dirname(resolve(home)), appDataDir)]
}

function findAnnotation(dirs, id) {
  const path = dirs.map(dir => join(dir, 'annotations', id + '.pbtxt')).find(existsSync)
  return path ? readAnnotation(path) : { archivedAt: null }
}

const nonEmpty = value => typeof value === 'string' && value.trim() ? value : undefined
const pad2 = n => String(n).padStart(2, '0')

function tzParts(timeZone, ms) {
  const fmt = new Intl.DateTimeFormat('en-US', {
    timeZone, hourCycle: 'h23',
    year: 'numeric', month: '2-digit', day: '2-digit',
    hour: '2-digit', minute: '2-digit', second: '2-digit'
  })
  const parts = Object.fromEntries(fmt.formatToParts(new Date(ms)).map(p => [p.type, p.value]))
  return {
    year: Number(parts.year), month: Number(parts.month), day: Number(parts.day),
    hour: Number(parts.hour) % 24, minute: Number(parts.minute), second: Number(parts.second)
  }
}

function tzOffsetMinutes(timeZone, ms) {
  const p = tzParts(timeZone, ms)
  const asUtc = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second)
  return Math.round((asUtc - Math.floor(ms / 1000) * 1000) / 60000)
}

/** Returns how many minutes the clocks of `to` are ahead of those of `from`, for each day of the year after `now`. */
function yearOfOffsets(from, to, now) {
  return Array.from({ length: 366 }, (_, day) => {
    const time = now + day * DAY_MS
    return tzOffsetMinutes(to, time) - tzOffsetMinutes(from, time)
  })
}

function convertFixedTime(hour, minute, weekdays, cronTz, targetTz, now) {
  const time = `${pad2(hour)}:${pad2(minute)}`
  if (!cronTz || cronTz === targetTz) {
    return { schedule: { type: 'fixed_time', timeOfDay: time, ...(weekdays ? { weekdays } : {}) } }
  }
  const offsets = yearOfOffsets(cronTz, targetTz, now)
  const total = hour * 60 + minute + offsets[0]
  const dayShift = Math.floor(total / 1440)
  const wrapped = ((total % 1440) + 1440) % 1440
  const timeOfDay = `${pad2(Math.floor(wrapped / 60))}:${pad2(wrapped % 60)}`
  const shifted = weekdays
    ? [...new Set(weekdays.map(d => ((d + dayShift) % 7 + 7) % 7))].sort((a, b) => a - b)
    : undefined
  const schedule = { type: 'fixed_time', timeOfDay, ...(shifted ? { weekdays: shifted } : {}) }
  const shift = Math.max(...offsets.map(offset => Math.abs(offset - offsets[0])))
  if (!shift) return { schedule }
  return {
    schedule,
    note: `${time} ${cronTz} is stored as ${timeOfDay} local time (${targetTz}). The difference between the two time `
      + `zones changes during the year, so the task runs up to ${shift} minutes off for part of it`
  }
}

function clockInterval(everyMs, expr) {
  const schedule = { type: 'interval', everyMs }
  if (everyMs === 60000) return { schedule }
  const period = everyMs % 3600000 ? `${everyMs / 60000}-minute` : `${everyMs / 3600000}-hour`
  return {
    schedule,
    note: `T3 Code keeps only the ${period} period of "${expr}" and counts it from the import or from the moment `
      + 'you enable the task, not from the clock'
  }
}

function parseEveryDuration(raw) {
  const m = raw.trim().match(/^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?$/)
  if (!m || (!m[1] && !m[2] && !m[3])) return null
  const ms = (Number(m[1] || 0) * 3600 + Number(m[2] || 0) * 60 + Number(m[3] || 0)) * 1000
  return Number.isSafeInteger(ms) && ms >= 60000 ? ms : null
}

function parseDowToken(raw) {
  const key = raw.toLowerCase()
  if (Object.hasOwn(DOW_NAMES, key)) return DOW_NAMES[key]
  if (/^[0-7]$/.test(key)) return Number(key)
  return null
}

/** Returns the weekdays (0 is Sunday), undefined when the field matches every day, or null when it is unsupported. */
function parseDowField(field) {
  if (field === '*') return undefined
  const days = new Set()
  for (const part of field.split(',')) {
    if (!part) return null
    const pieces = part.split('/')
    if (pieces.length > 2) return null
    const step = pieces.length === 2 ? (/^\d+$/.test(pieces[1]) ? Number(pieces[1]) : 0) : 1
    if (!Number.isSafeInteger(step) || step < 1 || step > 7) return null
    const base = pieces[0]
    if (base === '*') {
      for (let d = 0; d <= 6; d += step) days.add(d)
      continue
    }
    const range = base.split('-')
    if (range.length > 2) return null
    const startRaw = parseDowToken(range[0])
    if (startRaw == null) return null
    if (range.length === 1) {
      if (pieces.length === 2) {
        for (let d = startRaw % 7; d <= 6; d += step) days.add(d)
      } else days.add(startRaw % 7)
      continue
    }
    const endRaw = parseDowToken(range[1])
    if (endRaw == null) return null
    const start = startRaw === 7 ? 0 : startRaw
    const end = endRaw === 7 && startRaw !== 7 && start <= 6 ? 7 : endRaw % 7
    const limit = end < start ? end + 7 : end
    for (let d = start; d <= limit; d += step) days.add(d % 7)
  }
  if (!days.size) return null
  const sorted = [...days].sort((a, b) => a - b)
  return sorted.length === 7 ? undefined : sorted
}

/**
 * Converts a cron expression to a T3 Code schedule, or returns null when it is outside the supported subset.
 *
 * `note` is present when the schedule does not keep the run times of the expression, and says what is lost.
 */
export function parseAntigravitySchedule(spec, { now = Date.now(), timeZone = Intl.DateTimeFormat().resolvedOptions().timeZone } = {}) {
  if (typeof spec !== 'string') return null
  let expr = spec.trim()
  if (!expr) return null
  let cronTz
  const tzMatch = expr.match(/^(?:CRON_)?TZ=(\S+)\s+([\s\S]+)$/)
  if (tzMatch) {
    cronTz = tzMatch[1]
    expr = tzMatch[2].trim()
    try { new Intl.DateTimeFormat('en-US', { timeZone: cronTz }) }
    catch { return null }
  }
  if (expr.startsWith('@')) {
    const lower = expr.toLowerCase()
    if (lower === '@hourly') return clockInterval(3600000, expr)
    if (lower === '@daily' || lower === '@midnight') return convertFixedTime(0, 0, undefined, cronTz, timeZone, now)
    if (lower === '@weekly') return convertFixedTime(0, 0, [0], cronTz, timeZone, now)
    const everyMatch = expr.match(/^@every\s+(.+)$/i)
    if (everyMatch) {
      const everyMs = parseEveryDuration(everyMatch[1])
      return everyMs != null && now + everyMs < MAX_RUN_TIME ? { schedule: { type: 'interval', everyMs } } : null
    }
    return null
  }
  const fields = expr.split(/\s+/)
  if (fields.length !== 5) return null
  const [minField, hourField, domField, monField, dowField] = fields
  if (domField !== '*' || monField !== '*') return null
  const singleMin = /^\d+$/.test(minField) ? Number(minField) : null
  const singleHour = /^\d+$/.test(hourField) ? Number(hourField) : null
  if (dowField === '*') {
    if (minField === '*' && hourField === '*') return clockInterval(60000, expr)
    const minStep = minField.match(/^\*\/(\d+)$/)
    if (minStep && hourField === '*') {
      const n = Number(minStep[1])
      return n >= 1 && n <= 59 && 60 % n === 0 ? clockInterval(n * 60000, expr) : null
    }
    if (singleMin != null && singleMin <= 59) {
      if (hourField === '*') return clockInterval(3600000, expr)
      const hourStep = hourField.match(/^\*\/(\d+)$/)
      if (hourStep) {
        const n = Number(hourStep[1])
        return n >= 1 && n <= 23 && 24 % n === 0 ? clockInterval(n * 3600000, expr) : null
      }
    }
  }
  if (singleMin == null || singleMin > 59 || singleHour == null || singleHour > 23) return null
  const weekdays = parseDowField(dowField)
  if (weekdays === null) return null
  return convertFixedTime(singleHour, singleMin, weekdays, cronTz, timeZone, now)
}

function parseScheduleArgs(args) {
  if (!Array.isArray(args) || args.length < 2 || !args.every(a => typeof a === 'string')) return { error: 'invalid args' }
  let i = 1
  let threadMode = 'new_thread'
  if (args[i] === '--reuse-conversation') {
    threadMode = 'continue'
    i++
  }
  if (args[i] !== 'agentapi' || args[i + 1] !== 'new-conversation') return { error: 'unsupported command' }
  i += 2
  let model
  let prompt
  const dashDash = args.indexOf('--', i)
  const flagEnd = dashDash === -1 ? args.length : dashDash
  for (let j = i; j < flagEnd; j++) {
    const token = args[j]
    if (token === '--model' || token.startsWith('--model=')) {
      const raw = token === '--model' ? args[++j] : token.slice('--model='.length)
      const value = raw?.trim()
      if (!value || value.startsWith('-')) return { error: '--model has no model name' }
      // T3 Code has no tiers, so an alias leaves the choice to its default model.
      model = TASK_MODEL_ALIASES.has(value.toLowerCase()) ? undefined : value
    } else if (dashDash === -1 && !token.startsWith('-') && prompt === undefined) {
      prompt = token
    } else {
      // Only a flag is named: any other argument can be a part of the prompt.
      const flag = token.match(/^(--?[\w-]+)(?:=[\s\S]*)?$/)?.[1]
      return { error: flag ? `unsupported flag ${flag}` : 'unexpected argument besides the prompt' }
    }
  }
  if (dashDash !== -1) {
    const rest = args.slice(dashDash + 1)
    if (rest.length > 0) prompt = rest.join(' ')
  }
  if (!nonEmpty(prompt)) return { error: 'missing prompt' }
  return { scheduleSpec: args[0], threadMode, model, prompt: prompt.trim() }
}

function readJsonFile(path, label) {
  try { return JSON.parse(readFileSync(path, 'utf8')) }
  catch (error) {
    console.error(`Skipping malformed ${label}:`, path, error.message)
    return null
  }
}

function isFile(path) {
  try { return statSync(path, { throwIfNoEntry: false })?.isFile() === true }
  catch (error) {
    console.error('Skipping unreadable Antigravity config file:', path, error.message)
    return false
  }
}

function readConfigDir(path) {
  try { return readdirSync(path, { withFileTypes: true }) }
  catch (error) {
    console.error('Skipping unreadable Antigravity config directory:', path, error.message)
    return []
  }
}

function readAntigravityConfig(home) {
  const resolvedHome = resolve(home)
  const parentDir = dirname(resolvedHome)
  const configDir = join(parentDir, 'config')
  const projects = new Map()
  const projectSidecars = new Map()
  const sidecarProjects = new Map()
  const sidecarConfig = new Map()
  const scheduledSidecarIds = new Set()
  const tasks = []
  const conversationWorkspace = projectId => {
    const cwd = projects.get(projectId)?.cwd
    const sidecars = [...projectSidecars.get(projectId) ?? []]
    const scheduled = sidecars.filter(id => scheduledSidecarIds.has(id))
    // A conversation records only its project, so the ID of a sidecar stands for it only when no other one competes.
    const candidates = scheduled.length ? scheduled : sidecars
    const mapKeys = [candidates.length === 1 && candidates[0], projectId, !cwd && scheduled.length && 'automations']
    return { cwd, mapKeys: mapKeys.filter(Boolean) }
  }
  const config = { conversationWorkspace, tasks }
  if (!isDirectory(configDir)) return config
  // The config belongs to the live profile, not to a renamed copy beside it.
  if (!PROFILE_NAMES.includes(basename(resolvedHome))) {
    console.error(`Skipping scheduled automations and project folders in ${configDir}: ${basename(resolvedHome)} is not `
      + `the directory name of a live Antigravity profile (${PROFILE_NAMES.join(', ')}). `
      + 'To import them, pass --source-home with a profile of that name.')
    return config
  }
  const linkSidecar = (projectId, sidecarId) => {
    if (!projectSidecars.has(projectId)) projectSidecars.set(projectId, new Set())
    projectSidecars.get(projectId).add(sidecarId)
  }

  const configPath = join(configDir, 'config.json')
  if (isFile(configPath)) {
    const cfg = readJsonFile(configPath, 'Antigravity config.json')
    if (cfg && typeof cfg.sidecars === 'object' && cfg.sidecars) {
      for (const [id, entry] of Object.entries(cfg.sidecars)) {
        if (entry && typeof entry === 'object') {
          sidecarConfig.set(id, {
            enabled: entry.enabled === true,
            projectId: nonEmpty(entry.projectId)
          })
        }
      }
    }
  }

  const projectsDir = join(configDir, 'projects')
  if (isDirectory(projectsDir)) {
    const projectEntries = readConfigDir(projectsDir)
      .filter(e => e.isFile() && e.name.endsWith('.json'))
      .sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of projectEntries) {
      const data = readJsonFile(join(projectsDir, entry.name), 'Antigravity project config')
      const id = nonEmpty(data?.id)
      if (!id) continue
      const resources = Array.isArray(data.projectResources?.resources) ? data.projectResources.resources : []
      const cwd = firstFileUriPath(resources.flatMap(r => [r?.folderUri, r?.gitFolder?.folderUri]))
      const sidecarId = nonEmpty(data.sidecar?.sidecarId)
      projects.set(id, { cwd })
      if (!sidecarId) continue
      linkSidecar(id, sidecarId)
      if (!sidecarProjects.has(sidecarId)) sidecarProjects.set(sidecarId, id)
    }
  }
  for (const [sidecarId, entry] of sidecarConfig) {
    if (entry.projectId) linkSidecar(entry.projectId, sidecarId)
  }

  const sidecarsDir = join(configDir, 'sidecars')
  if (isDirectory(sidecarsDir)) {
    const entries = readConfigDir(sidecarsDir)
      .filter(e => e.isDirectory())
      .sort((a, b) => a.name.localeCompare(b.name))
    for (const entry of entries) {
      const sidecarId = entry.name
      const specPath = join(sidecarsDir, sidecarId, 'sidecar.json')
      if (!isFile(specPath)) continue
      const spec = readJsonFile(specPath, 'Antigravity sidecar.json')
      if (!spec || spec.builtin !== 'schedule') continue
      scheduledSidecarIds.add(sidecarId)
      const parsedArgs = parseScheduleArgs(spec.args)
      if (parsedArgs.error) {
        console.error(`Skipping Antigravity scheduled task (${parsedArgs.error}):`, sidecarId)
        continue
      }
      const converted = parseAntigravitySchedule(parsedArgs.scheduleSpec)
      if (!converted) {
        console.error('Skipping Antigravity scheduled task (unsupported schedule):', sidecarId, parsedArgs.scheduleSpec)
        continue
      }
      const cfg = sidecarConfig.get(sidecarId)
      const projectId = cfg?.projectId ?? sidecarProjects.get(sidecarId)
      // Workspaces of the automation itself are never replaced by the folder of its project, even when none is local.
      const uris = spec.agent_permissions?.workspace_uris
      const folders = distinctFolders(uris)
      const local = folders.length ? [...new Set(uris.map(fileUriPath).filter(Boolean))] : []
      const firstExisting = local.findIndex(isDirectory)
      const cwd = folders.length ? local[Math.max(firstExisting, 0)] : projects.get(projectId)?.cwd
      const missing = firstExisting < 0 ? local : local.slice(0, firstExisting)
      const grants = spec.agent_permissions?.access_grants
      const stat = statSync(specPath)
      const updated = Math.floor(stat.mtimeMs)
      const created = Math.min(updated, Math.floor(stat.birthtimeMs > 0 ? stat.birthtimeMs : stat.mtimeMs))
      tasks.push({
        id: 'antigravity-schedule:' + sidecarId,
        sidecarId,
        provider: 'antigravity',
        title: nonEmpty(spec.display_name) || sidecarId,
        prompt: parsedArgs.prompt,
        enabled: cfg?.enabled === true,
        hasAccessGrants: grants != null && !(Array.isArray(grants) && !grants.length),
        schedule: converted.schedule,
        scheduleNote: converted.note,
        threadMode: parsedArgs.threadMode,
        model: parsedArgs.model,
        cwd,
        folders,
        mapKeys: [...missing, sidecarId, projectId, !cwd && 'automations'].filter(Boolean),
        created,
        updated
      })
    }
  }
  return config
}

export async function antigravity(home, run) {
  const db = new DatabaseSync(requireSource(join(home, 'conversation_summaries.db'),
    ', for example --source-home ~/.gemini/antigravity-cli for the CLI'), { readOnly: true })
  try {
    const { conversationWorkspace, tasks } = readAntigravityConfig(home)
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
    const rows = db.prepare(`
      SELECT conversation_id, title, last_modified_time, workspace_uris, source, project_id, ${appDataCol}
      FROM conversation_summaries
      WHERE coalesce(parent_conversation_id, '') = '' AND coalesce(nesting_depth, 0) = 0 ${topLevel}
      ORDER BY last_modified_time, conversation_id`).all()
    const sessions = []
    for (const row of rows) {
      const id = row.conversation_id
      const dirs = profileDirs(home, row.app_data_dir, id)
      const ann = findAnnotation(dirs, id)
      const updated = parseTime(row.last_modified_time)
      const isArchived = ann.archived ?? archivedIds.has(id)
      const ownCwd = workspaceCwd(row.workspace_uris)
      sessions.push({
        id,
        provider: 'antigravity',
        ...(ownCwd ? { cwd: ownCwd } : conversationWorkspace(row.project_id)),
        cli: row.source === 'CORTEX_TRAJECTORY_SOURCE_CLI',
        title: nonEmpty(ann.title) || nonEmpty(row.title),
        created: updated,
        updated,
        archived: isArchived ? ann.archivedAt : null,
        lastActivity: isArchived ? updated : null,
        async messages() {
          const path = transcriptPath(dirs, id)
          if (!path) throw new UnreadableSession('no transcript file')
          const parsed = await readAntigravityTranscript(path)
          this.model = parsed.model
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
    return await run(sessions, tasks)
  } finally { db.close() }
}
