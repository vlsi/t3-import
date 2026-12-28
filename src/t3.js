import { DatabaseSync, backup } from 'node:sqlite'
import { existsSync, mkdtempSync } from 'node:fs'
import { basename, join, sep } from 'node:path'
import { randomUUID } from 'node:crypto'
import { targetStatus } from './activity.js'
import { canonical, isDirectory, locateProjects } from './projects.js'
import { reportSkipped } from './source.js'

const MIN_SCHEMA = 133 // T3 Code 0.1.15
const MAX_SCHEMA = 190 // the highest migration tested; T3 Code 0.1.17 is at 164
// The defaults of the T3 Code 0.1.15 to 0.1.17 releases, for sessions whose source names no
// model. T3 Code resolves antigravity-default to Antigravity's active default model, and gives a
// thread without a selection its Codex default, so Codex needs no entry.
const DEFAULT_MODELS = { antigravity: 'antigravity-default', claudeAgent: 'claude-opus-5-5' }
const isInside = (path, dir) => path === dir || path.startsWith(dir + sep)
const iso = time => new Date(time).toISOString()

/**
 * Returns the first run of a schedule after `nowMs` as an ISO string, or null when the time of day or the
 * interval is malformed.
 *
 * T3 Code computes the later runs with `nextScheduledRunAt`, which also reads a time of day in the zone of its host.
 */
export function computeNextRunAt(schedule, nowMs) {
  if (schedule.type === 'interval') {
    return Number.isSafeInteger(schedule.everyMs) && schedule.everyMs >= 60000
      ? iso(nowMs + schedule.everyMs)
      : null
  }
  const m = schedule.timeOfDay.match(/^([01]?\d|2[0-3]):([0-5]\d)$/)
  if (!m) return null
  const days = schedule.weekdays?.length ? new Set(schedule.weekdays) : null
  const base = new Date(nowMs)
  for (let offset = -1; offset <= 8; offset++) {
    const run = new Date(base.getFullYear(), base.getMonth(), base.getDate() + offset, Number(m[1]), Number(m[2]))
    if (run.getTime() > nowMs && (!days || days.has(run.getDay()))) return iso(run)
  }
  return null
}

function createProject(db, root, now) {
  const projectId = randomUUID()
  const title = basename(root) || root
  const payload = {
    projectId, title, workspaceRoot: root, defaultModelSelection: null, faviconPath: null,
    projectIcon: null, scripts: [], trackedFolders: [], createdAt: now, updatedAt: now
  }
  db.prepare(`INSERT INTO orchestration_events
    (event_id, aggregate_kind, stream_id, stream_version, event_type, occurred_at,
     actor_kind, payload_json, metadata_json, application_event_version)
    VALUES (?, 'project', ?, 0, 'project.created', ?, 'client', ?, '{}', 2)`)
    .run(randomUUID(), projectId, now, JSON.stringify(payload))
  db.prepare(`INSERT INTO projection_projects
    (project_id, title, workspace_root, scripts_json, created_at, updated_at)
    VALUES (?, ?, ?, '[]', ?, ?)`).run(projectId, title, root, now, now)
  return projectId
}

function writeThread(db, project, s, messages) {
  const title = (s.title || messages[0].text).trim().replace(/\s+/g, ' ').slice(0, 150)
  const model = s.model || DEFAULT_MODELS[s.provider]
  const selection = model ? JSON.stringify({ instanceId: s.provider, model }) : null
  let previous = 0
  let lastUserTime = null
  const rows = messages.map((m, i) => {
    previous = Math.max(previous, Number.isFinite(m.time) && m.time ? m.time : s.created)
    if (m.role === 'user') lastUserTime = previous
    return { id: s.id + ':' + String(i).padStart(9, '0'), role: m.role, text: m.text, time: iso(previous) }
  })
  db.prepare(`INSERT INTO projection_threads
    (thread_id, project_id, title, branch, worktree_path, created_at, updated_at, archived_at,
     settled_override, settled_at, runtime_mode, model_selection_json, latest_user_message_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'approval-required', ?, ?)`)
    .run(s.id, project, title, s.branch || null, s.worktree || null,
      iso(s.created), iso(s.updated), s.archived == null ? null : iso(s.archived),
      s.settled == null ? null : 'settled', s.settled == null ? null : iso(s.settled),
      selection, lastUserTime == null ? null : iso(lastUserTime))
  const insert = db.prepare(`INSERT INTO projection_thread_messages
    (thread_id, message_id, role, text, is_streaming, created_at, updated_at)
    VALUES (?, ?, ?, ?, 0, ?, ?)`)
  for (const row of rows) {
    insert.run(s.id, row.id, row.role, row.text, row.time, row.time)
  }
}

/** Offers the most specific key, and the one that covers all automations where it applies. */
function mapHint(keys) {
  const offered = [keys[0], ...keys.slice(1).filter(key => key === 'automations')]
  return 'To import it, add ' + offered.map(key => `--map "${key}=PATH"`).join(' or ')
}

function unresolvedMessage(s) {
  const keys = s.cwd ? [s.cwd] : s.mapKeys ?? []
  if (!keys.length) return `Unresolved workspace: none recorded (session ${s.id})`
  return `Unresolved workspace: ${keys[0]} (session ${s.id}). ${mapHint(keys)}`
}

function unresolvedTaskMessage(task) {
  const name = `Unresolved workspace of scheduled task ${task.sidecarId}`
  if (task.mapped) return `${name}: ${task.root}, given with --map, is not an existing directory`
  const reason = !task.cwd ? 'no local folder recorded'
    : isDirectory(task.cwd) ? `${task.cwd} belongs to no known project`
      : `${task.cwd} is not an existing directory`
  return `${name}: ${reason}. ${mapHint([task.sidecarId, ...task.mapKeys])}`
}

/** Checks that the folder the automation names, or the mapped one, is an existing directory. */
function hasTaskFolder(task) {
  const folder = task.mapped ? task.root : task.cwd
  return Boolean(task.root && folder && isDirectory(folder))
}

const SCHEDULED_TASK_COLUMNS = [
  'task_id', 'title', 'prompt', 'enabled', 'schedule_json', 'project_id', 'thread_id', 'thread_mode',
  'workspace_strategy_json', 'model_selection_json', 'runtime_mode', 'interaction_mode',
  'created_by', 'creation_source', 'created_at', 'updated_at', 'next_run_at',
  'last_run_at', 'last_run_status', 'last_run_error', 'run_count'
]

function validateScheduledTasksTable(db) {
  if (!db.prepare("SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'scheduled_tasks'").get()) {
    throw Error('Missing scheduled_tasks table in T3 database')
  }
  const info = db.prepare('PRAGMA table_info(scheduled_tasks)').all()
  const present = new Set(info.map(c => c.name))
  const inserted = new Set(SCHEDULED_TASK_COLUMNS)
  for (const col of SCHEDULED_TASK_COLUMNS) {
    if (!present.has(col)) throw Error('Unsupported scheduled_tasks schema in T3 database: missing column ' + col)
  }
  for (const col of info) {
    if (!inserted.has(col.name) && col.notnull === 1 && col.dflt_value === null && col.pk === 0) {
      throw Error('Unsupported scheduled_tasks schema in T3 database: required column ' + col.name)
    }
  }
}

function writeScheduledTask(db, project, task, now) {
  const title = task.title.trim().replace(/\s+/g, ' ').slice(0, 150)
  const nextRunAt = task.enabled ? computeNextRunAt(task.schedule, now) : null
  const model = task.model || DEFAULT_MODELS[task.provider]
  const selection = JSON.stringify({ instanceId: task.provider, model })
  const strategy = JSON.stringify(task.worktree
    ? { type: 'existing_worktree', worktreePath: task.worktree }
    : { type: 'root' })
  db.prepare(`INSERT INTO scheduled_tasks
    (task_id, title, prompt, enabled, schedule_json, project_id, thread_id, thread_mode,
     workspace_strategy_json, model_selection_json, runtime_mode, interaction_mode,
     created_by, creation_source, created_at, updated_at, next_run_at,
     last_run_at, last_run_status, last_run_error, run_count)
    VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, 'auto', 'default', 'user', 'web', ?, ?, ?, NULL, 'never', NULL, 0)`)
    .run(task.id, title, task.prompt, task.enabled ? 1 : 0, JSON.stringify(task.schedule), project,
      task.threadMode, strategy, selection, iso(task.created), iso(task.updated), nextRunAt)
}

function checkClosed(dir) {
  if (existsSync(join(dir, 'server-runtime.json'))) throw Error('Stop T3 Code before importing')
}

export async function migrate(source, options, scheduledTasks = []) {
  const dir = join(options.home, 'userdata')
  const path = join(dir, 'statev2.sqlite')
  if (!existsSync(path)) throw Error('Missing ' + path + '. Start T3 Code once first.')
  if (options.apply) checkClosed(dir)
  const db = new DatabaseSync(path, { readOnly: !options.apply })
  try {
    const revision = db.prepare('PRAGMA data_version')
    const initialVersion = revision.get().data_version
    const migration = db.prepare('SELECT max(migration_id) AS version FROM effect_sql_migrations').get()
    if (!Number.isInteger(migration?.version) || migration.version < MIN_SCHEMA || migration.version > MAX_SCHEMA) {
      throw Error(`Expected T3 schema ${MIN_SCHEMA}..${MAX_SCHEMA}, found ${migration?.version}`)
    }
    const projects = new Map()
    for (const p of db.prepare('SELECT * FROM projection_projects WHERE deleted_at IS NULL').iterate()) {
      projects.set(canonical(p.workspace_root), p.project_id)
    }
    source = Array.from(source)
    const tasks = Array.from(scheduledTasks, task => ({ ...task }))
    locateProjects([...source, ...tasks], projects.keys(), options.maps, options.repos)
    const activeTasks = options.project ? tasks.filter(t => t.root === options.project) : tasks
    if (activeTasks.length) validateScheduledTasksTable(db)
    const totals = {
      imported: 0, settled: 0, archived: 0, unarchived: 0, messages: 0,
      existing: 0, empty: 0, skipped: 0, unresolved: 0, newProjects: 0,
      tasks: 0, enabledTasks: 0, existingTasks: 0, unresolvedTasks: 0
    }
    const counts = new Map()
    const taskCounts = new Map()
    let snapshot
    const known = db.prepare(`SELECT 1 FROM projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=? LIMIT 1`)
    const pending = []
    const pendingTasks = []
    const now = Date.now()
    for (const s of source) {
      if (s.exec && (options.exec ?? 'skip') === 'skip') continue
      if (s.archived != null && s.archived < options.cutoff) continue
      if (options.project && s.root !== options.project) continue
      if (!s.root) {
        totals.unresolved++
        console.error(unresolvedMessage(s))
        continue
      }
      if (known.get(s.id, s.id, s.id)) { totals.existing++; continue }
      let messages
      try { messages = await s.messages() }
      catch (error) { reportSkipped(s.id, error); totals.skipped++; continue }
      if (!messages.length) { totals.empty++; console.error('No messages:', s.id); continue }
      // The Antigravity reader may learn the archive date only from the transcript.
      if (s.archived != null && s.archived < options.cutoff) continue
      const status = targetStatus(s, options, now, messages)
      if (status.settled != null) totals.settled++
      else if (status.archived != null) totals.archived++
      else if (s.archived != null) totals.unarchived++
      pending.push({ s: { ...s, ...status }, messages })
      counts.set(s.root, (counts.get(s.root) ?? 0) + 1)
      totals.imported++
      totals.messages += messages.length
    }
    if (activeTasks.length) {
      const knownTask = db.prepare('SELECT 1 FROM scheduled_tasks WHERE task_id = ? LIMIT 1')
      const seenTasks = new Set()
      for (const task of activeTasks) {
        if (seenTasks.has(task.id) || knownTask.get(task.id)) { totals.existingTasks++; continue }
        if (!hasTaskFolder(task)) {
          totals.unresolvedTasks++
          console.error(unresolvedTaskMessage(task))
          continue
        }
        seenTasks.add(task.id)
        // A mapping to the main checkout of the same repository also moves the task out of the linked worktree.
        if (task.mapped) delete task.worktree
        const target = task.worktree ?? task.root
        const dropped = task.folders?.length > 1
          ? task.folders.filter(other => other !== task.mapped && !isInside(canonical(other), target)) : []
        if (dropped.length) {
          console.error(`Scheduled task ${task.sidecarId}: T3 Code runs a task in one folder, here ${target}. `
            + `Folders left out: ${dropped.join(', ')}.`)
        }
        if (task.scheduleNote) console.error(`Scheduled task ${task.sidecarId}: ${task.scheduleNote}.`)
        if (task.hasAccessGrants) {
          console.error(`Scheduled task ${task.sidecarId}: its access_grants are not imported, because T3 Code has no `
            + 'per-task permission list. The task is imported disabled, even with --enable-tasks. '
            + 'Review its permission mode in T3 Code before you enable it.')
        }
        task.enabled = Boolean(options.enableTasks && task.enabled && !task.hasAccessGrants)
        if (task.enabled) totals.enabledTasks++
        pendingTasks.push(task)
        taskCounts.set(task.root, (taskCounts.get(task.root) ?? 0) + 1)
        totals.tasks++
      }
    }
    totals.newProjects = [...new Set([...counts.keys(), ...taskCounts.keys()])].filter(p => !projects.has(p)).length
    if (options.apply && (pending.length || pendingTasks.length)) {
      checkClosed(dir)
      snapshot = join(mkdtempSync(join(dir, 'before-import-')), 'statev2.sqlite')
      await backup(db, snapshot)
      console.error('Backup:', snapshot)
      checkClosed(dir)
      db.exec('BEGIN IMMEDIATE')
      try {
        if (revision.get().data_version !== initialVersion) {
          throw Error('T3 database changed while preparing the import. Retry with T3 stopped.')
        }
        for (const { s, messages } of pending) {
          if (!projects.has(s.root)) projects.set(s.root, createProject(db, s.root, iso(Date.now())))
          writeThread(db, projects.get(s.root), s, messages)
        }
        const writeNow = Date.now()
        for (const task of pendingTasks) {
          if (!projects.has(task.root)) projects.set(task.root, createProject(db, task.root, iso(writeNow)))
          writeScheduledTask(db, projects.get(task.root), task, writeNow)
        }
        db.exec('COMMIT')
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    }
    return { totals, counts, taskCounts, snapshot }
  } finally { db.close() }
}
