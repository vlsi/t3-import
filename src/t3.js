import { DatabaseSync, backup } from 'node:sqlite'
import { existsSync, mkdtempSync } from 'node:fs'
import { basename, join } from 'node:path'
import { randomUUID } from 'node:crypto'
import { canonical, locateProjects } from './projects.js'

const iso = time => new Date(time).toISOString()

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
  const selection = s.model ? JSON.stringify({ instanceId: s.provider, model: s.model }) : null
  const lastUser = messages.findLast(m => m.role === 'user')
  db.prepare(`INSERT INTO projection_threads
    (thread_id, project_id, title, branch, worktree_path, created_at, updated_at, archived_at,
     settled_override, settled_at, runtime_mode, model_selection_json, latest_user_message_at)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'approval-required', ?, ?)`)
    .run(s.id, project, title, s.branch || null, s.worktree || null,
      iso(s.created), iso(s.updated), s.archived == null ? null : iso(s.archived),
      s.settled == null ? null : 'settled', s.settled == null ? null : iso(s.settled),
      selection, lastUser ? iso(lastUser.time) : null)
  const insert = db.prepare(`INSERT INTO projection_thread_messages
    (thread_id, message_id, role, text, is_streaming, created_at, updated_at)
    VALUES (?, ?, ?, ?, 0, ?, ?)`)
  let previous = 0
  for (const [i, m] of messages.entries()) {
    previous = Math.max(previous, m.time || s.created)
    const time = iso(previous)
    insert.run(s.id, s.id + ':' + String(i).padStart(9, '0'), m.role, m.text, time, time)
  }
}

function checkClosed(dir) {
  if (existsSync(join(dir, 'server-runtime.json'))) throw Error('Stop T3 Code before importing')
}

export async function migrate(source, options) {
  const dir = join(options.home, 'userdata')
  const path = join(dir, 'statev2.sqlite')
  if (!existsSync(path)) throw Error('Missing ' + path + '. Start T3 Code once first.')
  if (options.apply) checkClosed(dir)
  const db = new DatabaseSync(path, { readOnly: !options.apply })
  try {
    const revision = db.prepare('PRAGMA data_version')
    const initialVersion = revision.get().data_version
    const migration = db.prepare('SELECT max(migration_id) AS version FROM effect_sql_migrations').get()
    if (migration.version !== 133) throw Error('Expected T3 schema 133, found ' + migration.version)
    const projects = new Map()
    for (const p of db.prepare('SELECT * FROM projection_projects WHERE deleted_at IS NULL').iterate()) {
      projects.set(canonical(p.workspace_root), p.project_id)
    }
    source = Array.from(source)
    locateProjects(source, projects.keys(), options.maps, options.repos)
    const totals = { imported: 0, settled: 0, archived: 0, unarchived: 0, messages: 0, existing: 0, empty: 0, unresolved: 0, newProjects: 0 }
    const counts = new Map()
    let snapshot
    const known = db.prepare(`SELECT 1 FROM projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_v2_projection_threads WHERE thread_id = ?
      UNION ALL SELECT 1 FROM orchestration_events WHERE aggregate_kind='thread' AND stream_id=? LIMIT 1`)
    const pending = []
    for (const s of source) {
      if (s.exec && (options.exec ?? 'skip') === 'skip') continue
      if (s.archived != null && s.archived < options.cutoff) continue
      if (options.project && s.root !== options.project) continue
      if (!s.root) {
        totals.unresolved++
        console.error('Unresolved workspace:', s.cwd)
        continue
      }
      if (known.get(s.id, s.id, s.id)) { totals.existing++; continue }
      const messages = s.messages()
      if (!messages.length) { totals.empty++; console.error('No messages:', s.id); continue }
      let archived = s.archived
      let settled = null
      if (s.exec && options.exec === 'archive') {
        archived ??= s.updated
      } else if (archived != null && options.activateSince == null) {
        settled = archived
        archived = null
        totals.settled++
      } else if (archived != null && archived >= options.activateSince) {
        archived = null
        totals.unarchived++
      }
      pending.push({ s: { ...s, archived, settled }, messages })
      counts.set(s.root, (counts.get(s.root) ?? 0) + 1)
      totals.imported++
      totals.messages += messages.length
      if (archived != null) totals.archived++
    }
    totals.newProjects = [...counts.keys()].filter(p => !projects.has(p)).length
    if (options.apply && pending.length) {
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
        db.exec('COMMIT')
      } catch (error) {
        db.exec('ROLLBACK')
        throw error
      }
    }
    return { totals, counts, snapshot }
  } finally { db.close() }
}
