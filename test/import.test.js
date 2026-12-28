import { targetStatus } from '../src/activity.js'
import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { execFileSync } from 'node:child_process'
import { chmodSync, mkdirSync, mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { computeNextRunAt, migrate } from '../src/t3.js'
import { locateProjects } from '../src/projects.js'
import { antigravity, parseAntigravitySchedule, readAntigravityTranscript } from '../src/antigravity.js'
import { claude, readClaude } from '../src/claude.js'
import { codex } from '../src/codex.js'

function fixture(t) {
  const home = realpathSync(mkdtempSync(join(tmpdir(), 'history-test-')))
  t.after(() => rmSync(home, { recursive: true }))
  mkdirSync(join(home, 'userdata'))
  const path = join(home, 'userdata/statev2.sqlite')
  const db = new DatabaseSync(path)
  db.exec(`
    CREATE TABLE effect_sql_migrations(migration_id);
    INSERT INTO effect_sql_migrations VALUES (133);
    CREATE TABLE projection_projects(project_id, title, workspace_root, scripts_json,
      created_at, updated_at, deleted_at);
    CREATE TABLE projection_threads(thread_id PRIMARY KEY, project_id, title, branch, worktree_path,
      created_at, updated_at, archived_at, settled_override, settled_at, runtime_mode, model_selection_json, latest_user_message_at);
    CREATE TABLE projection_thread_messages(thread_id, message_id PRIMARY KEY, role, text,
      is_streaming, created_at, updated_at);
    CREATE TABLE orchestration_v2_projection_threads(thread_id);
    CREATE TABLE orchestration_events(event_id, aggregate_kind, stream_id, stream_version,
      event_type, occurred_at, actor_kind, payload_json, metadata_json, application_event_version);
    CREATE TABLE scheduled_tasks(task_id TEXT PRIMARY KEY, title TEXT NOT NULL, prompt TEXT NOT NULL,
      enabled INTEGER NOT NULL, schedule_json TEXT NOT NULL, project_id TEXT NOT NULL, thread_id TEXT,
      thread_mode TEXT NOT NULL DEFAULT 'new_thread', workspace_strategy_json TEXT NOT NULL,
      model_selection_json TEXT NOT NULL, runtime_mode TEXT NOT NULL, interaction_mode TEXT NOT NULL,
      created_by TEXT NOT NULL, creation_source TEXT NOT NULL, created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL, next_run_at TEXT, last_run_at TEXT, last_run_status TEXT NOT NULL,
      last_run_error TEXT, run_count INTEGER NOT NULL);
  `)
  t.after(() => db.close())
  const session = {
    cwd: home, id: 'example', created: 100, updated: 200,
    messages: () => [{ text: 'Hello', time: 100, role: 'user' }]
  }
  return { db, home, session }
}

test('zero message timestamp falls back to thread creation time and clamps latest_user_message_at monotonically', async t => {
  const { home, session, db } = fixture(t)
  const created = Date.parse('2025-05-01T12:00:00Z')
  const zeroMsg = { ...session, created, updated: created + 1000, messages: () => [{ text: 'Hello', time: 0, role: 'user' }] }
  const assistantOnly = {
    ...session, id: 'assistant-only', created, updated: created + 1000,
    messages: () => [{ text: 'Reply', time: created + 500, role: 'assistant' }]
  }
  const outOfOrder = {
    ...session, id: 'out-of-order', created, updated: created + 20000,
    messages: () => [
      { text: 'Reply', time: created + 10000, role: 'assistant' },
      { text: 'Skewed user', time: created + 5000, role: 'user' }
    ]
  }
  await migrate([zeroMsg, assistantOnly, outOfOrder], { home, apply: true })
  const getThread = db.prepare('SELECT latest_user_message_at FROM projection_threads WHERE thread_id = ?')
  const getLastMsg = db.prepare('SELECT created_at FROM projection_thread_messages WHERE thread_id = ? ORDER BY message_id DESC LIMIT 1')
  assert.equal(getLastMsg.get('example').created_at, new Date(created).toISOString())
  assert.equal(getThread.get('example').latest_user_message_at, new Date(created).toISOString())
  assert.equal(getThread.get('assistant-only').latest_user_message_at, null)
  const clampedIso = new Date(created + 10000).toISOString()
  assert.equal(getLastMsg.get('out-of-order').created_at, clampedIso)
  assert.equal(getThread.get('out-of-order').latest_user_message_at, clampedIso)
})

test('preview, backup, default exec exclusion, archive cutoff and replay', async t => {
  const { home, session, db } = fixture(t)
  const rows = [session, { ...session, exec: true, id: 'exec' },
    { ...session, archived: 500, id: 'recent' }, { ...session, archived: 300, id: 'old' }]
  const count = 'SELECT count(*) AS n FROM projection_threads'
  const options = { home, cutoff: 400 }
  assert.equal((await migrate(rows, options)).totals.imported, 2)
  assert.equal(db.prepare(count).get().n, 0)
  options.apply = true
  const result = await migrate(rows, options)
  const before = new DatabaseSync(result.snapshot, { readOnly: true })
  assert.equal(before.prepare(count).get().n, 0)
  before.close()
  assert.equal(db.prepare(count).get().n, 2)
  assert.equal(db.prepare('SELECT count(*) AS n FROM projection_projects').get().n, 1)
  assert.equal(result.totals.settled, 1)
  assert.equal(result.totals.archived, 0)
  const status = db.prepare('SELECT archived_at, settled_override, settled_at FROM projection_threads WHERE thread_id=?')
  assert.deepEqual({ ...status.get('recent') }, {
    archived_at: null, settled_override: 'settled', settled_at: new Date(500).toISOString()
  })
  assert.deepEqual({ ...status.get('example') }, {
    archived_at: null, settled_override: null, settled_at: null
  })
  const again = await migrate(rows, options)
  assert.equal(again.totals.existing, 2)
  assert.equal(again.snapshot, undefined)
})

test('a failed message rolls back the entire batch including project events', async t => {
  const { home, session, db } = fixture(t)
  db.exec(`CREATE TRIGGER reject BEFORE INSERT ON projection_thread_messages
    WHEN NEW.thread_id = 'bad' BEGIN SELECT RAISE(ABORT, 'failed'); END`)
  await assert.rejects(migrate([session, { ...session, id: 'bad' }], { home, apply: true }), /failed/)
  for (const table of ['projection_threads','projection_projects','projection_thread_messages','orchestration_events']) {
    assert.equal(db.prepare('SELECT count(*) AS n FROM ' + table).get().n, 0)
  }
})

test('refuses an unknown schema and a running server', async t => {
  const { home, db } = fixture(t)
  db.exec('DELETE FROM effect_sql_migrations')
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.190, found null/)
  db.exec('INSERT INTO effect_sql_migrations VALUES (132)')
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.190, found 132/)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 191')
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.190, found 191/)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 150')
  assert.equal((await migrate([], { home, apply: false })).totals.imported, 0)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 190')
  assert.equal((await migrate([], { home, apply: false })).totals.imported, 0)
  writeFileSync(join(home, 'userdata/server-runtime.json'), '{}')
  await assert.rejects(migrate([], { home, apply: true }), /Stop T3/)
})

// The columns that T3 Code migrations 057, 067, 126, 135, 144 and 178 add to the table of the fixture.
const COLUMNS_133 = ['webhook_token TEXT', 'webhook_secret TEXT', 'last_run_webhook_delivery_id TEXT',
  'pending_outcome_thread_id TEXT', 'pending_outcome_message_id TEXT']
const COLUMNS_190 = [...COLUMNS_133, 'gate_script TEXT', "send_mode TEXT NOT NULL DEFAULT 'queue'",
  'last_run_queued INTEGER NOT NULL DEFAULT 0', 'created_from_json TEXT']

for (const [version, columns] of [[133, COLUMNS_133], [190, COLUMNS_190]]) {
  test(`a scheduled task is written to the table of migration ${version}`, async t => {
    const { home, db } = fixture(t)
    for (const column of columns) db.exec('ALTER TABLE scheduled_tasks ADD COLUMN ' + column)
    db.exec('UPDATE effect_sql_migrations SET migration_id = ' + version)
    await migrate([], { home, apply: true }, [{
      id: 'antigravity-schedule:job', sidecarId: 'job', provider: 'antigravity', title: ' Long\n' + 'x'.repeat(150),
      prompt: 'Go', enabled: true, schedule: { type: 'interval', everyMs: 3600000 }, threadMode: 'new_thread',
      cwd: home, created: 1000, updated: 2000
    }])
    const { project_id: project, schedule_json: schedule, workspace_strategy_json: strategy, model_selection_json: model, ...row }
      = db.prepare('SELECT * FROM scheduled_tasks').get()
    const added = Object.fromEntries(columns.map(column => [column.split(' ')[0], null]))
    assert.deepEqual(row, {
      ...added, ...(version === 190 ? { send_mode: 'queue', last_run_queued: 0 } : {}),
      task_id: 'antigravity-schedule:job', title: 'Long ' + 'x'.repeat(145), prompt: 'Go', enabled: 0,
      thread_id: null, thread_mode: 'new_thread', runtime_mode: 'auto', interaction_mode: 'default',
      created_by: 'user', creation_source: 'web', created_at: '1970-01-01T00:00:01.000Z',
      updated_at: '1970-01-01T00:00:02.000Z', next_run_at: null, last_run_at: null, last_run_status: 'never',
      last_run_error: null, run_count: 0
    })
  })
}

test('locateProjects matches normalized absolute --map keys in both directions', t => {
  const { home } = fixture(t)
  const target = join(home, 'target')
  const unnormalizedCwd = { cwd: join(home, 'old', 'sub', '..') + '/' }
  const cleanCwd = { cwd: join(home, 'other') }
  const overrides = new Map([
    [join(home, 'old'), target],
    [join(home, 'other') + '/', target]
  ])
  locateProjects([unnormalizedCwd, cleanCwd], [], overrides)
  assert.equal(unnormalizedCwd.root, target)
  assert.equal(cleanCwd.root, target)
})

test('deleted worktrees use a unique remote and never a matching basename alone', t => {
  const { home } = fixture(t)
  const remote = 'https://example.org/org/repo.git'
  const deleted = { cwd: join(home, '.codex/worktrees/123/repo'), remote }
  const other = { ...deleted, remote: 'https://example.org/other/repo.git' }
  const local = { cwd: join(home, 'repo/.claude/worktrees/temp'), remote: 'git@example.org:org/repo.git' }
  locateProjects([deleted, other, local], [])
  assert.equal(deleted.root, join(home, 'repo'))
  assert.equal(other.root, undefined)
  assert.equal(deleted.worktree, undefined)
})

test('Claude keeps Unicode line separators and drops tools, thinking and sidechains', async t => {
  const { home } = fixture(t)
  const path = join(home, 'thread.jsonl')
  const user = { type: 'user', cwd: home, timestamp: new Date(0), message: { content: 'a\u2028b' } }
  const rows = [user, { ...user, isSidechain: true },
    { ...user, type: 'assistant', message: { content: [
      { type: 'thinking', thinking: 'private' }, { type: 'text', text: 'answer' }] } },
    { ...user, message: { content: [{ type: 'tool_result', content: 'output' }] } }]
  writeFileSync(path, rows.map(row => JSON.stringify(row)).join('\n'))
  assert.deepEqual((await readClaude(path)).messages().map(m => m.text), ['a\u2028b', 'answer'])
})

for (const [name, reply, expected] of [
  ['takes the model from a reply that holds only tool calls', { model: 'claude-haiku-5-5', content: [{ type: 'tool_use' }] }, 'claude-haiku-5-5'],
  ['leaves the model unset when no reply names one', { content: 'answer' }, undefined]
]) {
  test('Claude ' + name, async t => {
    const { home } = fixture(t)
    const path = join(home, 'thread.jsonl')
    const row = { type: 'user', cwd: home, timestamp: new Date(0), message: { content: 'question' } }
    writeFileSync(path, [row, { ...row, type: 'assistant', message: reply }].map(row => JSON.stringify(row)).join('\n'))
    assert.equal((await readClaude(path)).model, expected)
  })
}

test('Codex reads projected messages in rollout order and excludes subagents', async t => {
  const { home } = fixture(t)
  const state = new DatabaseSync(join(home, 'state_5.sqlite'))
  state.exec(`CREATE TABLE threads(id,cwd,git_origin_url,git_branch,source,model,name,title,
    created_at,updated_at,archived,archived_at,thread_source);
    INSERT INTO threads VALUES ('a','/test',NULL,NULL,'cli',NULL,'Name','Prompt',1,2,1,3,'user'),
      ('b','/test',NULL,NULL,'cli',NULL,NULL,'Hidden',1,2,0,NULL,'subagent')`)
  state.close()
  const history = new DatabaseSync(join(home, 'thread_history_1.sqlite'))
  history.exec(`CREATE TABLE thread_turns(thread_id, started_at, completed_at);
    INSERT INTO thread_turns VALUES ('a',1,2);
    CREATE TABLE thread_items(thread_id,item_json,item_type,rollout_ordinal,created_at_ms,started_at_ms,completed_at_ms);
    INSERT INTO thread_items VALUES
      ('a','{"type":"agentMessage","text":"result"}','agentMessage',2,2000,NULL,NULL),
      ('a','{"type":"userMessage","content":[{"type":"text","text":"start"}]}','userMessage',1,1000,NULL,NULL)`)
  history.close()
  await codex(home, rows => {
    assert.equal(rows.length, 1)
    assert.equal(rows[0].cli, true)
    assert.equal(rows[0].archived, 3000)
    assert.equal(rows[0].lastActivity, 2000)
    assert.deepEqual(rows[0].messages().map(m => m.text), ['start','result'])
  })
})

test('recent archives become searchable only in the target', async t => {
  const { home, session, db } = fixture(t)
  const recent = { ...session, archived: 400 }
  const old = { ...session, id: 'old', archived: 399 }
  const result = await migrate([recent, old], { home, apply: true, activateSince: 400 })
  assert.equal(result.totals.unarchived, 1)
  assert.equal(result.totals.archived, 1)
  assert.equal(recent.archived, 400)
  assert.equal(db.prepare('SELECT thread_id FROM projection_threads WHERE archived_at IS NULL').get().thread_id,
    recent.id)
})

test('explicit exec archive takes precedence over the default settlement policy', async t => {
  const { home, db, session } = fixture(t)
  const rows = [{ ...session, exec: true }, { ...session, id: 'review', exec: true, archived: 300 }]
  const { totals } = await migrate(rows, { home, apply: true, exec: 'archive' })
  assert.equal(totals.archived, 2)
  assert.equal(totals.settled, 0)
  const dates = db.prepare('SELECT archived_at FROM projection_threads WHERE settled_at IS NULL ORDER BY archived_at')
  assert.deepEqual(dates.all().map(row => row.archived_at), [200, 300].map(ms => new Date(ms).toISOString()))
})

test('archive age starts with the last action, including the calendar month boundary', () => {
  const lastActivity = new Date(2026, 0, 31, 12).getTime()
  const boundary = new Date(2026, 3, 30, 12).getTime()
  const session = { lastActivity, archived: boundary - 1, updated: boundary }
  const options = { settleMonths: 3 }
  assert.deepEqual(targetStatus(session, options, boundary), { archived: null, settled: lastActivity })
  assert.deepEqual(targetStatus(session, options, boundary + 1), { archived: session.archived })
  assert.deepEqual(targetStatus({ ...session, archived: null }, options, boundary + 1), {})
})

test('Claude Desktop joins archive metadata by CLI session ID', async t => {
  const { home } = fixture(t)
  const account = join(home, 'desktop/account/workspace')
  mkdirSync(account, { recursive: true })
  const folder = join(home, 'projects/example')
  mkdirSync(folder, { recursive: true })
  const id = '12345678-1234-1234-1234-123456789012'
  writeFileSync(join(folder, id + '.jsonl'), JSON.stringify({
    type: 'user', cwd: home, timestamp: new Date(100), message: { content: 'question' }
  }))
  writeFileSync(join(account, 'local_example.json'), JSON.stringify({
    cliSessionId: id, isArchived: true, lastActivityAt: 200, archiveSetAtMs: 300, title: 'Example'
  }))
  const [row] = await claude(home, rows => Array.from(rows), join(home, 'desktop'))
  assert.equal(row.title, 'Example')
  assert.equal(row.lastActivity, 200)
  assert.equal(row.archived, 300)
})

test('archive age uses the last action for Codex and Claude and preserves older archive dates', async t => {
  const { home, session, db } = fixture(t)
  const now = Date.now()
  const rows = [
    { ...session, provider: 'codex', lastActivity: 100, archived: now },
    { ...session, provider: 'claudeAgent', id: 'recent', lastActivity: now - 100, archived: now }
  ]
  const { totals } = await migrate(rows, { home, apply: true, settleMonths: 3 })
  assert.equal(totals.archived, 1)
  assert.equal(totals.settled, 1)
  const get = db.prepare('SELECT archived_at, settled_at FROM projection_threads WHERE thread_id = ?')
  assert.equal(get.get('example').archived_at, new Date(now).toISOString())
  assert.equal(get.get('recent').settled_at, new Date(now - 100).toISOString())
})

test('CLI inactivity uses the latest message and gives archiving priority', () => {
  const now = new Date(2026, 11, 12, 12).getTime()
  const options = { cliSettleHours: 2, cliArchiveMonths: 3 }
  const session = { cli: true, updated: now }
  const status = time => targetStatus(session, options, now, [{ time }, { time: 1 }])
  const boundary = new Date(2026, 8, 12, 12).getTime()
  assert.deepEqual(status(boundary - 1), { archived: now })
  assert.deepEqual(status(boundary), { settled: boundary })
  const recent = now - 7200000
  assert.deepEqual(status(recent), { settled: recent })
  assert.deepEqual(status(recent + 1), {})
  assert.deepEqual(targetStatus(session, { cliSettleHours: 0 }, now, [{ time: now }]), { settled: now })
  assert.deepEqual(targetStatus({ cli: false }, options, now, [{ time: 10 }]), {})
  assert.deepEqual(targetStatus(session, {}, now, [{ time: 10 }]), {})
  assert.deepEqual(targetStatus(session, options, now, []), {})
})

test('Claude CLI requires an explicit and unambiguous entrypoint', async t => {
  const { home } = fixture(t)
  const path = join(home, 'session.jsonl')
  for (const [entrypoints, expected] of [
    [['cli'], true], [['cli', 'claude-desktop'], false], [['sdk-cli'], false], [[undefined], false]
  ]) {
    writeFileSync(path, entrypoints.map(entrypoint => JSON.stringify({
      type: 'user', timestamp: new Date(100), cwd: home, entrypoint, message: { content: 'test' }
    })).join('\n'))
    assert.equal((await readClaude(path)).cli, expected)
  }
})

function writeAntigravityTranscript(home, id, rows, name = 'transcript_full.jsonl') {
  const dir = join(home, 'brain', id, '.system_generated', 'logs')
  mkdirSync(dir, { recursive: true })
  writeFileSync(join(dir, name), rows.map(row => typeof row === 'string' ? row : JSON.stringify(row)).join('\n'))
}

function createAntigravityDb(home, summaries, fts = []) {
  const db = new DatabaseSync(join(home, 'conversation_summaries.db'))
  db.exec(`
    CREATE TABLE conversation_summaries(
      conversation_id TEXT PRIMARY KEY,
      title TEXT NOT NULL DEFAULT '',
      last_modified_time TEXT NOT NULL DEFAULT '',
      workspace_uris TEXT NOT NULL DEFAULT '',
      source TEXT NOT NULL DEFAULT '',
      project_id TEXT NOT NULL DEFAULT '',
      parent_conversation_id TEXT NOT NULL DEFAULT '',
      nesting_depth INTEGER NOT NULL DEFAULT 0,
      last_user_input_time TEXT NOT NULL DEFAULT '',
      app_data_dir TEXT NOT NULL DEFAULT ''
    );
  `)
  const insertSummary = db.prepare(`INSERT INTO conversation_summaries VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
  for (const r of summaries) {
    insertSummary.run(
      r.id, r.title ?? '', r.updated ?? '', r.uris ?? '', r.source ?? '',
      r.projectId ?? '', r.parentId ?? '', r.depth ?? 0, r.lastUser ?? '', r.appDataDir ?? ''
    )
  }
  if (fts !== null) {
    db.exec('CREATE TABLE conversations_fts(conversation_id TEXT, archived INTEGER);')
    const insertFts = db.prepare('INSERT INTO conversations_fts VALUES (?, ?)')
    for (const r of fts) insertFts.run(r.id, r.archived)
  }
  db.close()
}

test('Antigravity reads top-level conversations, unwraps user requests, keeps media placeholders, and excludes subagents', async t => {
  const { home } = fixture(t)
  const spaceDir = join(home, 'My Project')
  mkdirSync(spaceDir)
  const spaceUri = JSON.stringify([pathToFileURL(spaceDir).href])
  createAntigravityDb(home, [
    {
      id: 'top-1', title: 'Summary Title', updated: '2026-12-20 10:00:00+00:00',
      uris: spaceUri, source: '', projectId: 'proj-1'
    },
    {
      id: 'cli-1', title: 'CLI Run', updated: '2026-12-20 11:00:00+00:00',
      uris: spaceUri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI', projectId: 'default-cli-project'
    },
    {
      id: 'sub-parent', title: 'Child', updated: '2026-12-20 10:01:00+00:00',
      uris: spaceUri, parentId: 'top-1', depth: 1
    },
    {
      id: 'sub-depth', title: 'Nested', updated: '2026-12-20 10:02:00+00:00',
      uris: spaceUri, parentId: '', depth: 1
    }
  ])
  writeAntigravityTranscript(home, 'top-1', [
    {
      step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T09:00:00Z',
      content: '<USER_REQUEST>\nCheck </USER_REQUEST> handling\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nlocal time\n</ADDITIONAL_METADATA>\n<USER_SETTINGS_CHANGE>\nmodel\n</USER_SETTINGS_CHANGE>',
      media: [{ mime_type: 'image/png' }, { mime_type: 'application/pdf' }, { mime_type: 42 }, null]
    },
    {
      step_index: 1, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:00:05Z',
      model: 'gemini-4-neon-high', thinking: 'private', tool_calls: [{ name: 'run_command' }]
    },
    {
      step_index: 2, source: 'MODEL', type: 'GENERIC', created_at: '2026-12-20T09:00:06Z',
      content: 'tool output'
    },
    {
      step_index: 3, source: 'SYSTEM', type: 'SYSTEM_MESSAGE', created_at: '2026-12-20T09:00:07Z',
      content: 'system notice'
    },
    {
      step_index: 4, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:00:11Z',
      model: 'claude-opus-5-5-high', content: 'Done.', tool_calls: [{ name: 'update_focus' }]
    },
    {
      step_index: 5, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:00:10Z',
      model: 'claude-opus-5-5-high', content: 'Done.'
    },
    {
      step_index: 6, source: 'MODEL', type: 'GENERIC', created_at: '2026-12-20T09:00:12Z',
      content: 'intervening tool output'
    },
    {
      step_index: 7, source: 'MODEL', type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:00:15Z',
      model: 'claude-opus-5-5-high', content: 'Done.'
    }
  ])
  writeAntigravityTranscript(home, 'cli-1', [
    {
      step_index: 0, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T11:00:00Z',
      content: 'Please emit <ADDITIONAL_METADATA>foo</ADDITIONAL_METADATA><USER_SETTINGS_CHANGE>bar</USER_SETTINGS_CHANGE>\n  <ADDITIONAL_METADATA>\nlocal\n</ADDITIONAL_METADATA>'
    },
    {
      step_index: 1, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T11:01:00Z',
      content: '<USER_REQUEST>\n   \n</USER_REQUEST>\n', media: [{ mime_type: 'image/jpeg' }]
    },
    {
      step_index: 2, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T11:02:00Z',
      content: '<USER_REQUEST>\nnested meta\n</USER_REQUEST>\n<ADDITIONAL_METADATA>\nexample: <ADDITIONAL_METADATA>m</ADDITIONAL_METADATA>\n</ADDITIONAL_METADATA><USER_SETTINGS_CHANGE>s</USER_SETTINGS_CHANGE>'
    },
    {
      step_index: 3, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T11:03:00Z',
      content: '  <USER_SETTINGS_CHANGE>only settings</USER_SETTINGS_CHANGE>'
    },
    {
      step_index: 4, source: 'USER_EXPLICIT', type: 'USER_INPUT', created_at: '2026-12-20T11:04:00Z',
      content: 'Please emit <USER_REQUEST>example</USER_REQUEST><ADDITIONAL_METADATA>a</ADDITIONAL_METADATA>'
    }
  ])
  const rows = await antigravity(home, sessions => Array.from(sessions))
  assert.deepEqual(rows.map(r => r.id), ['top-1', 'cli-1'])
  assert.equal(rows[0].provider, 'antigravity')
  assert.equal(rows[0].cwd, spaceDir)
  assert.equal(rows[0].cli, false)
  assert.equal(rows[1].cli, true)
  const messages = await rows[0].messages()
  assert.deepEqual(messages.map(m => ({ role: m.role, text: m.text, time: m.time })), [
    { role: 'user', text: 'Check </USER_REQUEST> handling\n[image]\n[media]\n[media]\n[media]', time: Date.parse('2026-12-20T09:00:00Z') },
    { role: 'assistant', text: 'Done.', time: Date.parse('2026-12-20T09:00:11Z') },
    { role: 'assistant', text: 'Done.', time: Date.parse('2026-12-20T09:00:15Z') }
  ])
  assert.deepEqual((await rows[1].messages()).map(m => m.text), [
    'Please emit <ADDITIONAL_METADATA>foo</ADDITIONAL_METADATA><USER_SETTINGS_CHANGE>bar</USER_SETTINGS_CHANGE>',
    '[image]',
    'nested meta',
    'Please emit <USER_REQUEST>example</USER_REQUEST><ADDITIONAL_METADATA>a</ADDITIONAL_METADATA>'
  ])
  assert.equal(rows[0].model, 'claude-opus-5-5-high')
  assert.equal(rows[0].created, Date.parse('2026-12-20T09:00:00Z'))
  assert.equal(rows[0].updated, Date.parse('2026-12-20T10:00:00Z'))
})

test('Antigravity reads archive state, archival timestamps, and title overrides from annotations and FTS', async t => {
  const { home } = fixture(t)
  const annDir = join(home, 'annotations')
  mkdirSync(annDir, { recursive: true })
  const uri = JSON.stringify([pathToFileURL(home).href])
  createAntigravityDb(home, [
    { id: 'ann-arch', title: 'Old Title', updated: '2026-06-01 10:00:00+00:00', uris: uri },
    { id: 'fts-arch', title: 'FTS Archived', updated: '2026-12-20 11:00:00', uris: uri },
    { id: 'explicit-unarch', title: 'Unarchived', updated: '2026-12-20 11:30:00+00:00', uris: uri },
    { id: 'arch-no-ts', title: 'No TS', updated: '2026-12-20 11:45:00+00:00', uris: uri },
    { id: 'active-side', title: 'Real Title', updated: '2026-12-20 12:00:00+00:00', uris: '', projectId: 'outside-of-project' },
    { id: 'unicode-escapes', title: 'Fallback', updated: '2026-12-20 13:00:00+00:00', uris: uri }
  ], [
    { id: 'fts-arch', archived: 1 },
    { id: 'explicit-unarch', archived: 1 },
    { id: 'active-side', archived: 0 }
  ])
  writeFileSync(
    join(annDir, 'ann-arch.pbtxt'),
    'title:"Fix {id} \\"routing\\"" archived:true archival_status_timestamp:{seconds:1798000000 nanos:250000000 } last_user_view_time:{seconds:1700000000 nanos:0}'
  )
  writeFileSync(join(annDir, 'explicit-unarch.pbtxt'), 'archived:false')
  writeFileSync(join(annDir, 'arch-no-ts.pbtxt'), 'title:"   " archived:true')
  writeFileSync(
    join(annDir, 'active-side.pbtxt'),
    'side_question_titles:{key:"child" value:"a}b archived:true title:\\"Wrong\\""} outer:{ inner:{ a:1 } archived:true }'
  )
  writeFileSync(
    join(annDir, 'unicode-escapes.pbtxt'),
    'title:"\\320\\237\\321\\200\\320\\270\\320\\262\\320\\265\\321\\202 \\ud83d\\ude80 \\U0001F680 🚀"'
  )
  writeAntigravityTranscript(home, 'ann-arch', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-06-01T08:00:00Z', content: 'hi' },
    { step_index: 1, type: 'GENERIC', created_at: '2026-06-01T08:30:00Z', content: 'step' }
  ])
  writeAntigravityTranscript(home, 'fts-arch', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:50:00Z', content: 'fts' }
  ])
  writeAntigravityTranscript(home, 'explicit-unarch', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T11:25:00Z', content: 'still active' }
  ])
  writeAntigravityTranscript(home, 'active-side', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T11:58:00Z', content: 'active side' }
  ])
  writeAntigravityTranscript(home, 'arch-no-ts', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T11:40:00Z', content: 'no ts' }
  ])
  const rows = await antigravity(home, sessions => Array.from(sessions))
  const byId = new Map(rows.map(r => [r.id, r]))
  assert.equal(byId.get('ann-arch').title, 'Fix {id} "routing"')
  assert.equal(byId.get('ann-arch').archived, 1798000000250)
  await byId.get('ann-arch').messages()
  assert.equal(byId.get('ann-arch').lastActivity, Date.parse('2026-06-01T08:30:00Z'))
  assert.equal(byId.get('fts-arch').archived, null)
  await byId.get('fts-arch').messages()
  assert.equal(byId.get('fts-arch').archived, Date.parse('2026-12-20T11:00:00Z'))
  assert.equal(byId.get('arch-no-ts').title, 'No TS')
  assert.equal(byId.get('arch-no-ts').archived, null)
  await byId.get('arch-no-ts').messages()
  assert.equal(byId.get('arch-no-ts').archived, Date.parse('2026-12-20T11:45:00Z'))
  await byId.get('explicit-unarch').messages()
  assert.equal(byId.get('explicit-unarch').archived, null)
  assert.equal(byId.get('explicit-unarch').title, 'Unarchived')
  await byId.get('active-side').messages()
  assert.equal(byId.get('active-side').archived, null)
  assert.equal(byId.get('active-side').title, 'Real Title')
  assert.equal(byId.get('active-side').cwd, undefined)
  assert.deepEqual(byId.get('active-side').mapKeys, ['outside-of-project'])
  assert.equal(byId.get('unicode-escapes').title, 'Привет 🚀 🚀 🚀')
})

test('Antigravity falls back to untruncated transcript.jsonl, skips truncated or malformed files, and preserves provider', async t => {
  const { home, db } = fixture(t)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 176')
  const sourceHome = join(home, 'ag')
  mkdirSync(sourceHome)
  const uri = JSON.stringify([pathToFileURL(home).href])
  createAntigravityDb(sourceHome, [
    { id: 'compact-only', title: 'Compact', updated: '2026-12-20 10:00:00+00:00', uris: uri },
    { id: 'truncated-compact', title: 'Truncated', updated: '2026-12-20 10:00:30+00:00', uris: uri },
    { id: 'truncated-media', title: 'Truncated Media', updated: '2026-12-20 10:00:35+00:00', uris: uri },
    { id: 'truncated-planner', title: 'Truncated Planner', updated: '2026-12-20 10:00:40+00:00', uris: uri },
    { id: 'planner-media-ok', title: 'Planner Media OK', updated: '2026-12-20 10:00:45+00:00', uris: uri },
    { id: 'malformed', title: 'Broken', updated: '2026-12-20 10:01:00+00:00', uris: uri },
    { id: 'null-line', title: 'Null JSON', updated: '2026-12-20 10:01:30+00:00', uris: uri },
    { id: 'missing-log', title: 'No Log', updated: '2026-12-20 10:01:40+00:00', uris: uri },
    { id: 'blank-log', title: 'Whitespace', updated: '2026-12-20 10:01:50+00:00', uris: uri },
    { id: 'abs-project-id', title: 'Abs Project ID', updated: '2026-12-20 10:01:55+00:00', uris: '', projectId: home },
    { id: 'trailing-slash', title: 'Trailing Slash', updated: '2026-12-20 10:01:58+00:00', uris: JSON.stringify([pathToFileURL(join(home, 'deleted-demo')).href + '/']) },
    { id: 'unmapped', title: 'Outside', updated: '2026-12-20 10:02:00+00:00', uris: '', projectId: 'outside-of-project' }
  ], null)
  writeAntigravityTranscript(sourceHome, 'compact-only', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:50:00Z', content: '<USER_REQUEST>\nhello\n</USER_REQUEST>' },
    {
      step_index: 1, type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:51:00Z',
      model: 'gemini-4-neon-high', content: 'world', truncated_fields: ['thinking', 'tool_calls']
    }
  ], 'transcript.jsonl')
  writeAntigravityTranscript(sourceHome, 'truncated-compact', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:50:00Z', content: 'partial...', truncated_fields: ['content'] }
  ], 'transcript.jsonl')
  writeAntigravityTranscript(sourceHome, 'truncated-media', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:50:00Z', content: 'see attachment', truncated_fields: ['media'] }
  ], 'transcript.jsonl')
  writeAntigravityTranscript(sourceHome, 'truncated-planner', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:50:00Z', content: 'question' },
    { step_index: 1, type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:51:00Z', content: 'partial...', truncated_fields: ['content'] }
  ], 'transcript.jsonl')
  writeAntigravityTranscript(sourceHome, 'planner-media-ok', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:50:00Z', content: 'question' },
    { step_index: 1, type: 'PLANNER_RESPONSE', created_at: '2026-12-20T09:51:00Z', model: 'gemini-4-neon-high', content: 'complete', truncated_fields: ['media'] }
  ], 'transcript.jsonl')
  writeAntigravityTranscript(sourceHome, 'malformed', ['{not-json'])
  writeAntigravityTranscript(sourceHome, 'null-line', ['null'])
  writeAntigravityTranscript(sourceHome, 'blank-log', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:00:00Z', content: '   ' },
    { step_index: 1, type: 'GENERIC', created_at: '2026-12-20T10:00:01Z', content: 'tool' }
  ])
  writeAntigravityTranscript(sourceHome, 'abs-project-id', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:01:55Z', content: 'should stay unresolved without --map' }
  ])
  writeAntigravityTranscript(sourceHome, 'trailing-slash', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:01:58Z', content: 'mapped deleted dir' }
  ])
  writeAntigravityTranscript(sourceHome, 'unmapped', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:02:00Z', content: 'user only without model' }
  ])
  const truncPath = join(sourceHome, 'brain/truncated-compact/.system_generated/logs/transcript.jsonl')
  const truncMediaPath = join(sourceHome, 'brain/truncated-media/.system_generated/logs/transcript.jsonl')
  const truncPlannerPath = join(sourceHome, 'brain/truncated-planner/.system_generated/logs/transcript.jsonl')
  const malformedPath = join(sourceHome, 'brain/malformed/.system_generated/logs/transcript_full.jsonl')
  const nullLinePath = join(sourceHome, 'brain/null-line/.system_generated/logs/transcript_full.jsonl')
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  const preview = await antigravity(sourceHome, rows => migrate(rows, { home, apply: false }))
  assert.equal(preview.totals.unresolved, 2)
  assert.equal(preview.totals.empty, 1)
  assert.equal(preview.totals.skipped, 6)
  const truncated = ' has truncated message text, and there is no transcript_full.jsonl'
  assert.deepEqual(stderr.filter(line => !line.startsWith('Unresolved')), [
    `Skipping session truncated-compact: ${truncPath}:1${truncated}`,
    `Skipping session truncated-media: ${truncMediaPath}:1${truncated}`,
    `Skipping session truncated-planner: ${truncPlannerPath}:2${truncated}`,
    `Skipping session malformed: ${malformedPath}:1 is not a JSON object`,
    `Skipping session null-line: ${nullLinePath}:1 is not a JSON object`,
    'Skipping session missing-log: no transcript file',
    'No messages: blank-log'
  ])
  assert.equal(preview.totals.imported, 3)
  const { totals } = await antigravity(sourceHome, rows => migrate(rows, {
    home, apply: true, maps: new Map([['outside-of-project', home], [join(home, 'deleted-demo') + '/', home]])
  }))
  assert.equal(totals.imported, 4)
  assert.equal(totals.empty, 1)
  assert.equal(totals.skipped, 6)
  assert.equal(totals.unresolved, 1)
  assert.equal(totals.newProjects, 1)
  const get = db.prepare('SELECT title, model_selection_json FROM projection_threads WHERE thread_id = ?')
  const compactRow = get.get('compact-only')
  assert.equal(compactRow.title, 'Compact')
  assert.deepEqual(JSON.parse(compactRow.model_selection_json), { instanceId: 'antigravity', model: 'gemini-4-neon-high' })
  const userOnlyRow = get.get('unmapped')
  assert.deepEqual(JSON.parse(userOnlyRow.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })
})

test('Antigravity handles missing timestamps, deferred archive cutoff, and settleMonths', async t => {
  const { home, db } = fixture(t)
  const sourceHome = join(home, 'ag')
  const annDir = join(sourceHome, 'annotations')
  mkdirSync(annDir, { recursive: true })
  const uri = JSON.stringify([pathToFileURL(home).href])
  const now = Date.now()
  const recentIso = new Date(now - 3600000).toISOString()
  const oldIso = new Date(now - 200 * 86400000).toISOString()
  const oldPlus10Iso = new Date(now - 200 * 86400000 + 10000).toISOString()
  createAntigravityDb(sourceHome, [
    { id: 'cli-notime', title: 'CLI No Time', updated: '', uris: uri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI' },
    { id: 'cli-undated-tail', title: 'CLI Undated Tail', updated: recentIso, uris: uri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI' },
    { id: 'arch-old-deferred', title: 'Old Deferred', updated: '', uris: uri },
    { id: 'arch-recent-deferred', title: 'Recent Deferred', updated: '', lastUser: '2020-01-01 00:00:00+00:00', uris: uri },
    { id: 'arch-recent', title: 'Recent Archive', updated: recentIso, uris: uri },
    { id: 'arch-old', title: 'Old Archive', updated: recentIso, uris: uri }
  ], [
    { id: 'arch-old-deferred', archived: 1 },
    { id: 'arch-recent-deferred', archived: 1 },
    { id: 'arch-recent', archived: 1 },
    { id: 'arch-old', archived: 1 }
  ])
  writeAntigravityTranscript(sourceHome, 'cli-notime', [
    { step_index: 0, type: 'USER_INPUT', content: 'undated' }
  ])
  writeAntigravityTranscript(sourceHome, 'cli-undated-tail', [
    { step_index: 0, type: 'USER_INPUT', created_at: oldIso, content: 'old question' },
    { step_index: 1, type: 'PLANNER_RESPONSE', created_at: oldPlus10Iso, content: 'old answer' },
    { step_index: 2, type: 'USER_INPUT', content: 'recent undated follow-up' }
  ])
  writeAntigravityTranscript(sourceHome, 'arch-old-deferred', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2020-01-01T00:00:00Z', content: 'ancient' }
  ])
  writeAntigravityTranscript(sourceHome, 'arch-recent-deferred', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2020-01-01T00:00:00Z', content: 'old prompt' },
    { step_index: 1, type: 'PLANNER_RESPONSE', created_at: recentIso, content: 'recent reply' }
  ])
  writeAntigravityTranscript(sourceHome, 'arch-recent', [
    { step_index: 0, type: 'USER_INPUT', created_at: recentIso, content: 'recent' }
  ])
  writeAntigravityTranscript(sourceHome, 'arch-old', [
    { step_index: 0, type: 'USER_INPUT', created_at: oldIso, content: 'old' }
  ])
  const { totals } = await antigravity(sourceHome, rows => migrate(rows, {
    home, apply: true, cutoff: Date.parse('2025-01-01T00:00:00Z'),
    settleMonths: 3, cliSettleHours: 1, cliArchiveMonths: 1
  }))
  assert.equal(totals.imported, 5)
  assert.equal(totals.settled, 2)
  assert.equal(totals.archived, 1)
  const get = db.prepare('SELECT archived_at, settled_at, created_at, latest_user_message_at FROM projection_threads WHERE thread_id = ?')
  const cliRow = get.get('cli-notime')
  assert.equal(cliRow.archived_at, null)
  assert.equal(cliRow.settled_at, null)
  assert.equal(cliRow.latest_user_message_at, cliRow.created_at)
  assert.notEqual(cliRow.latest_user_message_at, new Date(0).toISOString())
  const tailRow = get.get('cli-undated-tail')
  assert.equal(tailRow.archived_at, null)
  assert.equal(tailRow.settled_at, null)
  assert.equal(tailRow.latest_user_message_at, oldPlus10Iso)
  const storedTail = db.prepare("SELECT created_at FROM projection_thread_messages WHERE thread_id = 'cli-undated-tail' ORDER BY message_id DESC LIMIT 1").get()
  assert.equal(storedTail.created_at, oldPlus10Iso)
  assert.equal(get.get('arch-old-deferred'), undefined)
  assert.equal(get.get('arch-recent-deferred').settled_at, recentIso)
  assert.equal(get.get('arch-recent').settled_at, recentIso)
  assert.equal(get.get('arch-old').archived_at, recentIso)
})

test('CLI dispatches antigravity with ANTIGRAVITY_HOME and rejects unknown sources', t => {
  const { home } = fixture(t)
  const sourceHome = join(home, 'ag')
  mkdirSync(sourceHome)
  createAntigravityDb(sourceHome, [
    { id: 'cli-e2e', title: 'CLI E2E', updated: '2026-12-20 10:00:00+00:00', uris: JSON.stringify([pathToFileURL(home).href]) }
  ])
  writeAntigravityTranscript(sourceHome, 'cli-e2e', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:00:00Z', content: 'hello' }
  ])
  const cliPath = resolve(import.meta.dirname, '../src/cli.js')
  const output = execFileSync(process.execPath, [cliPath, 'antigravity', '--list', '--t3-home', home], {
    encoding: 'utf8',
    env: { ...process.env, ANTIGRAVITY_HOME: sourceHome }
  })
  assert.match(output, /1 .*history-test-/)
  assert.match(output, /imported:\s*1/)
  assert.throws(
    () => execFileSync(process.execPath, [cliPath, 'unknown'], { encoding: 'utf8', stdio: 'pipe' }),
    /Expected codex, claude, or antigravity/
  )
})

test('Antigravity prefers files in the source directory and falls back to the sibling app_data_dir profile', async t => {
  const { home } = fixture(t)
  const mainHome = join(home, 'antigravity')
  const backupHome = join(home, 'antigravity.bak')
  const cliHome = join(home, 'antigravity-cli')
  mkdirSync(join(mainHome, 'annotations'), { recursive: true })
  mkdirSync(join(cliHome, 'annotations'), { recursive: true })
  mkdirSync(backupHome, { recursive: true })
  const uri = JSON.stringify([pathToFileURL(home).href])
  createAntigravityDb(backupHome, [
    {
      id: 'main-conv', title: 'Backup Title', updated: '2026-12-20 09:00:00+00:00',
      uris: uri, appDataDir: 'antigravity'
    },
    {
      id: 'sibling-cli', title: 'CLI Summary', updated: '2026-12-20 10:00:00+00:00',
      uris: uri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI', appDataDir: 'antigravity-cli'
    },
    {
      id: 'standalone-copy', title: 'Standalone', updated: '2026-12-20 11:00:00+00:00',
      uris: uri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI', appDataDir: 'missing-sibling'
    }
  ])
  writeFileSync(join(mainHome, 'annotations/main-conv.pbtxt'), 'title:"Live Title" archived:true')
  writeAntigravityTranscript(mainHome, 'main-conv', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:00:00Z', content: 'from live main' }
  ])
  writeAntigravityTranscript(backupHome, 'main-conv', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T08:59:00Z', content: 'from backup copy' }
  ])
  writeFileSync(join(cliHome, 'annotations/sibling-cli.pbtxt'), 'title:"CLI Override" archived:true')
  writeAntigravityTranscript(cliHome, 'sibling-cli', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T09:59:00Z', content: 'from sibling cli' }
  ])
  writeAntigravityTranscript(backupHome, 'standalone-copy', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:59:00Z', content: 'from backup fallback' }
  ])
  const rows = await antigravity(backupHome, sessions => Array.from(sessions))
  const byId = new Map(rows.map(r => [r.id, r]))
  assert.equal(byId.get('main-conv').title, 'Backup Title')
  assert.deepEqual((await byId.get('main-conv').messages()).map(m => m.text), ['from backup copy'])
  assert.equal(byId.get('main-conv').archived, null)
  assert.equal(byId.get('sibling-cli').title, 'CLI Override')
  assert.equal(byId.get('sibling-cli').cli, true)
  assert.deepEqual((await byId.get('sibling-cli').messages()).map(m => m.text), ['from sibling cli'])
  assert.equal(byId.get('sibling-cli').archived, Date.parse('2026-12-20T10:00:00Z'))
  assert.deepEqual((await byId.get('standalone-copy').messages()).map(m => m.text), ['from backup fallback'])
  const partialHome = join(home, 'antigravity.partial')
  mkdirSync(join(partialHome, 'annotations'), { recursive: true })
  createAntigravityDb(partialHome, [
    { id: 'main-conv', title: 'Partial Summary', updated: '2026-12-20 09:00:00+00:00', uris: uri, appDataDir: 'antigravity' },
    { id: 'sibling-cli', title: 'CLI Summary', updated: '2026-12-20 10:00:00+00:00', uris: uri, source: 'CORTEX_TRAJECTORY_SOURCE_CLI', appDataDir: 'antigravity-cli' }
  ])
  writeFileSync(join(partialHome, 'annotations/main-conv.pbtxt'), 'title:"Partial Title" archived:false')
  const partialRows = await antigravity(partialHome, sessions => Array.from(sessions))
  const partialById = new Map(partialRows.map(r => [r.id, r]))
  assert.equal(partialById.get('main-conv').title, 'Partial Title')
  assert.deepEqual((await partialById.get('main-conv').messages()).map(m => m.text), ['from live main'])
  assert.deepEqual((await partialById.get('sibling-cli').messages()).map(m => m.text), ['from sibling cli'])
})

test('Antigravity keeps text after a metadata tag that is part of the prompt', async t => {
  const { home } = fixture(t)
  const prompt = 'Explain\n<ADDITIONAL_METADATA>example</ADDITIONAL_METADATA>\nand its fields'
  writeAntigravityTranscript(home, 'quoted', [
    { type: 'USER_INPUT', content: prompt + '\n<ADDITIONAL_METADATA>\nlocal time\n</ADDITIONAL_METADATA>' }
  ])
  const { messages } = await readAntigravityTranscript(join(home, 'brain/quoted/.system_generated/logs/transcript_full.jsonl'))
  assert.deepEqual(messages.map(m => m.text), [prompt])
})

test('Antigravity reads a timestamp without an offset as UTC', async t => {
  const { home } = fixture(t)
  const zone = process.env.TZ
  t.after(() => { if (zone === undefined) delete process.env.TZ; else process.env.TZ = zone })
  process.env.TZ = 'Asia/Tokyo'
  writeAntigravityTranscript(home, 'utc', [
    { type: 'USER_INPUT', created_at: '2026-12-20T10:00:00', content: 'no offset' }
  ])
  const { firstTime } = await readAntigravityTranscript(join(home, 'brain/utc/.system_generated/logs/transcript_full.jsonl'))
  assert.equal(firstTime, Date.parse('2026-12-20T10:00:00Z'))
})

test('Antigravity applies the UTC offset of a timestamp', async t => {
  const { home } = fixture(t)
  writeAntigravityTranscript(home, 'offsets', [
    { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T12:00:00.123456+02:00', content: 'plus' },
    { step_index: 1, type: 'USER_INPUT', created_at: '2026-12-20T04:30:00-05:30', content: 'minus' }
  ])
  const offsets = await readAntigravityTranscript(join(home, 'brain/offsets/.system_generated/logs/transcript_full.jsonl'))
  assert.deepEqual(offsets.messages.map(m => m.time), [
    Date.parse('2026-12-20T10:00:00.123Z'),
    Date.parse('2026-12-20T10:00:00Z')
  ])
})

test('migrate lazily skips reading transcripts for filtered, pre-cutoff, and existing threads', async t => {
  const { home, db } = fixture(t)
  const sourceHome = join(home, 'ag')
  const projectA = join(home, 'proj-a')
  const projectB = join(home, 'proj-b')
  mkdirSync(join(sourceHome, 'annotations'), { recursive: true })
  mkdirSync(projectA)
  mkdirSync(projectB)
  const uriA = JSON.stringify([pathToFileURL(projectA).href])
  const uriB = JSON.stringify([pathToFileURL(projectB).href])
  createAntigravityDb(sourceHome, [
    { id: 'keep', title: 'Keep', updated: '2026-12-20 10:00:00+00:00', uris: uriA },
    { id: 'other-project', title: 'Other', updated: '2026-12-20 10:00:00+00:00', uris: uriB },
    { id: 'old-archived', title: 'Old', updated: '2026-12-20 10:00:00+00:00', uris: uriA }
  ])
  writeFileSync(join(sourceHome, 'annotations/old-archived.pbtxt'), 'archived:true archival_status_timestamp:{seconds:1577836800}')
  writeAntigravityTranscript(sourceHome, 'keep', [{ step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:00:00Z', content: 'ok' }])
  writeAntigravityTranscript(sourceHome, 'other-project', ['{broken-json'])
  writeAntigravityTranscript(sourceHome, 'old-archived', ['{broken-json'])
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  const first = await antigravity(sourceHome, rows => migrate(rows, {
    home, apply: true, project: projectA, cutoff: Date.parse('2025-01-01T00:00:00Z')
  }))
  assert.equal(first.totals.imported, 1)
  assert.equal(first.totals.empty, 0)
  assert.deepEqual(stderr, ['Backup: ' + first.snapshot])
  stderr.length = 0
  writeAntigravityTranscript(sourceHome, 'keep', ['{broken-json'])
  const replay = await antigravity(sourceHome, rows => migrate(rows, {
    home, apply: false, project: projectA, cutoff: Date.parse('2025-01-01T00:00:00Z')
  }))
  assert.equal(replay.totals.existing, 1)
  assert.equal(replay.totals.empty, 0)
  assert.deepEqual(stderr, [])
  assert.equal(db.prepare('SELECT count(*) AS n FROM projection_threads').get().n, 1)
})

test('Antigravity rejects traversal app_data_dir and handles legacy DB without app_data_dir or incompatible FTS', async t => {
  const { home } = fixture(t)
  const parent = join(home, 'profiles')
  const sourceHome = join(parent, 'ag')
  const escapeDir = join(home, 'escape')
  mkdirSync(sourceHome, { recursive: true })
  mkdirSync(join(escapeDir, 'annotations'), { recursive: true })
  const uri = JSON.stringify([pathToFileURL(home).href])
  createAntigravityDb(sourceHome, [
    { id: 'trav-1', title: 'Safe', updated: '2026-12-20 10:00:00+00:00', uris: uri, appDataDir: '../escape' },
    { id: 'trav-2', title: 'DotDot', updated: '2026-12-20 10:01:00+00:00', uris: uri, appDataDir: '..' }
  ])
  writeFileSync(join(escapeDir, 'annotations/trav-1.pbtxt'), 'title:"Escaped"')
  writeAntigravityTranscript(escapeDir, 'trav-1', [{ step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:00:00Z', content: 'escaped' }])
  const travRows = await antigravity(sourceHome, sessions => Array.from(sessions))
  assert.equal(travRows[0].title, 'Safe')
  await assert.rejects(travRows[0].messages(), /no transcript file/)
  await assert.rejects(travRows[1].messages(), /no transcript file/)

  const legacyHome = join(home, 'legacy-ag')
  mkdirSync(legacyHome, { recursive: true })
  const db = new DatabaseSync(join(legacyHome, 'conversation_summaries.db'))
  db.exec(`
    CREATE TABLE conversation_summaries(
      conversation_id TEXT PRIMARY KEY,
      title TEXT NOT NULL DEFAULT '',
      last_modified_time TEXT NOT NULL DEFAULT '',
      workspace_uris TEXT NOT NULL DEFAULT '',
      source TEXT NOT NULL DEFAULT '',
      project_id TEXT NOT NULL DEFAULT '',
      parent_conversation_id TEXT NOT NULL DEFAULT '',
      nesting_depth INTEGER NOT NULL DEFAULT 0,
      last_user_input_time TEXT NOT NULL DEFAULT ''
    );
    INSERT INTO conversation_summaries VALUES ('old-1', 'Legacy', '2026-12-20 10:00:00+00:00', '${uri}', '', '', '', 0, '');
    CREATE TABLE conversations_fts(conversation_id TEXT);
  `)
  db.close()
  writeAntigravityTranscript(legacyHome, 'old-1', [{ step_index: 0, type: 'USER_INPUT', created_at: '2026-12-20T10:00:00Z', content: 'legacy ok' }])
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  const legacyRows = await antigravity(legacyHome, sessions => Array.from(sessions))
  assert.equal(legacyRows.length, 1)
  assert.equal(legacyRows[0].title, 'Legacy')
  assert.deepEqual((await legacyRows[0].messages()).map(m => m.text), ['legacy ok'])
  assert.match(stderr[0], /^Skipping Antigravity FTS archive index:/)
})

test('a local copy of one Antigravity CLI conversation does not hide the others', async t => {
  const { home } = fixture(t)
  const mainHome = join(home, 'antigravity')
  mkdirSync(join(mainHome, 'brain/local'), { recursive: true })
  createAntigravityDb(mainHome, [
    { id: 'local', appDataDir: 'antigravity-cli' },
    { id: 'remote', appDataDir: 'antigravity-cli' }
  ])
  for (const id of ['local', 'remote']) {
    writeAntigravityTranscript(join(home, 'antigravity-cli'), id, [{ type: 'USER_INPUT', content: id }])
  }
  const rows = await antigravity(mainHome, sessions => sessions)
  const texts = await Promise.all(rows.map(async row => (await row.messages()).map(m => m.text)))
  assert.deepEqual(texts, [['local'], ['remote']])
})

test('Antigravity excludes conversations marked non_top_level', async t => {
  const { home } = fixture(t)
  createAntigravityDb(home, [{ id: 'listed' }, { id: 'side-question' }])
  const db = new DatabaseSync(join(home, 'conversation_summaries.db'))
  db.exec(`ALTER TABLE conversation_summaries ADD COLUMN non_top_level NUMERIC NOT NULL DEFAULT 0;
    UPDATE conversation_summaries SET non_top_level = 1 WHERE conversation_id = 'side-question'`)
  db.close()
  assert.deepEqual(await antigravity(home, rows => rows.map(row => row.id)), ['listed'])
})

for (const [name, read, file] of [
  ['Antigravity', antigravity, 'conversation_summaries.db'],
  ['Codex', codex, 'state_5.sqlite'],
  ['Claude', claude, 'projects']
]) {
  test(`${name} names a missing source profile and the option that changes it`, async t => {
    const { home } = fixture(t)
    await assert.rejects(read(home, rows => rows), error => {
      assert.ok(error.message.startsWith(`Missing ${join(home, file)}. `), error.message)
      assert.match(error.message, /--source-home/)
      return true
    })
  })
}

test('Codex names a missing history database', async t => {
  const { home } = fixture(t)
  new DatabaseSync(join(home, 'state_5.sqlite')).close()
  await assert.rejects(codex(home, rows => rows), /Missing .*thread_history_1\.sqlite\. .*--source-home/)
})

test('Claude reports an unreadable log as skipped and not as empty', async t => {
  const { home } = fixture(t)
  const folder = join(home, 'projects/example')
  mkdirSync(folder, { recursive: true })
  const malformed = '12345678-1234-1234-1234-123456789012'
  writeFileSync(join(folder, malformed + '.jsonl'), '{not-json')
  const undated = '32345678-1234-1234-1234-123456789012'
  writeFileSync(join(folder, undated + '.jsonl'), '{"type":"user","message":{"content":"question"}}')
  writeFileSync(join(folder, '22345678-1234-1234-1234-123456789012.jsonl'), '{"type":"summary"}')
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  assert.deepEqual(await claude(home, rows => Array.from(rows)), [])
  assert.deepEqual(stderr.sort(), [
    'Claude files skipped as unreadable: 2',
    'Claude files with no conversation text: 1',
    `Skipping session ${malformed}: ${join(folder, malformed + '.jsonl')}:1 is not a JSON object`,
    `Skipping session ${undated}: ${join(folder, undated + '.jsonl')}:1 has no valid timestamp`
  ])
})

test('an unresolved workspace names the session and the --map that resolves it', async t => {
  const { home, session } = fixture(t)
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  const gone = '/gone/.codex/worktrees/1/repo'
  await migrate([
    { ...session, id: 'by-path', cwd: gone },
    { ...session, id: 'by-project', cwd: undefined, mapKeys: ['outside-of-project'] },
    { ...session, id: 'by-nothing', cwd: undefined }
  ], { home })
  assert.deepEqual(stderr, [
    `Unresolved workspace: ${gone} (session by-path). To import it, add --map "${gone}=PATH"`,
    'Unresolved workspace: outside-of-project (session by-project). To import it, add --map "outside-of-project=PATH"',
    'Unresolved workspace: none recorded (session by-nothing)'
  ])
})

test('a session without a recorded model gets the T3 Code default for its provider', async t => {
  const { home, session, db } = fixture(t)
  await migrate([
    { ...session, id: 'antigravity', provider: 'antigravity' },
    { ...session, id: 'claude', provider: 'claudeAgent' },
    { ...session, id: 'claude-named', provider: 'claudeAgent', model: 'claude-haiku-5-5' },
    { ...session, id: 'codex', provider: 'codex' }
  ], { home, apply: true })
  const rows = db.prepare('SELECT thread_id, model_selection_json AS model FROM projection_threads ORDER BY thread_id').all()
  assert.deepEqual(rows.map(row => [row.thread_id, JSON.parse(row.model)]), [
    ['antigravity', { instanceId: 'antigravity', model: 'antigravity-default' }],
    ['claude', { instanceId: 'claudeAgent', model: 'claude-opus-5-5' }],
    ['claude-named', { instanceId: 'claudeAgent', model: 'claude-haiku-5-5' }],
    ['codex', null]
  ])
})

const WINTER = Date.parse('2026-12-28T10:00:00Z')
const SUMMER = Date.parse('2026-07-15T12:00:00Z')
const fixedTime = (timeOfDay, weekdays) => ({ type: 'fixed_time', timeOfDay, ...(weekdays ? { weekdays } : {}) })
const interval = everyMs => ({ type: 'interval', everyMs })

for (const [spec, schedule, { now = WINTER, timeZone = 'UTC' } = {}] of [
  ['CRON_TZ=Europe/Moscow 0 10 * * *', fixedTime('10:00'), { timeZone: 'Europe/Moscow' }],
  ['CRON_TZ=Europe/Moscow 0 13 * * 1-5', fixedTime('13:00', [1, 2, 3, 4, 5]), { timeZone: 'Europe/Moscow' }],
  ['CRON_TZ=UTC 0 9 * * *', fixedTime('12:00'), { timeZone: 'Europe/Moscow' }],
  ['CRON_TZ=America/New_York 0 9 * * *', fixedTime('09:00'), { timeZone: 'America/Toronto' }],
  ['CRON_TZ=Asia/Tokyo 0 2 * * 1', fixedTime('17:00', [0])],
  ['CRON_TZ=Asia/Tokyo @daily', fixedTime('15:00')],
  ['CRON_TZ=Asia/Tokyo @weekly', fixedTime('15:00', [6])],
  ['TZ=UTC 30 9 * * MON,WED,FRI', fixedTime('09:30', [1, 3, 5])],
  ['0 8 * * 5-1', fixedTime('08:00', [0, 1, 5, 6])],
  ['0 8 * * 5-7', fixedTime('08:00', [0, 5, 6])],
  ['0 8 * * 7-2', fixedTime('08:00', [0, 1, 2])],
  ['0 8 * * 0-7', fixedTime('08:00')],
  ['0 8 * * 7', fixedTime('08:00', [0])],
  ['0 8 * * 7-7', fixedTime('08:00', [0])],
  ['0 8 * * 7-7/2', fixedTime('08:00', [0])],
  ['0 8 * * 7-0', fixedTime('08:00', [0])],
  ['0 8 * * 0-0', fixedTime('08:00', [0])],
  ['0 8 * * */2', fixedTime('08:00', [0, 2, 4, 6])],
  ['0 8 * * 1/2', fixedTime('08:00', [1, 3, 5])],
  ['15 6 * * 1-5/2', fixedTime('06:15', [1, 3, 5])],
  ['@daily', fixedTime('00:00')],
  ['@midnight', fixedTime('00:00')],
  ['@weekly', fixedTime('00:00', [0])],
  ['@every 60s', interval(60000)],
  ['@every 1h30m', interval(5400000)],
  ['CRON_TZ=America/New_York @every 90m', interval(5400000)],
  ['* * * * *', interval(60000)],
  ['*/1 * * * *', interval(60000)]
]) {
  test(`cron "${spec}" converts for a host in ${timeZone} without a note`, () => {
    assert.deepEqual(parseAntigravitySchedule(spec, { now, timeZone }), { schedule })
  })
}

for (const [spec, everyMs, period] of [
  ['@hourly', 3600000, '1-hour'],
  ['*/15 * * * *', 900000, '15-minute'],
  ['0 * * * *', 3600000, '1-hour'],
  ['0 */1 * * *', 3600000, '1-hour'],
  ['30 */4 * * *', 14400000, '4-hour'],
  ['CRON_TZ=Asia/Kolkata 45 * * * *', 3600000, '1-hour']
]) {
  test(`cron "${spec}" converts to an interval with a note about the lost clock times`, () => {
    assert.deepEqual(parseAntigravitySchedule(spec, { now: WINTER, timeZone: 'UTC' }), {
      schedule: interval(everyMs),
      note: `T3 Code keeps only the ${period} period of "${spec.replace(/^CRON_TZ=\S+ /, '')}" and counts it from the `
        + 'import or from the moment you enable the task, not from the clock'
    })
  })
}

for (const [spec, schedule, start, shift, { now = WINTER, timeZone = 'UTC' } = {}] of [
  ['CRON_TZ=America/New_York 0 9 * * *', fixedTime('14:00'), '09:00 America/New_York', 60],
  ['CRON_TZ=America/New_York 0 9 * * *', fixedTime('13:00'), '09:00 America/New_York', 60, { now: SUMMER }],
  // 22:00 on Monday in Los Angeles is 06:00 on Tuesday in UTC.
  ['CRON_TZ=America/Los_Angeles 0 22 * * 1-5', fixedTime('06:00', [2, 3, 4, 5, 6]), '22:00 America/Los_Angeles', 60],
  // The two zones change their clocks on different dates, a week apart in autumn.
  ['CRON_TZ=America/New_York 5 9 * * *', fixedTime('15:05'), '09:05 America/New_York', 60, { timeZone: 'Europe/Berlin' }],
  ['CRON_TZ=UTC 0 9 * * *', fixedTime('20:00'), '09:00 UTC', 30, { timeZone: 'Australia/Lord_Howe' }],
  ['CRON_TZ=America/New_York @daily', fixedTime('05:00'), '00:00 America/New_York', 60],
  ['CRON_TZ=America/New_York @weekly', fixedTime('05:00', [0]), '00:00 America/New_York', 60]
]) {
  test(`cron "${spec}" from ${new Date(now).toISOString()} for a host in ${timeZone} has a note about the shift`, () => {
    assert.deepEqual(parseAntigravitySchedule(spec, { now, timeZone }), {
      schedule,
      note: `${start} is stored as ${schedule.timeOfDay} local time (${timeZone}). The difference between the two time `
        + `zones changes during the year, so the task runs up to ${shift} minutes off for part of it`
    })
  })
}

for (const spec of [
  '',
  'CRON_TZ=Not/A_Zone 0 9 * * *',
  '@monthly',
  '@yearly',
  '@every1h',
  '@every 59s',
  '@every 2400000000h',
  '0 9 1 * *',
  '0 9 * 1 *',
  '0 9,17 * * *',
  '*/7 * * * *',
  '*/60 * * * *',
  '0 */5 * * *',
  '0 */24 * * *',
  '0 24 * * *',
  '60 9 * * *',
  '0 9 * * 8',
  '0 9 * * 1-5/0',
  '0 9 * * constructor',
  '0 9 * * __proto__',
  '0 9 * * * *'
]) {
  test(`cron "${spec}" is unsupported`, () => {
    assert.equal(parseAntigravitySchedule(spec, { now: WINTER, timeZone: 'UTC' }), null)
  })
}

function nextRunIn(TZ, schedule, now) {
  const script = `
    import { computeNextRunAt } from ${JSON.stringify(pathToFileURL(resolve(import.meta.dirname, '../src/t3.js')).href)}
    process.stdout.write(String(computeNextRunAt(...JSON.parse(process.argv[1]))))`
  return execFileSync(process.execPath, ['--input-type=module', '-e', script, JSON.stringify([schedule, Date.parse(now)])],
    { encoding: 'utf8', env: { ...process.env, TZ } })
}

// 2026-12-28 is a Monday.
for (const [name, TZ, schedule, now, expected] of [
  ['an interval counts from now', 'UTC', interval(60000), '2026-12-28T10:00:00Z', '2026-12-28T10:01:00.000Z'],
  ['an interval under a minute is invalid', 'UTC', interval(59999), '2026-12-28T10:00:00Z', 'null'],
  ['hour 24 is invalid', 'UTC', fixedTime('24:00'), '2026-12-28T10:00:00Z', 'null'],
  ['minute 60 is invalid', 'UTC', fixedTime('10:60'), '2026-12-28T10:00:00Z', 'null'],
  ['a later time runs today', 'UTC', fixedTime('13:00'), '2026-12-28T10:00:00Z', '2026-12-28T13:00:00.000Z'],
  ['the present time runs tomorrow', 'UTC', fixedTime('10:00'), '2026-12-28T10:00:00Z', '2026-12-29T10:00:00.000Z'],
  ['a weekday schedule skips the weekend', 'UTC', fixedTime('13:00', [1, 2, 3, 4, 5]), '2027-01-01T14:00:00Z', '2027-01-04T13:00:00.000Z'],
  ['the time of day is local', 'Europe/Moscow', fixedTime('13:00'), '2026-12-28T09:30:00Z', '2026-12-28T10:00:00.000Z'],
  ['a time skipped in spring moves forward', 'America/New_York', fixedTime('02:30'), '2026-03-08T06:00:00Z', '2026-03-08T07:30:00.000Z'],
  ['a midnight skipped in spring keeps its weekday', 'America/Havana', fixedTime('00:30', [0]), '2026-03-08T04:00:00Z', '2026-03-08T05:30:00.000Z'],
  ['a time repeated in autumn runs at the first one', 'Europe/Berlin', fixedTime('02:30'), '2026-10-25T00:15:00Z', '2026-10-25T00:30:00.000Z'],
  ['a time repeated in autumn runs at the first one', 'America/New_York', fixedTime('01:30'), '2026-11-01T05:15:00Z', '2026-11-01T05:30:00.000Z']
]) {
  test(`computeNextRunAt in ${TZ}: ${name}`, () => assert.equal(nextRunIn(TZ, schedule, now), expected))
}

/** Writes an Antigravity profile with its sibling config directory and returns the path of the profile. */
function automationSource(home, { config = {}, projects = {}, sidecars = {}, conversations = [], profile = 'antigravity' }) {
  const source = join(home, 'gemini', profile)
  const configDir = join(home, 'gemini', 'config')
  mkdirSync(source, { recursive: true })
  mkdirSync(join(configDir, 'projects'), { recursive: true })
  writeFileSync(join(configDir, 'config.json'), JSON.stringify({ sidecars: config }))
  for (const [id, project] of Object.entries(projects)) {
    writeFileSync(join(configDir, 'projects', id + '.json'), JSON.stringify({ id, ...project }))
  }
  for (const [id, sidecar] of Object.entries(sidecars)) {
    mkdirSync(join(configDir, 'sidecars', id), { recursive: true })
    writeFileSync(join(configDir, 'sidecars', id, 'sidecar.json'), JSON.stringify(sidecar))
  }
  createAntigravityDb(source, conversations.map(c => ({ updated: '2026-12-28 07:00:00+00:00', ...c })))
  for (const { id } of conversations) {
    writeAntigravityTranscript(source, id, [{ type: 'USER_INPUT', created_at: '2026-12-28T07:00:00Z', content: 'Run' }])
  }
  return source
}

const scheduleArgs = (spec = '0 9 * * *') => [spec, 'agentapi', 'new-conversation', '--', 'Go']
const scheduleSidecar = (fields = {}) => ({ builtin: 'schedule', args: scheduleArgs(), ...fields })

function runCli(args, env = {}) {
  return execFileSync(process.execPath, [resolve(import.meta.dirname, '../src/cli.js'), ...args],
    { encoding: 'utf8', stdio: 'pipe', env: { ...process.env, ...env } })
}

test('the CLI converts a schedule to the time zone of the host', t => {
  const { home, db } = fixture(t)
  const source = automationSource(home, {
    config: { job: { enabled: true } },
    sidecars: { job: scheduleSidecar({ args: scheduleArgs('CRON_TZ=Asia/Tokyo 0 9 * * *') }) }
  })
  runCli(['antigravity', '--apply', '--enable-tasks', '--source-home', source, '--t3-home', home, '--map', `job=${home}`],
    { TZ: 'Asia/Kolkata' })
  const task = db.prepare('SELECT schedule_json, next_run_at FROM scheduled_tasks').get()
  assert.deepEqual(JSON.parse(task.schedule_json), fixedTime('05:30'))
  assert.match(task.next_run_at, /T00:00:00\.000Z$/, 'next_run_at at 05:30 in Asia/Kolkata')
})

test('Antigravity imports scheduled automations with mapping, disabled default, --enable-tasks, and idempotent replay', async t => {
  const { home, db } = fixture(t)
  const root = join(home, 'gemini')
  const sourceHome = join(root, 'antigravity')
  const configDir = join(root, 'config')
  const wsProj = join(home, 'ws-proj')
  const permProj = join(home, 'perm-proj')
  const autoProj = join(home, 'auto-proj')
  const specificProj = join(home, 'specific-proj')
  const idMappedProj = join(home, 'id-mapped-proj')
  mkdirSync(sourceHome, { recursive: true })
  mkdirSync(join(configDir, 'projects'), { recursive: true })
  for (const dir of [wsProj, permProj, autoProj, specificProj, idMappedProj]) mkdirSync(dir)

  const writeSidecar = (id, spec) => {
    const dir = join(configDir, 'sidecars', id)
    mkdirSync(dir, { recursive: true })
    writeFileSync(join(dir, 'sidecar.json'), JSON.stringify(spec))
  }

  writeFileSync(join(configDir, 'config.json'), JSON.stringify({
    sidecars: {
      'daily-apm': { enabled: true, projectId: 'proj-apm' },
      'repo-check': { enabled: true, projectId: 'proj-repo' },
      'perm-wins': { enabled: false, projectId: 'proj-perm' },
      'paused-job': { enabled: false, projectId: 'proj-paused' },
      'config-only-link': { enabled: false, projectId: 'proj-config-only' }
    }
  }))
  writeFileSync(join(configDir, 'projects/proj-apm.json'), JSON.stringify({
    id: 'proj-apm', name: 'daily-apm', projectResources: {}, sidecar: { sidecarId: 'daily-apm' }
  }))
  writeFileSync(join(configDir, 'projects/proj-repo.json'), JSON.stringify({
    id: 'proj-repo', name: 'repo-check',
    projectResources: { resources: [{ folderUri: pathToFileURL(wsProj).href }] },
    sidecar: { sidecarId: 'repo-check' }
  }))
  writeFileSync(join(configDir, 'projects/proj-perm.json'), JSON.stringify({
    id: 'proj-perm', name: 'perm-wins',
    projectResources: { resources: [{ folderUri: pathToFileURL(wsProj).href }] },
    sidecar: { sidecarId: 'perm-wins' }
  }))
  writeFileSync(join(configDir, 'projects/proj-paused.json'), JSON.stringify({
    id: 'proj-paused', name: 'paused-job', projectResources: {}, sidecar: { sidecarId: 'paused-job' }
  }))
  writeFileSync(join(configDir, 'projects/proj-daemon.json'), JSON.stringify({
    id: 'proj-daemon', name: 'daemon-ignored', projectResources: {}, sidecar: { sidecarId: 'daemon-ignored' }
  }))

  writeSidecar('daily-apm', {
    builtin: 'schedule',
    display_name: 'Daily APM Update',
    args: ['0 10 * * 1-5', 'agentapi', 'new-conversation', '--model=flash', '--', 'Update global APM packages.']
  })
  writeSidecar('repo-check', {
    builtin: 'schedule',
    display_name: 'Repo PR Check',
    args: ['0 */2 * * *', '--reuse-conversation', 'agentapi', 'new-conversation', '--model', 'gemini-4-neon', '--', 'Check open PRs.']
  })
  writeSidecar('perm-wins', {
    builtin: 'schedule',
    display_name: 'Perm Workspace Wins',
    args: ['0 12 * * *', 'agentapi', 'new-conversation', '--model=pro', '--', 'Check workspace.'],
    agent_permissions: { workspace_uris: [pathToFileURL(permProj).href] }
  })
  writeSidecar('paused-job', {
    builtin: 'schedule',
    args: ['@hourly', 'agentapi', 'new-conversation', '--', 'Run hourly check.']
  })
  writeSidecar('config-only-link', {
    builtin: 'schedule',
    args: ['@daily', 'agentapi', 'new-conversation', '--model', 'flash_lite', '--', 'Run config-only linked task.']
  })
  writeSidecar('daemon-ignored', { builtin: 'daemon', args: ['node', 'server.js'] })
  writeSidecar('custom-gate', { builtin: 'schedule', args: ['0 9 * * *', '/usr/local/bin/gate.sh'] })
  writeSidecar('bad-flags', {
    builtin: 'schedule',
    args: ['0 9 * * *', 'agentapi', 'new-conversation', '--model', '--', 'Dangling model flag.']
  })
  writeSidecar('monthly-unsupported', {
    builtin: 'schedule',
    args: ['0 9 1 * *', 'agentapi', 'new-conversation', '--', 'Monthly report.']
  })

  createAntigravityDb(sourceHome, [
    { id: 'apm-run-1', title: 'APM Run', updated: '2026-12-28 07:00:00+00:00', uris: '', projectId: 'proj-apm' },
    { id: 'paused-run-1', title: 'Paused Run', updated: '2026-12-28 07:01:00+00:00', uris: '', projectId: 'proj-paused' },
    { id: 'config-only-run-1', title: 'Config Link Run', updated: '2026-12-28 07:02:00+00:00', uris: '', projectId: 'proj-config-only' },
    { id: 'repo-run-1', title: 'Repo Run', updated: '2026-12-28 07:03:00+00:00', uris: '', projectId: 'proj-repo' },
    { id: 'daemon-run-1', title: 'Daemon Run', updated: '2026-12-28 07:04:00+00:00', uris: '', projectId: 'proj-daemon' }
  ])
  for (const id of ['apm-run-1', 'paused-run-1', 'config-only-run-1', 'repo-run-1', 'daemon-run-1']) {
    writeAntigravityTranscript(sourceHome, id, [
      { step_index: 0, type: 'USER_INPUT', created_at: '2026-12-28T07:00:00Z', content: 'Run ' + id },
      { step_index: 1, type: 'PLANNER_RESPONSE', created_at: '2026-12-28T07:00:05Z', content: 'Done.' }
    ])
  }

  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))

  // Without --map, workspace-less tasks and conversations stay unresolved while workspace tasks and repo-run-1 resolve.
  const preview = await antigravity(sourceHome, (rows, tasks) => migrate(rows, { home, apply: false }, tasks))
  assert.equal(preview.totals.tasks, 2)
  assert.equal(preview.totals.unresolvedTasks, 3)
  assert.equal(preview.totals.imported, 1)
  assert.equal(preview.totals.unresolved, 4)
  assert.deepEqual(stderr, [
    'Skipping Antigravity scheduled task (--model has no model name): bad-flags',
    'Skipping Antigravity scheduled task (unsupported command): custom-gate',
    'Skipping Antigravity scheduled task (unsupported schedule): monthly-unsupported 0 9 1 * *',
    'Unresolved workspace: daily-apm (session apm-run-1). To import it, add --map "daily-apm=PATH" or --map "automations=PATH"',
    'Unresolved workspace: paused-job (session paused-run-1). To import it, add --map "paused-job=PATH" or --map "automations=PATH"',
    'Unresolved workspace: config-only-link (session config-only-run-1). To import it, add --map "config-only-link=PATH" or --map "automations=PATH"',
    'Unresolved workspace: daemon-ignored (session daemon-run-1). To import it, add --map "daemon-ignored=PATH"',
    'Unresolved workspace of scheduled task config-only-link: no local folder recorded. To import it, add --map "config-only-link=PATH" or --map "automations=PATH"',
    'Unresolved workspace of scheduled task daily-apm: no local folder recorded. To import it, add --map "daily-apm=PATH" or --map "automations=PATH"',
    'Unresolved workspace of scheduled task paused-job: no local folder recorded. To import it, add --map "paused-job=PATH" or --map "automations=PATH"',
    'Scheduled task repo-check: T3 Code keeps only the 2-hour period of "0 */2 * * *" and counts it from the import or from the moment you enable the task, not from the clock.'
  ])

  // Priority: --map <sidecar-id> and --map <projectId> beat --map automations; non-schedule daemon stays unresolved.
  stderr.length = 0
  const maps = new Map([['daily-apm', specificProj], ['proj-config-only', idMappedProj], ['automations', autoProj]])
  const applied = await antigravity(sourceHome, (rows, tasks) => migrate(rows, { home, apply: true, maps }, tasks))
  assert.equal(applied.totals.tasks, 5)
  assert.equal(applied.totals.unresolvedTasks, 0)
  assert.equal(applied.totals.imported, 4)
  assert.equal(applied.totals.unresolved, 1)
  assert.equal(applied.totals.newProjects, 5)
  assert.deepEqual(stderr, [
    'Skipping Antigravity scheduled task (--model has no model name): bad-flags',
    'Skipping Antigravity scheduled task (unsupported command): custom-gate',
    'Skipping Antigravity scheduled task (unsupported schedule): monthly-unsupported 0 9 1 * *',
    'Unresolved workspace: daemon-ignored (session daemon-run-1). To import it, add --map "daemon-ignored=PATH"',
    'Scheduled task paused-job: T3 Code keeps only the 1-hour period of "@hourly" and counts it from the import or from the moment you enable the task, not from the clock.',
    'Scheduled task repo-check: T3 Code keeps only the 2-hour period of "0 */2 * * *" and counts it from the import or from the moment you enable the task, not from the clock.',
    'Backup: ' + applied.snapshot
  ])

  const byId = new Map(db.prepare(`
    SELECT t.*, p.workspace_root
    FROM scheduled_tasks t
    JOIN projection_projects p ON p.project_id = t.project_id
  `).all().map(r => [r.task_id, r]))

  const apmTask = byId.get('antigravity-schedule:daily-apm')
  assert.equal(apmTask.title, 'Daily APM Update')
  assert.equal(apmTask.prompt, 'Update global APM packages.')
  assert.equal(apmTask.enabled, 0)
  assert.equal(apmTask.next_run_at, null)
  assert.equal(apmTask.thread_mode, 'new_thread')
  assert.equal(apmTask.runtime_mode, 'auto')
  assert.equal(apmTask.interaction_mode, 'default')
  assert.equal(apmTask.workspace_root, specificProj)
  assert.deepEqual(JSON.parse(apmTask.schedule_json), { type: 'fixed_time', timeOfDay: '10:00', weekdays: [1, 2, 3, 4, 5] })
  assert.deepEqual(JSON.parse(apmTask.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })
  assert.deepEqual(JSON.parse(apmTask.workspace_strategy_json), { type: 'root' })

  const repoTask = byId.get('antigravity-schedule:repo-check')
  assert.equal(repoTask.workspace_root, wsProj)
  assert.equal(repoTask.thread_mode, 'continue')
  assert.equal(repoTask.enabled, 0)
  assert.deepEqual(JSON.parse(repoTask.schedule_json), { type: 'interval', everyMs: 7200000 })
  assert.deepEqual(JSON.parse(repoTask.model_selection_json), { instanceId: 'antigravity', model: 'gemini-4-neon' })

  // agent_permissions.workspace_uris takes precedence over projects/<projectId>.json.
  const permTask = byId.get('antigravity-schedule:perm-wins')
  assert.equal(permTask.workspace_root, permProj)
  assert.deepEqual(JSON.parse(permTask.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })

  const pausedTask = byId.get('antigravity-schedule:paused-job')
  assert.equal(pausedTask.title, 'paused-job')
  assert.equal(pausedTask.workspace_root, autoProj)
  assert.equal(pausedTask.enabled, 0)
  assert.deepEqual(JSON.parse(pausedTask.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })

  const configOnlyTask = byId.get('antigravity-schedule:config-only-link')
  assert.equal(configOnlyTask.workspace_root, idMappedProj)
  assert.deepEqual(JSON.parse(configOnlyTask.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })

  const threadRoots = new Map(db.prepare(`
    SELECT t.thread_id, p.workspace_root FROM projection_threads t
    JOIN projection_projects p ON p.project_id = t.project_id
  `).all().map(r => [r.thread_id, r.workspace_root]))
  assert.equal(threadRoots.get('apm-run-1'), specificProj)
  assert.equal(threadRoots.get('paused-run-1'), autoProj)
  assert.equal(threadRoots.get('config-only-run-1'), idMappedProj)
  assert.equal(threadRoots.get('repo-run-1'), wsProj)
  assert.equal(threadRoots.get('daemon-run-1'), undefined)

  // Re-running skips existing tasks, writes no backup, and does not repeat the notes about them.
  stderr.length = 0
  const replay = await antigravity(sourceHome, (rows, tasks) => migrate(rows, { home, apply: true, maps }, tasks))
  assert.equal(replay.totals.tasks, 0)
  assert.equal(replay.totals.existingTasks, 5)
  assert.equal(replay.snapshot, undefined)
  assert.deepEqual(stderr.filter(line => line.startsWith('Scheduled task ')), [])

  // --enable-tasks enables only tasks enabled in config.json and populates deterministic next_run_at.
  db.exec('DELETE FROM scheduled_tasks')
  const before = Date.now()
  const enabledRun = await antigravity(sourceHome, (rows, tasks) => migrate(rows, {
    home, apply: true, maps, enableTasks: true
  }, tasks))
  const after = Date.now()
  assert.equal(enabledRun.totals.tasks, 5)
  const enabledRows = new Map(db.prepare('SELECT task_id, enabled, next_run_at FROM scheduled_tasks').all().map(r => [r.task_id, r]))
  const apmNext = enabledRows.get('antigravity-schedule:daily-apm').next_run_at
  const apmValid = new Set([
    computeNextRunAt({ type: 'fixed_time', timeOfDay: '10:00', weekdays: [1, 2, 3, 4, 5] }, before),
    computeNextRunAt({ type: 'fixed_time', timeOfDay: '10:00', weekdays: [1, 2, 3, 4, 5] }, after)
  ])
  assert.equal(enabledRows.get('antigravity-schedule:daily-apm').enabled, 1)
  assert.ok(apmValid.has(apmNext), `daily-apm next_run_at ${apmNext} not in ${[...apmValid].join(', ')}`)
  const repoNext = Date.parse(enabledRows.get('antigravity-schedule:repo-check').next_run_at)
  assert.equal(enabledRows.get('antigravity-schedule:repo-check').enabled, 1)
  assert.ok(repoNext >= before + 7200000 && repoNext <= after + 7200000,
    `repo-check next_run_at ${repoNext} outside [${before + 7200000}, ${after + 7200000}]`)
  assert.equal(enabledRows.get('antigravity-schedule:paused-job').enabled, 0)
  assert.equal(enabledRows.get('antigravity-schedule:paused-job').next_run_at, null)
})

/** Imports an automation source built by `files` with tasks enabled, and returns what the target then holds. */
async function importAutomations(t, files, maps = () => ({}), options = {}) {
  const { home, db } = fixture(t)
  const at = name => join(home, name)
  for (const dir of ['own', 'project', 'mapped', 'other']) mkdirSync(at(dir))
  const uri = name => pathToFileURL(at(name)).href
  const source = automationSource(home, files({ at, uri }))
  const stderr = []
  const log = t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ').replaceAll(home + '/', '')))
  const { totals } = await antigravity(source, (rows, tasks) => migrate(rows, {
    home, apply: true, enableTasks: true, maps: new Map(Object.entries(maps(at))), ...options
  }, tasks))
  log.mock.restore()
  const root = ', (SELECT workspace_root FROM projection_projects p WHERE p.project_id = x.project_id) AS root'
  const rows = table => db.prepare(`SELECT *${root} FROM ${table} x`).all()
    .map(row => ({ ...row, root: row.root.slice(home.length + 1) }))
  return {
    tasks: Object.fromEntries(rows('scheduled_tasks').map(row => [row.task_id.replace('antigravity-schedule:', ''), row])),
    threads: Object.fromEntries(rows('projection_threads').map(row => [row.thread_id, row.root])),
    totals, home, stderr: stderr.filter(line => !line.startsWith('Backup:'))
  }
}

for (const [name, args, expected] of [
  ['a prompt without a separator', ['check my messages'], { prompt: 'check my messages', model: 'antigravity-default' }],
  ['a model slug after "=" and a prompt in two arguments', ['--model=gemini-4-neon', '--', 'a', 'b'], { prompt: 'a b', model: 'gemini-4-neon' }],
  ['a separate model slug', ['--model', 'gemini-4-neon', '--', 'a'], { prompt: 'a', model: 'gemini-4-neon' }],
  ['a tier alias', ['--model', 'Flash', '--', 'a'], { prompt: 'a', model: 'antigravity-default' }],
  ['a prompt with a flag after the separator', ['--', '--title', 'a'], { prompt: '--title a', model: 'antigravity-default' }]
]) {
  test('Antigravity task arguments: ' + name, async t => {
    const { tasks } = await importAutomations(t, () => ({
      sidecars: { job: scheduleSidecar({ args: ['@daily', 'agentapi', 'new-conversation', ...args] }) }
    }), at => ({ job: at('own') }))
    const { prompt, model_selection_json: selection } = tasks.job
    assert.deepEqual({ prompt, model: JSON.parse(selection).model }, expected)
  })
}

for (const [name, args, reason] of [
  ['an unknown flag', ['--title', 'secret', '--', 'secret'], 'unsupported flag --title'],
  ['an unknown flag with a value', ['--title=secret', '--', 'secret'], 'unsupported flag --title'],
  ['an option in place of a model', ['--model', '--unknown', '--', 'secret'], '--model has no model name'],
  ['an option in place of a model after "="', ['--model=--unknown', '--', 'secret'], '--model has no model name'],
  ['an empty model', ['--model=', '--', 'secret'], '--model has no model name'],
  ['a model flag at the end', ['--model'], '--model has no model name'],
  ['a prompt that starts with a dash', ['- secret list'], 'unexpected argument besides the prompt'],
  ['a second prompt', ['secret', 'secret'], 'unexpected argument besides the prompt'],
  ['no prompt', [], 'missing prompt'],
  ['a blank prompt', ['--', ' '], 'missing prompt']
]) {
  test('Antigravity task arguments are rejected without printing the prompt: ' + name, async t => {
    const { tasks, stderr } = await importAutomations(t, () => ({
      sidecars: { job: scheduleSidecar({ args: ['@daily', 'agentapi', 'new-conversation', ...args] }) }
    }), at => ({ job: at('own') }))
    assert.deepEqual({ tasks, stderr }, { tasks: {}, stderr: [`Skipping Antigravity scheduled task (${reason}): job`] })
  })
}

for (const [name, config, permissions, enableTasks, expected] of [
  ['enabled in config.json', { enabled: true }, undefined, true, 1],
  ['enabled in config.json, without --enable-tasks', { enabled: true }, undefined, false, 0],
  ['disabled in config.json', { enabled: false }, undefined, true, 0],
  ['with no enabled value in config.json', { projectId: 'p1' }, undefined, true, 0],
  ['not listed in config.json', undefined, undefined, true, 0],
  ['with an empty list of access grants', { enabled: true }, { access_grants: [] }, true, 1],
  ['with access grants', { enabled: true }, { access_grants: ['command(secret)'] }, true, 0]
]) {
  test(`a scheduled task ${name} is imported ${expected ? 'enabled' : 'disabled'}`, async t => {
    const files = () => ({
      config: config ? { job: config } : {}, sidecars: { job: scheduleSidecar({ agent_permissions: permissions }) }
    })
    const { tasks, totals } = await importAutomations(t, files, at => ({ job: at('own') }), { enableTasks })
    const preview = await importAutomations(t, files, at => ({ job: at('own') }), { enableTasks, apply: false })
    assert.deepEqual(
      [tasks.job.enabled, tasks.job.next_run_at !== null, totals.enabledTasks, preview.totals.enabledTasks],
      [expected, expected === 1, expected, expected], 'enabled, has a next run, total, total of the preview')
  })
}

test('access grants are reported by task ID and without their contents', async t => {
  const { stderr } = await importAutomations(t, () => ({
    sidecars: { job: scheduleSidecar({ agent_permissions: { access_grants: ['command(secret)'] } }) }
  }), at => ({ job: at('own') }))
  assert.deepEqual(stderr, ['Scheduled task job: its access_grants are not imported, because T3 Code has no per-task '
    + 'permission list. The task is imported disabled, even with --enable-tasks. Review its permission mode in T3 Code '
    + 'before you enable it.'])
})

const folder = uri => ({ projectResources: { resources: [{ folderUri: uri }] } })
const run = { id: 'run', projectId: 'p1' }
const oneJob = project => ({
  config: { job: { projectId: 'p1' } }, projects: { p1: project }, sidecars: { job: scheduleSidecar() }, conversations: [run]
})
const twoJobs = project => ({
  config: { joba: { projectId: 'p1' }, jobb: { projectId: 'p1' } }, projects: { p1: project },
  sidecars: { joba: scheduleSidecar(), jobb: scheduleSidecar() }, conversations: [run]
})

for (const [name, files, maps, expected] of [
  ['the project folder is the default', ({ uri }) => oneJob(folder(uri('project'))), {},
    { job: 'project', run: 'project' }],
  ['a project ID wins over the project folder', ({ uri }) => oneJob(folder(uri('project'))), { p1: 'mapped' },
    { job: 'mapped', run: 'mapped' }],
  ['a sidecar ID wins over the project folder and the project ID', ({ uri }) => oneJob(folder(uri('project'))),
    { p1: 'other', job: 'mapped' }, { job: 'mapped', run: 'mapped' }],
  ['a project ID wins over "automations"', () => oneJob({}), { automations: 'other', p1: 'mapped' },
    { job: 'mapped', run: 'mapped' }],
  ['"automations" leaves a known project folder alone', ({ uri }) => oneJob(folder(uri('project'))),
    { automations: 'mapped' }, { job: 'project', run: 'project' }],
  ['a deleted project folder can be mapped by project ID', ({ uri }) => oneJob(folder(uri('gone'))), { p1: 'mapped' },
    { job: 'mapped', run: 'mapped' }],
  ['the workspace URI of a conversation wins over an ID', ({ uri }) => ({
    ...oneJob({}), conversations: [{ ...run, uris: JSON.stringify([uri('own')]) }]
  }), { p1: 'mapped' }, { job: 'mapped', run: 'own' }],
  ['a conversation outside automations follows its project folder', ({ uri }) => ({
    projects: { p1: folder(uri('project')) }, conversations: [run]
  }), {}, { run: 'project' }],
  ['the sidecar IDs of two schedules do not place their shared conversations', () => twoJobs({}),
    { joba: 'mapped', jobb: 'other' }, { joba: 'mapped', jobb: 'other' }],
  ['the project ID places the conversations of two schedules', () => twoJobs({}), { joba: 'other', p1: 'mapped' },
    { joba: 'other', jobb: 'mapped', run: 'mapped' }],
  ['"automations" places the conversations of two schedules', () => twoJobs({}), { automations: 'mapped' },
    { joba: 'mapped', jobb: 'mapped', run: 'mapped' }],
  ['a schedule beside a daemon stands for the conversations', () => ({
    ...twoJobs({}), sidecars: { joba: { builtin: 'daemon' }, jobb: scheduleSidecar() }
  }), { jobb: 'mapped' }, { jobb: 'mapped', run: 'mapped' }],
  ['a schedule linked in config.json counts beside another sidecar in the project file', () => oneJob({
    sidecar: { sidecarId: 'old' }
  }), { automations: 'mapped' }, { job: 'mapped', run: 'mapped' }],
  ['a project file alone links a schedule', ({ uri }) => ({
    ...oneJob({ ...folder(uri('project')), sidecar: { sidecarId: 'job' } }), config: {}
  }), {}, { job: 'project', run: 'project' }],
  ['a gitFolder after a remote resource is the project folder', ({ uri }) => oneJob({
    projectResources: { resources: [{ remoteResource: {} }, { gitFolder: { folderUri: uri('project') } }] }
  }), {}, { job: 'project', run: 'project' }]
]) {
  test('Antigravity workspaces: ' + name, async t => {
    const byName = at => Object.fromEntries(Object.entries(maps).map(([key, dir]) => [key, at(dir)]))
    const { tasks, threads } = await importAutomations(t, files, byName)
    const roots = Object.fromEntries(Object.entries(tasks).map(([id, task]) => [id, task.root]))
    assert.deepEqual({ ...roots, ...threads }, expected)
  })
}

test('an unresolved automation or conversation is reported with the --map keys that resolve it', async t => {
  const files = () => ({ ...twoJobs({}), conversations: [run, { id: 'plain', projectId: 'outside-of-project' }] })
  const { stderr } = await importAutomations(t, files)
  assert.deepEqual(stderr, [
    'Unresolved workspace: outside-of-project (session plain). To import it, add --map "outside-of-project=PATH"',
    'Unresolved workspace: p1 (session run). To import it, add --map "p1=PATH" or --map "automations=PATH"',
    'Unresolved workspace of scheduled task joba: no local folder recorded. To import it, add --map "joba=PATH" or --map "automations=PATH"',
    'Unresolved workspace of scheduled task jobb: no local folder recorded. To import it, add --map "jobb=PATH" or --map "automations=PATH"'
  ])
  const placed = {}
  for (const key of new Set(stderr.join().match(/(?<=--map ")[^=]+/g))) {
    const { tasks, threads } = await importAutomations(t, files, at => ({ [key]: at('mapped') }))
    placed[key] = [...Object.keys(tasks), ...Object.keys(threads)].sort()
  }
  assert.deepEqual(placed, {
    'outside-of-project': ['plain'], p1: ['joba', 'jobb', 'run'], automations: ['joba', 'jobb', 'run'],
    joba: ['joba'], jobb: ['jobb']
  })
})

/** Creates `repo` with a linked worktree `wt` beside it, both holding a folder `sub`. */
function repoWithWorktree(at) {
  const git = (...args) => execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@example.org', ...args], { stdio: 'pipe' })
  mkdirSync(at('repo/sub'), { recursive: true })
  writeFileSync(at('repo/sub/file'), '')
  git('init', '-q', at('repo'))
  git('-C', at('repo'), 'add', '.')
  git('-C', at('repo'), 'commit', '-qm', 'first')
  git('-C', at('repo'), 'worktree', 'add', '-q', '-b', 'feature', at('wt'))
}

for (const [name, workspace, maps, expected] of [
  ['the main checkout', 'repo', {}, { root: 'repo', strategy: { type: 'root' } }],
  ['a linked worktree', 'wt', {}, { root: 'repo', strategy: { type: 'existing_worktree', worktreePath: 'wt' } }],
  ['a folder in a linked worktree', 'wt/sub', {}, { root: 'repo', strategy: { type: 'existing_worktree', worktreePath: 'wt' } }],
  ['a linked worktree mapped by ID to the main checkout', 'wt', { job: 'repo' }, { root: 'repo', strategy: { type: 'root' } }],
  ['a linked worktree mapped by path to the main checkout', 'wt', { wt: 'repo' }, { root: 'repo', strategy: { type: 'root' } }],
  ['a linked worktree given with --map, as a project of its own', 'own', { job: 'wt' }, { root: 'wt', strategy: { type: 'root' } }],
  ['a repository folder given with --map', 'own', { job: 'repo/sub' }, { root: 'repo/sub', strategy: { type: 'root' } }],
  ['a deleted folder mapped to an existing one', 'repo/gone', { job: 'mapped' }, { root: 'mapped', strategy: { type: 'root' } }],
  ['a folder under .claude/worktrees outside a repository', 'own/.claude/worktrees/x', {},
    { root: 'own/.claude/worktrees/x', strategy: { type: 'root' } }],
  ['a folder under .codex/worktrees outside a repository', 'own/.codex/worktrees/x', {},
    { root: 'own/.codex/worktrees/x', strategy: { type: 'root' } }]
]) {
  test('a scheduled task runs in ' + name, async t => {
    const { tasks } = await importAutomations(t, ({ at, uri }) => {
      repoWithWorktree(at)
      for (const tool of ['.claude', '.codex']) mkdirSync(at(`own/${tool}/worktrees/x`), { recursive: true })
      return { sidecars: { job: scheduleSidecar({ agent_permissions: { workspace_uris: [uri(workspace)] } }) } }
    }, at => Object.fromEntries(Object.entries(maps).map(([key, dir]) => [key === 'wt' ? at(key) : key, at(dir)])))
    const { worktreePath, ...strategy } = JSON.parse(tasks.job.workspace_strategy_json)
    if (worktreePath) strategy.worktreePath = worktreePath.split('/').at(-1)
    assert.deepEqual({ root: tasks.job.root, strategy }, expected)
  })
}

for (const [name, workspaces, maps, reason] of [
  ['a deleted folder in a repository', ['repo/gone'], {}, 'repo/gone is not an existing directory. To import it, add --map "job=PATH"'],
  ['a deleted folder outside a repository', ['gone'], {}, 'gone is not an existing directory. To import it, add --map "job=PATH"'],
  ['two deleted folders', ['gone', 'gone2'], {}, 'gone is not an existing directory. To import it, add --map "job=PATH"'],
  ['a file', ['repo/sub/file'], {}, 'repo/sub/file is not an existing directory. To import it, add --map "job=PATH"'],
  ['a mapping to a missing folder', ['repo'], { job: 'gone' }, 'gone, given with --map, is not an existing directory'],
  ['a workspace that is only remote', ['vscode-remote://host/x'], {},
    'no local folder recorded. To import it, add --map "job=PATH" or --map "automations=PATH"']
]) {
  test('a scheduled task stays unresolved with ' + name, async t => {
    const { tasks, totals, stderr } = await importAutomations(t, ({ at, uri }) => {
      repoWithWorktree(at)
      return {
        ...oneJob(folder(uri('project'))), conversations: [],
        sidecars: { job: scheduleSidecar({
          agent_permissions: { workspace_uris: workspaces.map(w => w.includes('://') ? w : uri(w)) }
        }) }
      }
    }, at => Object.fromEntries(Object.entries(maps).map(([key, dir]) => [key, at(dir)])))
    assert.deepEqual({ tasks, unresolved: totals.unresolvedTasks, stderr },
      { tasks: {}, unresolved: 1, stderr: ['Unresolved workspace of scheduled task job: ' + reason] })
  })
}

test('a conversation in an existing folder under .claude/worktrees outside a repository belongs to the parent folder', async t => {
  const { threads } = await importAutomations(t, ({ at, uri }) => {
    mkdirSync(at('own/.claude/worktrees/x'), { recursive: true })
    return { conversations: [{ id: 'run', uris: JSON.stringify([uri('own/.claude/worktrees/x')]) }] }
  })
  assert.deepEqual(threads, { run: 'own' })
})

test('a conversation in a deleted folder of a repository keeps the project of the repository', async t => {
  const { threads } = await importAutomations(t, ({ at, uri }) => {
    repoWithWorktree(at)
    return { conversations: [{ id: 'run', uris: JSON.stringify([uri('repo/gone')]) }] }
  })
  assert.deepEqual(threads, { run: 'repo' })
})

for (const [name, workspaces, maps, root, leftOut] of [
  ['the first local folder', ['vscode-remote://host/x', 'own', 'own/', 'other'], {}, 'own', 'vscode-remote://host/x, other'],
  ['the first existing folder', ['gone', 'repo/sub/file', 'own'], {}, 'own', 'gone, repo/sub/file'],
  ['the first existing folder', ['loop', 'own'], {}, 'own', 'loop'],
  ['the target for a missing folder', ['gone', 'own'], { gone: 'mapped' }, 'mapped', 'own'],
  ['the target for the second missing folder', ['gone', 'gone2'], { gone2: 'mapped' }, 'mapped', 'gone'],
  ['the first folder despite a mapping of the missing one', ['own', 'gone'], { gone: 'mapped' }, 'own', 'gone'],
  ['the first folder despite a mapping of the other one', ['own', 'other'], { other: 'mapped' }, 'own', 'other'],
  ['the target for its only folder', ['own'], { job: 'mapped' }, 'mapped'],
  ['the target for one of two folders', ['own', 'other'], { own: 'mapped' }, 'mapped', 'other'],
  ['the target for a sidecar ID', ['vscode-remote://host/x', 'own'], { job: 'mapped' }, 'mapped', 'vscode-remote://host/x, own'],
  ['the repository of a subfolder and another folder', ['repo/sub', 'other'], {}, 'repo', 'other'],
  ['the repository of a subfolder and itself', ['repo/sub', 'repo'], {}, 'repo'],
  ['the repository of itself and a subfolder', ['repo', 'repo/sub'], {}, 'repo']
]) {
  test(`a scheduled task for ${workspaces.join(' and ')} runs in ${name}`, async t => {
    const { tasks, stderr } = await importAutomations(t, ({ at, uri }) => {
      repoWithWorktree(at)
      symlinkSync('loop', at('loop'))
      const uris = workspaces.map(workspace => workspace.includes('://') ? workspace : uri(workspace))
      return { sidecars: { job: scheduleSidecar({ agent_permissions: { workspace_uris: uris } }) } }
    }, at => Object.fromEntries(Object.entries(maps).map(([key, dir]) => [key === 'job' ? key : at(key), at(dir)])))
    assert.deepEqual({ root: tasks.job.root, stderr }, { root, stderr: leftOut ? [
      `Scheduled task job: T3 Code runs a task in one folder, here ${root}. Folders left out: ${leftOut}.`
    ] : [] })
  })
}

test('a preview leaves the tasks it is given unchanged for the import after it', async t => {
  const { home, db } = fixture(t)
  const task = Object.freeze({
    id: 'job', sidecarId: 'job', provider: 'antigravity', title: 'Job', prompt: 'Go', enabled: true,
    schedule: { type: 'interval', everyMs: 3600000 }, threadMode: 'new_thread', cwd: home, created: 1000, updated: 2000
  })
  await migrate([], { home }, [task])
  await migrate([], { home, apply: true, enableTasks: true }, [task])
  assert.equal(db.prepare('SELECT enabled FROM scheduled_tasks').get().enabled, 1)
})

test('a second import counts a task as existing after its folder is deleted', async t => {
  const { home } = fixture(t)
  const cwd = join(home, 'gone-later')
  mkdirSync(cwd)
  const task = {
    id: 'job', sidecarId: 'job', provider: 'antigravity', title: 'Job', prompt: 'Go', enabled: true, mapKeys: [],
    schedule: { type: 'interval', everyMs: 3600000 }, threadMode: 'new_thread', cwd, created: 1000, updated: 2000
  }
  await migrate([], { home, apply: true }, [task])
  rmSync(cwd, { recursive: true })
  const { totals } = await migrate([], { home, apply: true }, [task])
  assert.deepEqual({ existing: totals.existingTasks, unresolved: totals.unresolvedTasks }, { existing: 1, unresolved: 0 })
})

for (const [profile, tasks] of [
  ['antigravity', 1], ['antigravity-cli', 1], ['antigravity-ide', 1], ['antigravity.bak', 0], ['antigravity-cli.bak', 0]
]) {
  test(`the source directory ${profile} ${tasks ? 'reads' : 'skips and reports'} the sibling config`, async t => {
    const { totals, stderr } = await importAutomations(t, ({ at, uri }) => {
      if (profile !== 'antigravity-cli.bak') mkdirSync(at('gemini/antigravity'), { recursive: true })
      return { ...oneJob(folder(uri('project'))), conversations: [], profile }
    })
    assert.deepEqual({ tasks: totals.tasks, stderr }, { tasks, stderr: tasks ? [] : [
      `Skipping scheduled automations and project folders in gemini/config: ${profile} is not the directory name of a `
        + 'live Antigravity profile (antigravity, antigravity-cli, antigravity-ide). To import them, pass --source-home '
        + 'with a profile of that name.'
    ] })
  })
}

test('a second import without --map counts the task that --map placed as existing', async t => {
  const { home } = fixture(t)
  const task = {
    id: 'job', sidecarId: 'job', provider: 'antigravity', title: 'Job', prompt: 'Go', enabled: true, mapKeys: ['job'],
    schedule: { type: 'interval', everyMs: 3600000 }, threadMode: 'new_thread', created: 1000, updated: 2000
  }
  await migrate([], { home, apply: true, maps: new Map([['job', home]]) }, [task])
  const { totals } = await migrate([], { home, apply: true }, [task])
  assert.deepEqual({ existing: totals.existingTasks, unresolved: totals.unresolvedTasks }, { existing: 1, unresolved: 0 })
})

for (const dir of ['projects', 'sidecars']) {
  test(`an unreadable config directory ${dir} is reported, and the conversations are imported`,
    { skip: process.platform === 'win32' || process.getuid?.() === 0 ? 'needs file permissions that apply' : false }, async t => {
      const { home } = fixture(t)
      const own = join(home, 'own')
      mkdirSync(own)
      const source = automationSource(home, { conversations: [{ id: 'run', uris: JSON.stringify([pathToFileURL(own).href]) }] })
      const path = join(home, 'gemini/config', dir)
      mkdirSync(path, { recursive: true })
      chmodSync(path, 0)
      const stderr = []
      const log = t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
      const sessions = await antigravity(source, rows => rows.map(row => row.id)).finally(() => chmodSync(path, 0o700))
      log.mock.restore()
      assert.deepEqual(sessions, ['run'])
      assert.equal(stderr.length, 1, stderr.join('\n'))
      assert.ok(stderr[0].startsWith(`Skipping unreadable Antigravity config directory: ${path} `), stderr[0])
    })
}

test('a sidecar.json that cannot be examined is reported, and the other tasks and conversations are imported', async t => {
  const { tasks, threads, stderr } = await importAutomations(t, ({ at, uri }) => {
    mkdirSync(at('gemini/config/sidecars/bad'), { recursive: true })
    symlinkSync('sidecar.json', at('gemini/config/sidecars/bad/sidecar.json'))
    return oneJob(folder(uri('project')))
  })
  assert.deepEqual({ tasks: Object.keys(tasks), threads }, { tasks: ['job'], threads: { run: 'project' } })
  assert.equal(stderr.length, 1, stderr.join('\n'))
  assert.match(stderr[0], /^Skipping unreadable Antigravity config file: gemini\/config\/sidecars\/bad\/sidecar\.json /)
})

test('Antigravity handles malformed config files, non-directory entries, and does not leak sibling config into backups', async t => {
  const { home } = fixture(t)
  const base = join(home, 'gemini')
  const liveHome = join(base, 'antigravity')
  const backupHome = join(base, 'antigravity.bak')
  const liveConfig = join(base, 'config')
  const liveProj = join(home, 'live-proj')
  mkdirSync(liveHome, { recursive: true })
  mkdirSync(backupHome, { recursive: true })
  mkdirSync(join(liveConfig, 'sidecars/live-task'), { recursive: true })
  mkdirSync(join(liveConfig, 'projects'), { recursive: true })
  mkdirSync(liveProj)
  writeFileSync(join(liveConfig, 'config.json'), JSON.stringify({ sidecars: { 'live-task': { enabled: true, projectId: 'p1' } } }))
  writeFileSync(join(liveConfig, 'projects/p1.json'), JSON.stringify({
    id: 'p1', projectResources: { resources: [{ folderUri: pathToFileURL(liveProj).href }] }, sidecar: { sidecarId: 'live-task' }
  }))
  writeFileSync(join(liveConfig, 'sidecars/live-task/sidecar.json'), JSON.stringify({
    builtin: 'schedule', args: ['@hourly', 'agentapi', 'new-conversation', '--', 'Live task']
  }))
  createAntigravityDb(backupHome, [
    { id: 'bak-1', title: 'Backup', updated: '2026-12-28 07:00:00+00:00', uris: '', projectId: 'p1' }
  ])
  const backupResult = await antigravity(backupHome, (sessions, tasks) => ({ sessions, tasks }))
  assert.equal(backupResult.tasks.length, 0)
  assert.equal(backupResult.sessions[0].cwd, undefined)
  assert.deepEqual(backupResult.sessions[0].mapKeys, ['p1'])

  // Malformed JSON and non-directory projects/sidecars entries do not crash conversation reading.
  const brokenBase = join(home, 'broken-gemini')
  const brokenHome = join(brokenBase, 'antigravity')
  const brokenConfig = join(brokenBase, 'config')
  mkdirSync(brokenHome, { recursive: true })
  mkdirSync(brokenConfig, { recursive: true })
  writeFileSync(join(brokenConfig, 'config.json'), '{bad')
  writeFileSync(join(brokenConfig, 'projects'), 'not a directory')
  writeFileSync(join(brokenConfig, 'sidecars'), 'not a directory')
  createAntigravityDb(brokenHome, [
    { id: 'ok-1', title: 'OK', updated: '2026-12-28 07:00:00+00:00', uris: JSON.stringify([pathToFileURL(liveProj).href]) }
  ])
  const stderr = []
  t.mock.method(console, 'error', (...args) => stderr.push(args.join(' ')))
  const brokenResult = await antigravity(brokenHome, (sessions, tasks) => ({ sessions, tasks }))
  assert.equal(brokenResult.sessions.length, 1)
  assert.equal(brokenResult.tasks.length, 0)
  assert.equal(stderr.length, 1)
  assert.match(stderr[0], /^Skipping malformed Antigravity config\.json:/)
})

test('scheduled task import respects --project filter, validates scheduled_tasks schema, rolls back on error, and works via CLI', async t => {
  const { home, db } = fixture(t)
  const projA = join(home, 'proj-a')
  const projB = join(home, 'proj-b')
  mkdirSync(projA)
  mkdirSync(projB)
  const baseTask = {
    id: 'antigravity-schedule:task-a',
    sidecarId: 'task-a',
    provider: 'antigravity',
    title: 'Task A',
    prompt: 'Do A',
    enabled: true,
    schedule: { type: 'interval', everyMs: 3600000 },
    threadMode: 'new_thread',
    model: 'antigravity-default',
    cwd: projA,
    created: 1000,
    updated: 2000
  }
  const taskB = { ...baseTask, id: 'antigravity-schedule:task-b', sidecarId: 'task-b', title: 'Task B', cwd: projB }

  const filtered = await migrate([], { home, apply: true, project: projA }, [baseTask, taskB])
  assert.equal(filtered.totals.tasks, 1)
  assert.equal(filtered.totals.newProjects, 1)
  assert.equal(db.prepare('SELECT count(*) AS n FROM scheduled_tasks').get().n, 1)

  // Rollback removes both the new project and the task when a trigger aborts the insert.
  db.exec(`CREATE TRIGGER reject_task BEFORE INSERT ON scheduled_tasks
    WHEN NEW.task_id = 'antigravity-schedule:task-b' BEGIN SELECT RAISE(ABORT, 'task failed'); END`)
  await assert.rejects(migrate([], { home, apply: true }, [taskB]), /task failed/)
  assert.equal(db.prepare('SELECT count(*) AS n FROM scheduled_tasks').get().n, 1)
  assert.equal(db.prepare('SELECT count(*) AS n FROM projection_projects').get().n, 1)

  // Missing scheduled_tasks table is allowed when --project excludes all tasks, and rejected when a task matches.
  db.exec('DROP TABLE scheduled_tasks')
  assert.equal((await migrate([], { home, apply: false, project: projA }, [taskB])).totals.tasks, 0)
  await assert.rejects(migrate([], { home, apply: false }, [taskB]), /Missing scheduled_tasks table/)

  // Incomplete or incompatible scheduled_tasks schema fails in preview before apply.
  db.exec('CREATE TABLE scheduled_tasks(task_id TEXT PRIMARY KEY, title TEXT NOT NULL)')
  await assert.rejects(migrate([], { home, apply: false }, [taskB]), /missing column prompt/)
  db.exec('DROP TABLE scheduled_tasks')
  db.exec(`CREATE TABLE scheduled_tasks(task_id TEXT PRIMARY KEY, title TEXT NOT NULL, prompt TEXT NOT NULL,
    enabled INTEGER NOT NULL, schedule_json TEXT NOT NULL, project_id TEXT NOT NULL, thread_id TEXT,
    thread_mode TEXT NOT NULL DEFAULT 'new_thread', workspace_strategy_json TEXT NOT NULL,
    model_selection_json TEXT NOT NULL, runtime_mode TEXT NOT NULL, interaction_mode TEXT NOT NULL,
    created_by TEXT NOT NULL, creation_source TEXT NOT NULL, created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL, next_run_at TEXT, last_run_at TEXT, last_run_status TEXT NOT NULL,
    last_run_error TEXT, run_count INTEGER NOT NULL, extra_required TEXT NOT NULL)`)
  await assert.rejects(migrate([], { home, apply: false }, [taskB]), /required column extra_required/)

  // End-to-end CLI test with --enable-tasks, --map automations=..., and --list.
  const cliTarget = fixture(t)
  const cliRoot = join(cliTarget.home, 'gemini')
  const cliSource = join(cliRoot, 'antigravity')
  const cliConfig = join(cliRoot, 'config')
  const cliAutoProj = join(cliTarget.home, 'cli-auto')
  mkdirSync(cliSource, { recursive: true })
  mkdirSync(join(cliConfig, 'sidecars/cli-job'), { recursive: true })
  mkdirSync(cliAutoProj)
  createAntigravityDb(cliSource, [])
  writeFileSync(join(cliConfig, 'config.json'), JSON.stringify({ sidecars: { 'cli-job': { enabled: true } } }))
  writeFileSync(join(cliConfig, 'sidecars/cli-job/sidecar.json'), JSON.stringify({
    builtin: 'schedule',
    display_name: 'CLI Scheduled Job',
    args: ['@midnight', 'agentapi', 'new-conversation', '--model=inherit', '--', 'Run nightly job.']
  }))
  const cliArgs = home => ['antigravity', '--list', '--apply', '--source-home', cliSource, '--t3-home', home,
    '--map', `automations=${cliAutoProj}`]
  const cliOut = runCli([...cliArgs(cliTarget.home), '--enable-tasks'])
  assert.match(cliOut, /1 .*cli-auto \(scheduled tasks\)/)
  assert.match(cliOut, /tasks: 1/)
  const cliTask = cliTarget.db.prepare('SELECT task_id, title, enabled, next_run_at, model_selection_json FROM scheduled_tasks').get()
  assert.equal(cliTask.task_id, 'antigravity-schedule:cli-job')
  assert.equal(cliTask.title, 'CLI Scheduled Job')
  assert.equal(cliTask.enabled, 1)
  assert.ok(Number.isFinite(Date.parse(cliTask.next_run_at)), `expected ISO next_run_at, got ${cliTask.next_run_at}`)
  assert.deepEqual(JSON.parse(cliTask.model_selection_json), { instanceId: 'antigravity', model: 'antigravity-default' })

  const defaultTarget = fixture(t)
  assert.match(runCli(cliArgs(defaultTarget.home)), /enabledTasks: 0/)
  assert.deepEqual({ ...defaultTarget.db.prepare('SELECT enabled, next_run_at FROM scheduled_tasks').get() },
    { enabled: 0, next_run_at: null })
})
