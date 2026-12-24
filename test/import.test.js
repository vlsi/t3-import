import { targetStatus } from '../src/activity.js'
import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { execFileSync } from 'node:child_process'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join, resolve } from 'node:path'
import { pathToFileURL } from 'node:url'
import { migrate } from '../src/t3.js'
import { locateProjects } from '../src/projects.js'
import { antigravity, readAntigravityTranscript } from '../src/antigravity.js'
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
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.176, found null/)
  db.exec('INSERT INTO effect_sql_migrations VALUES (132)')
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.176, found 132/)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 177')
  await assert.rejects(migrate([], { home, apply: true }), /Expected T3 schema 133\.\.176, found 177/)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 150')
  assert.equal((await migrate([], { home, apply: false })).totals.imported, 0)
  db.exec('UPDATE effect_sql_migrations SET migration_id = 176')
  assert.equal((await migrate([], { home, apply: false })).totals.imported, 0)
  writeFileSync(join(home, 'userdata/server-runtime.json'), '{}')
  await assert.rejects(migrate([], { home, apply: true }), /Stop T3/)
})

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
  assert.equal(byId.get('active-side').mapKey, 'outside-of-project')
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
    { ...session, id: 'by-project', cwd: undefined, mapKey: 'outside-of-project' },
    { ...session, id: 'by-nothing', cwd: undefined }
  ], { home })
  assert.deepEqual(stderr, [
    `Unresolved workspace: ${gone} (session by-path). To import it, add --map "${gone}=PATH"`,
    'Unresolved workspace: project outside-of-project (session by-project). To import it, add --map "outside-of-project=PATH"',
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
