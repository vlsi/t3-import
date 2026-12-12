import { targetStatus } from '../src/activity.js'
import test from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { mkdirSync, mkdtempSync, realpathSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { migrate } from '../src/t3.js'
import { locateProjects } from '../src/projects.js'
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
  db.exec('UPDATE effect_sql_migrations SET migration_id = 134')
  await assert.rejects(migrate([], { home, apply: true }), /schema/)
  writeFileSync(join(home, 'userdata/server-runtime.json'), '{}')
  await assert.rejects(migrate([], { home, apply: true }), /Stop T3/)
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

test('archive age uses the last action for both providers and preserves older archive dates', async t => {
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
