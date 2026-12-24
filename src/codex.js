import { DatabaseSync } from 'node:sqlite'
import { join } from 'node:path'
import { existsSync, readFileSync } from 'node:fs'
import { requireSource } from './source.js'

function userText(item) {
  return item.content.map(part => part.type === 'text' ? part.text : '[' + part.type + ']').join('\n')
}

export async function codex(home, run) {
  const names = new Map()
  const index = join(home, 'session_index.jsonl')
  if (existsSync(index)) {
    for (const line of readFileSync(index, 'utf8').split('\n')) {
      if (!line.trim()) continue
      const row = JSON.parse(line)
      names.set(row.id, row.thread_name)
    }
  }
  const state = new DatabaseSync(requireSource(join(home, 'state_5.sqlite')), { readOnly: true })
  try {
    const sessions = []
    const history = new DatabaseSync(requireSource(join(home, 'thread_history_1.sqlite')), { readOnly: true })
    try {
      const activity = history.prepare(`
        SELECT max(at_ms) AS time FROM (
          SELECT max(max(created_at_ms, coalesce(started_at_ms, 0), coalesce(completed_at_ms, 0))) AS at_ms
          FROM thread_items WHERE thread_id = ?
          UNION ALL
          SELECT max(coalesce(completed_at, started_at)) * 1000 FROM thread_turns WHERE thread_id = ?
        )`)
      const items = history.prepare(`
        SELECT item_json, created_at_ms FROM thread_items
        WHERE thread_id = ? AND item_type IN ('userMessage','agentMessage','exitedReviewMode')
        ORDER BY rollout_ordinal`)
      for (const row of state.prepare(`
        SELECT id, cwd, git_origin_url, git_branch, source, model, name, title,
               created_at, updated_at, archived, archived_at
        FROM threads WHERE thread_source = 'user' OR
          (thread_source IS NULL AND source IN ('cli','exec','vscode'))
        ORDER BY created_at, id`).iterate()) {
        sessions.push({
          id: row.id, provider: 'codex', cwd: row.cwd, remote: row.git_origin_url,
          branch: row.git_branch, cli: row.source === 'cli', exec: row.source === 'exec', model: row.model,
          title: row.name || names.get(row.id) || row.title,
          created: row.created_at * 1000, updated: row.updated_at * 1000,
          lastActivity: row.archived ? activity.get(row.id, row.id).time : null,
          archived: row.archived ? (row.archived_at ?? row.updated_at) * 1000 : null,
          messages() {
            const result = []
            for (const record of items.iterate(row.id)) {
              const item = JSON.parse(record.item_json)
              const user = item.type === 'userMessage'
              const text = user ? userText(item) : item.text ?? item.review
              if (!text?.trim()) continue
              const role = user ? 'user' : 'assistant'
              const last = result.at(-1)
              if (role === 'assistant' && last?.role === role && last.text === text) continue
              result.push({ role, text, time: record.created_at_ms })
            }
            return result
          }
        })
      }
      return await run(sessions)
    } finally { history.close() }
  } finally { state.close() }
}
