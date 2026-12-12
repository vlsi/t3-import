import { readFile, readdir } from 'node:fs/promises'
import { join } from 'node:path'

async function directories(path) {
  const entries = await readdir(path, { withFileTypes: true })
  return entries.filter(entry => entry.isDirectory()).map(entry => join(path, entry.name))
}

export async function readDesktop(root) {
  const records = new Map()
  for (const account of await directories(root)) {
    for (const workspace of await directories(account)) {
      for (const file of await readdir(workspace, { withFileTypes: true })) {
        if (!file.isFile() || !/^local_.*\.json$/.test(file.name)) continue
        const data = JSON.parse(await readFile(join(workspace, file.name), 'utf8'))
        const { cliSessionId, originCwd, title, lastActivityAt, isArchived, archiveSetAtMs } = data
        if (!cliSessionId || !Number.isFinite(lastActivityAt)) continue
        if (records.has(cliSessionId) && records.get(cliSessionId).lastActivity >= lastActivityAt) continue
        records.set(cliSessionId, {
          originCwd, title, lastActivity: lastActivityAt,
          archived: isArchived ? archiveSetAtMs ?? lastActivityAt : null
        })
      }
    }
  }
  if (!records.size) throw Error('No Claude Code session metadata found under ' + root)
  return records
}
