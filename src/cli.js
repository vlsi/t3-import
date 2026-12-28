#!/usr/bin/env node
import { parseArgs } from 'node:util'
import { homedir } from 'node:os'
import { join, resolve } from 'node:path'
import { antigravity } from './antigravity.js'
import { claude } from './claude.js'
import { codex } from './codex.js'
import { migrate } from './t3.js'
import { canonical } from './projects.js'

async function main() {
  const string = { type: 'string' }
  const { values: args, positionals } = parseArgs({
    allowPositionals: true,
    options: {
      help: { type: 'boolean', short: 'h' }, apply: { type: 'boolean' },
      'enable-tasks': { type: 'boolean' },
      't3-home': string, 'source-home': string, project: string, repos: string, exec: string,
      'cli-settle-hours': string, 'cli-archive-months': string,
      'settle-months': string, 'claude-desktop': string,
      'archive-days': string, 'unarchive-days': string,
      map: { ...string, multiple: true }, list: { type: 'boolean' }
    }
  })
  if (args.help || !positionals.length) {
    console.log(`Usage: t3-history-import <codex|claude|antigravity> [options]
Preview by default. Stop T3 Code before --apply.
Archived threads import as Settled and remain searchable.
  --apply             Back up statev2.sqlite and write the import
  --project PATH      Only this main checkout
  --settle-months N   Settle archives with activity in the last N calendar months
  --claude-desktop DIR  Read archive status from Claude Desktop's claude-code-sessions
  --cli-settle-hours N  Settle CLI threads after N idle hours (0 for immediate)
  --cli-archive-months N  Archive CLI threads idle for more than N calendar months
  --archive-days N    Include active and recently archived threads (default all)
  --unarchive-days N  Instead import recent archives as active and older ones as archived
  --exec MODE         keep, archive or skip Codex exec threads (default skip)
  --enable-tasks      Enable new scheduled tasks that are enabled in Antigravity (disable them there)
  --repos PATH        Look for missing checkouts under PATH/{owner/}repo
  --map FROM=PATH     Map a source cwd, Git URL, project ID, sidecar ID, or "automations" (repeatable)
  --list              Show counts by project
  --source-home PATH  Override source data directory
  --t3-home PATH      Override T3 data directory`)
    return
  }
  if (positionals.length !== 1 || !['codex','claude','antigravity'].includes(positionals[0])) {
    throw Error('Expected codex, claude, or antigravity')
  }
  for (const [name, value] of Object.entries(args)) {
    if (typeof value === 'string' && !value.trim()) throw Error('Missing value for --' + name)
  }
  const now = Date.now()
  function since(flag) {
    if (args[flag] === undefined) return undefined
    const days = Number(args[flag])
    if (!Number.isSafeInteger(days) || days < 0) throw Error('Expected nonnegative days for --' + flag)
    return now - days * 86400000
  }
  function threshold(flag) {
    if (args[flag] == null) return undefined
    const n = Number(args[flag])
    if (!Number.isSafeInteger(n) || n < 0 || n > 12000) throw Error('Expected 0 to 12000 for --' + flag)
    return n
  }
  const settleMonths = threshold('settle-months')
  if (settleMonths != null && args['unarchive-days'] != null) {
    throw Error('Choose --settle-months or --unarchive-days')
  }
  const exec = args.exec ?? 'skip'
  if (!['keep','archive','skip'].includes(exec)) throw Error('Invalid exec policy')
  const maps = new Map()
  for (const entry of args.map ?? []) {
    const i = entry.lastIndexOf('=')
    if (i < 1 || i === entry.length - 1) throw Error('Expected FROM=PATH')
    maps.set(entry.slice(0, i), canonical(resolve(entry.slice(i + 1))))
  }
  const options = {
    repos: args.repos && resolve(args.repos),
    apply: args.apply, enableTasks: Boolean(args['enable-tasks']),
    maps, exec, project: args.project && canonical(resolve(args.project)),
    home: resolve(args['t3-home'] || process.env.T3CODE_HOME || join(homedir(), '.t3')),
    cliSettleHours: threshold('cli-settle-hours'), cliArchiveMonths: threshold('cli-archive-months'),
    settleMonths, cutoff: since('archive-days'), activateSince: since('unarchive-days')
  }
  const sources = {
    codex: [codex, process.env.CODEX_HOME || join(homedir(), '.codex')],
    claude: [claude, process.env.CLAUDE_CONFIG_DIR || join(homedir(), '.claude')],
    antigravity: [antigravity, process.env.ANTIGRAVITY_HOME || join(homedir(), '.gemini', 'antigravity')]
  }
  const [read, defaultHome] = sources[positionals[0]]
  const home = args['source-home'] || defaultHome
  const { totals, counts, taskCounts } = await read(home, (rows, tasks) => migrate(rows, options, tasks), args['claude-desktop'])
  if (args.list) {
    for (const [root, count] of counts) console.log(count, root)
    for (const [root, count] of taskCounts) console.log(count, root, '(scheduled tasks)')
  }
  console.log(args.apply ? 'Applied' : 'Preview', options.home, totals)
}

main().catch(error => {
  console.error(error.message)
  process.exitCode = 1
})
