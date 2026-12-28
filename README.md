# T3 history import

Bring local Codex, Claude Code, and Antigravity conversations into T3 Code, along with Antigravity scheduled
automations. Sessions from linked Git worktrees share one project in the sidebar. The importer runs locally with
Node.js 24 or later and Git. It has no npm dependencies.

Tested on macOS with Node.js 26 and T3 Code 0.1.15, 0.1.16, and 0.1.17. The importer accepts SQLite migrations
133–190, which cover these releases and later builds up to migration 190, and refuses others.
It writes to internal T3 tables, so try a copy of your profile first.

## Preview

Start T3 Code once to initialize the target. Run these commands from the repository root.

```sh
node src/cli.js codex --list --repos "$HOME/Documents/code" --settle-months 3
node src/cli.js claude --list
node src/cli.js antigravity --list
```

The default mode reads the selected profile and reports how many threads, messages, and scheduled tasks would be
imported, and how many of the tasks would be enabled. Review the project paths, new project count, empty histories,
skipped sessions, unresolved workspaces, and the messages about scheduled tasks before applying. A skipped session is
one whose history cannot be read in full; the output gives the reason for each.
The Claude reader scans all top-level session logs even when you select a single project.

## Import

Finish active conversations and quit T3 Code, including its background server.
Add `--apply` to the preview command when you are ready. To limit the import to one repository, use its main checkout.

```sh
node src/cli.js codex --project "$HOME/src/example" --apply
node src/cli.js claude --project "$HOME/src/example" --apply
node src/cli.js antigravity --project "$HOME/src/example" --apply
```

Each write creates a private backup directory under T3's userdata directory and prints its location.
The importer stages projects and transcripts in one transaction in `userdata/statev2.sqlite`.
On startup T3's legacy thread importer creates the v2 threads, fills in their transcripts and indexes active messages.
Give the server time to finish before checking search results.

Existing thread IDs are skipped, including those already staged for conversion. A second run imports new sessions.
It does not append messages or change the archive status of previously imported sessions.

## Choosing sessions

- Codex includes interactive CLI and editor conversations, including older records without a thread source.
  Subagents and `codex exec` are excluded by default. Use `--exec keep` or `--exec archive` to include exec.
- Archived source conversations go to **Settled** by default. They remain searchable outside the active list.
  The original archive date becomes the settlement date. T3 applies its usual auto-settle rules to other threads.
  Choose **Archive thread** in T3 to remove a conversation from search later.
- With `--settle-months 3`, only source archives whose last activity was at most three calendar months ago
  go to Settled. Older archives stay archived. The importer uses the last recorded Codex action or turn
  completion, Claude Desktop's last activity time, or Antigravity's last transcript step (falling back to
  the conversation's last modified time). The exact anniversary still counts as recent.
  The rule never archives an active source thread and does not run periodically.
- To include Claude Desktop archive state, pass its session directory explicitly. On macOS, run
  `node src/cli.js claude --claude-desktop "$HOME/Library/Application Support/Claude/claude-code-sessions" --settle-months 3`.
  The importer matches Claude Code logs to Desktop records by CLI session ID. If an archive timestamp
  is missing, the last activity time supplies the timestamp. Logs without a matching record have no known archive
  status and follow the usual T3 rules.
- Use `--archive-days 14` to skip archives older than 14 days. To override the default Settled behavior,
  `--unarchive-days 14` imports recent archives as active and older ones as archived. T3 excludes archived
  messages from search. Choose either `--unarchive-days` or `--settle-months`. Neither changes the source.
- Claude Code reads UUID-named JSONL files under `projects/*/`, ignores sidechains and tool results, and uses
  the latest copy of a duplicated session ID. Malformed logs and logs with undated messages are reported
  and skipped.
- Antigravity reads top-level conversations from `conversation_summaries.db` and streams
  `brain/<id>/.system_generated/logs/transcript_full.jsonl`, excluding subagents, tool outputs, and system events.
  It falls back to `transcript.jsonl` when neither imported message content nor user media is truncated, and skips the
  conversation otherwise. When the source directory has no transcript of a conversation, the importer also looks in the
  sibling profile that the database names, such as `antigravity-cli`. If you have only the Antigravity CLI, pass
  `--source-home "$HOME/.gemini/antigravity-cli"`. Title overrides and archive state come from
  `annotations/<id>.pbtxt` (including `archival_status_timestamp`, with explicit
  `archived: false` overriding stale search-index entries) and `conversations_fts`. A conversation without a local
  workspace URI goes to the folder of its Antigravity project in `../config/projects`. If the project has no folder, map
  the conversation with `--map`: the message about the unresolved workspace names the key.
- All three readers import text history. Images become placeholders, and so do other Antigravity attachments. Tool calls,
  reasoning, file changes and provider resume bindings are outside the import. Continuing a thread in T3 can start a new
  provider session. A session with no recorded model gets the default model that T3 Code 0.1.17 uses
  for its provider.

### Scheduled automations (Antigravity)

The importer copies Antigravity automations that run on a schedule and start a conversation into T3 Code's scheduled
tasks. They are the `../config/sidecars/*/sidecar.json` files with `"builtin": "schedule"` and an
`agentapi new-conversation` command. The importer reads `../config` only when the source directory is named
`antigravity`, `antigravity-cli`, or `antigravity-ide`. For any other name, such as a renamed copy, it reports that it
skips the automations and project folders.

**Avoid double runs.** Imported tasks are disabled, and the originals in Antigravity stay as they are. Before you enable
a task in T3 Code, disable its original. `--enable-tasks` imports a task enabled when `config.json` marks the original
enabled, so with this flag both copies run until you disable one.

**Review permissions.** Imported tasks use the **Auto** permission mode, in which Antigravity approves routine actions
itself and T3 Code asks you about the others. If your Antigravity version offers no Auto mode, T3 Code asks before
commands and file changes. T3 Code has no counterpart for an automation's `access_grants`. A task
that has them is reported and imported disabled, even with `--enable-tasks`.

**Later imports.** An imported task is skipped by its ID on the next run, so `--enable-tasks` affects only new tasks;
enable the others in T3 Code. A task you deleted in T3 Code is imported again. To keep it from running, disable it
instead.

#### Schedules

T3 Code stores either a local time with optional weekdays or an interval, so the importer converts a subset of cron
expressions. It reports and skips the rest, such as monthly schedules and several times per day.

| Expression | Imported as |
| --- | --- |
| `M H * * *`, `M H * * DOW`, `@daily`, `@midnight`, `@weekly` | a local time, with weekdays if the expression has them |
| `* * * * *`, `*/N * * * *` (N below 60 that divides 60), `M * * * *`, `M */N * * *` (N below 24 that divides 24), `@hourly` | an interval |
| `@every` of at least one minute in whole hours, minutes, and seconds, such as `@every 1h30m` | an interval |

- An interval keeps the period and loses the clock times. T3 Code counts it from the import or from the moment you
  enable the task, so `0 * * * *` runs every hour but not on the hour. The importer reports each such task.
- A time with a `CRON_TZ=` or `TZ=` prefix is converted to local time with the offsets on the day of the import. If the
  difference between the two time zones changes during the year, the task runs off by that change, usually an hour, for
  part of the year. The importer reports each such task with both times.

#### Conversations and models

- An automation with `--reuse-conversation` keeps one thread across its runs. The first run in T3 Code opens a new
  thread; it does not continue an imported conversation. Other automations open a new thread for each run.
- An explicit `--model` is kept. Without one, or with a tier alias (`flash`, `flash_lite`, `pro`, `inherit`), the task
  uses T3 Code's default Antigravity model.

#### Folders

A task runs in the first folder that applies:

1. The `--map` target for its source folder, its sidecar ID, its project ID, or, if it has no local source folder,
   `automations`.
2. The first existing local folder in `agent_permissions.workspace_uris`. The importer reports the other folders
   unless they lie inside the one the task runs in. If the list names no existing local folder, the task stays
   unresolved.
3. The folder of its Antigravity project in `../config/projects/<projectId>.json`.

The folder must exist. A task whose folder is missing is reported as unresolved and not imported. A `--map` target is
used as given and becomes the project folder. For a folder that Antigravity recorded in a Git repository, the task runs
in the root of the checkout. If that checkout is a linked worktree, the task belongs to the project of the main checkout
and runs in the worktree.

### CLI inactivity

For any provider, add `--cli-settle-hours 0 --cli-archive-months 3` to settle even fresh CLI
threads and archive those whose last message is more than three calendar months old. Use
`--cli-settle-hours 2` to keep the first two hours active instead. Archiving takes priority.
These opt-in rules apply once at import, only to threads without an explicit source archive.
They use the most recent imported message, including assistant responses.

Codex must report `source=cli`. Claude logs must identify only the `cli` entrypoint.
Pass `--claude-desktop` to exclude matching Desktop records even if their logs say CLI.
Antigravity must report `source=CORTEX_TRAJECTORY_SOURCE_CLI`.

## Matching projects

Git's common directory identifies the main checkout. Existing linked worktrees retain their checkout path.
Deleted Claude worktrees under `.claude/worktrees` use the parent project. For deleted Codex worktrees the importer
looks for a unique Git remote match. With `--repos DIR` it also checks `DIR/owner/repo` and `DIR/repo` against
their origin URLs. Missing worktrees are never recreated. Ordinary non-Git folders remain separate projects.

Use repeatable mappings for ambiguous clones or renamed folders.

```sh
node src/cli.js codex --map "https://github.com/example/repo.git=$HOME/src/repo" --list
node src/cli.js claude --map "/old/location=$HOME/src/repo" --list
node src/cli.js antigravity --map "outside-of-project=$HOME/src/repo" --map "automations=$HOME/src/automations" --list
```

## Data and recovery

| Source | Default home | Input |
| --- | --- | --- |
| Codex | `CODEX_HOME` or `~/.codex` | `state_5.sqlite`, `thread_history_1.sqlite`, optional `session_index.jsonl` |
| Claude Code | `CLAUDE_CONFIG_DIR` or `~/.claude` | `projects/*/*.jsonl` |
| Antigravity | `ANTIGRAVITY_HOME` or `~/.gemini/antigravity` | `conversation_summaries.db`, `brain/*/.system_generated/logs/transcript_full.jsonl` (or `transcript.jsonl`), optional `annotations/*.pbtxt` and `../config/{config.json,projects/*.json,sidecars/*/sidecar.json}` |
| T3 Code | `T3CODE_HOME` or `~/.t3` | `userdata/statev2.sqlite` |

Override the input with `--source-home DIR` and the destination with `--t3-home DIR`.
Codex must have populated its local history database. The importer does not unpack raw rollout files.
Only import trusted profiles. Conversations and database backups may contain sensitive data.

To undo an import, stop T3 Code and move the current `statev2.sqlite` and any matching `-wal` and `-shm`
files into a separate recovery directory. Copy the printed backup to `userdata/statev2.sqlite` and restart T3.
This restores the entire database to the time of that backup, including unrelated threads.

Run `npm test` for the fixture tests and `node src/cli.js --help` for all options.
