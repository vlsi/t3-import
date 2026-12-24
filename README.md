# T3 history import

Bring local Codex, Claude Code, and Antigravity conversations into T3 Code. Sessions from linked Git worktrees share
one project in the sidebar. The importer runs locally with Node.js 24 or later and Git. It has no npm dependencies.

Tested on macOS with Node.js 26 and T3 Code 0.1.15, 0.1.16, 0.1.17 and 0.1.18-nightly.20261222.6614. The importer
accepts SQLite migrations 133–176, which cover these versions, and refuses others, such as later nightly builds.
It writes to internal T3 tables, so try a copy of your profile first.

## Preview

Start T3 Code once to initialize the target. Run these commands from the repository root.

```sh
node src/cli.js codex --list --repos "$HOME/Documents/code" --settle-months 3
node src/cli.js claude --list
node src/cli.js antigravity --list
```

The default mode reads the selected profile and reports how many threads and messages would be imported.
Review the project paths, new project count, empty histories, skipped sessions and unresolved workspaces before
applying. A skipped session is one whose history cannot be read in full; the output gives the reason for each.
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
  `archived: false` overriding stale search-index entries) and `conversations_fts`. Conversations without a workspace
  URI report their `project_id` (such as `outside-of-project`) as an unresolved workspace unless mapped with `--map`.
- All three readers import text history. Images become placeholders, and so do other Antigravity attachments. Tool calls,
  reasoning, file changes and provider resume bindings are outside the import. Continuing a thread in T3 can start a new
  provider session. A session with no recorded model gets the default model that T3 Code 0.1.17 uses
  for its provider.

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
node src/cli.js antigravity --map "outside-of-project=$HOME/src/repo" --list
```

## Data and recovery

| Source | Default home | Input |
| --- | --- | --- |
| Codex | `CODEX_HOME` or `~/.codex` | `state_5.sqlite`, `thread_history_1.sqlite`, optional `session_index.jsonl` |
| Claude Code | `CLAUDE_CONFIG_DIR` or `~/.claude` | `projects/*/*.jsonl` |
| Antigravity | `ANTIGRAVITY_HOME` or `~/.gemini/antigravity` | `conversation_summaries.db`, `brain/*/.system_generated/logs/transcript_full.jsonl` (or `transcript.jsonl`), optional `annotations/*.pbtxt` |
| T3 Code | `T3CODE_HOME` or `~/.t3` | `userdata/statev2.sqlite` |

Override the input with `--source-home DIR` and the destination with `--t3-home DIR`.
Codex must have populated its local history database. The importer does not unpack raw rollout files.
Only import trusted profiles. Conversations and database backups may contain sensitive data.

To undo an import, stop T3 Code and move the current `statev2.sqlite` and any matching `-wal` and `-shm`
files into a separate recovery directory. Copy the printed backup to `userdata/statev2.sqlite` and restart T3.
This restores the entire database to the time of that backup, including unrelated threads.

Run `npm test` for the fixture tests and `node src/cli.js --help` for all options.
