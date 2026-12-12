# T3 history import

Bring local Codex and Claude Code conversations into T3 Code. Sessions from linked Git worktrees share
one project in the sidebar. The importer runs locally with Node.js 24 or later and Git. It has no npm dependencies.

Tested on macOS with Node.js 26 and T3 Code 0.1.15. The importer checks for SQLite migration 133 and refuses
other versions. It writes to internal T3 tables, so try a copy of your profile first.

## Preview

Start T3 Code once to initialize the target. Run these commands from the repository root.

```sh
node src/cli.js codex --list --repos "$HOME/Documents/code" --unarchive-days 14
node src/cli.js claude --list
```

The default mode reads both profiles and reports how many threads and messages would be imported.
Review the project paths, new project count, empty histories and unresolved workspaces before applying.
The Claude reader scans all top-level session logs even when you select a single project.

## Import

Finish active conversations and quit T3 Code, including its background server.
Add `--apply` to the preview command when you are ready. To limit the import to one repository, use its main checkout.

```sh
node src/cli.js codex --project "$HOME/src/example" --unarchive-days 14 --apply
node src/cli.js claude --project "$HOME/src/example" --apply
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
- By default all Codex archives retain their status. T3 Code 0.1.15 omits archived messages from full-text search.
  Use `--unarchive-days 14` to make recent archives searchable in T3 while keeping older ones archived.
  Add `--archive-days 14` to omit older archives entirely. Both options use the archive date.
- Claude Code reads UUID-named JSONL files under `projects/*/`, ignores sidechains and tool results, and uses
  the latest copy of a duplicated session ID. Malformed logs are reported and skipped.
- Both readers import text history. Images become placeholders. Tool calls, reasoning, file changes and provider
  resume bindings are outside the import. Continuing a thread in T3 can start a new provider session.

## Matching projects

Git's common directory identifies the main checkout. Existing linked worktrees retain their checkout path.
Deleted Claude worktrees under `.claude/worktrees` use the parent project. For deleted Codex worktrees the importer
looks for a unique Git remote match. With `--repos DIR` it also checks `DIR/owner/repo` and `DIR/repo` against
their origin URLs. Missing worktrees are never recreated. Ordinary non-Git folders remain separate projects.

Use repeatable mappings for ambiguous clones or renamed folders.

```sh
node src/cli.js codex --map "https://github.com/example/repo.git=$HOME/src/repo" --list
node src/cli.js claude --map "/old/location=$HOME/src/repo" --list
```

## Data and recovery

| Source | Default home | Input |
| --- | --- | --- |
| Codex | `CODEX_HOME` or `~/.codex` | `state_5.sqlite`, `thread_history_1.sqlite`, optional `session_index.jsonl` |
| Claude Code | `CLAUDE_CONFIG_DIR` or `~/.claude` | `projects/*/*.jsonl` |
| T3 Code | `T3CODE_HOME` or `~/.t3` | `userdata/statev2.sqlite` |

Override the input with `--source-home DIR` and the destination with `--t3-home DIR`.
Codex must have populated its local history database. The importer does not unpack raw rollout files.
Only import trusted profiles. Conversations and database backups may contain sensitive data.

To undo an import, stop T3 Code and move the current `statev2.sqlite` and any matching `-wal` and `-shm`
files into a separate recovery directory. Copy the printed backup to `userdata/statev2.sqlite` and restart T3.
This restores the entire database to the time of that backup, including unrelated threads.

Run `npm test` for the fixture tests and `node src/cli.js --help` for all options.
