# pi-hunk-agent

A [Pi](https://pi.dev) extension that sends Hunk review comments to the agent one at a time and posts its final responses back to the original threads.

**Existing comments are included.** The extension tracks processed comment IDs only for the current Pi session. Starting a new session can send previously answered comments to the agent again.

## Installation

You need Node.js 24.2+, Pi, and the [Hunk CLI](https://hunk.dev) on `PATH`.

Once published, install the extension from npm:

```sh
pi install npm:pi-hunk-agent
```

Start `pi` from the repository under review. When you're ready, open a Hunk review and run `/hunk-reconnect` in Pi. The extension doesn't contact Hunk until you run the command.

## How it works

1. On `/hunk-reconnect`, the extension runs `hunk session comment list --repo <cwd> --type user --json`. It waits two seconds between polls and stops polling when the session closes.
2. For each unprocessed user comment, Pi receives a visible follow-up with the comment text, file path, and starting line when available. This includes user replies, even those containing only `x` or `d`.
3. The agent is asked to address the comment if appropriate and write a concise reply. Once the agent settles, the extension posts the final assistant text with `hunk session comment add --reply-to <noteId> --summary <text> --author pi` before moving to the next comment.

If the agent is interrupted or returns no text, the extension skips the reply and the comment remains eligible for the next poll. The extension records the comment ID when the reply command returns, without checking its exit code. A failed reply can therefore go unnoticed. If polling stops, run `/hunk-reconnect` to resume. Running it while polling is active does not start a second poller.

## Development

From a local pi-hunk-agent checkout, install dependencies and run the checks:

```sh
pnpm install
pnpm check
pnpm lint
pnpm format:check
```
