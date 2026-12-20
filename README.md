# pi-hunk-agent

### Demo

[![Watch demo](https://raw.githubusercontent.com/omenlog/pi-hunk-agent/main/assets/demo-cover.png)](https://github.com/user-attachments/assets/ec8c372b-fb86-46b0-b083-aeb2c7f17694)

A [Pi](https://pi.dev) extension that sends Hunk review comments to the agent one at a time and posts its final responses back to the original threads.

**Existing comments are included.** The extension tracks processed comment IDs only for the current Pi session. Starting a new session can send previously answered comments to the agent again.

## Installation

You need Node.js 24.2+, Pi, and the [Hunk CLI](https://hunk.dev) on `PATH`.

Once published, install the extension from npm:

```sh
pi install npm:pi-hunk-agent
```

Start `pi` from the repository under review. Pi checks for a Hunk review immediately. If Hunk is unavailable, Pi silently retries every 30 seconds by default.

The footer shows **● Hunk** in green when connected and **○ Hunk** in red when disconnected or paused.

- `/hunk-reconnect` retries immediately or resumes paused polling.
- `/hunk-disconnect` pauses polling and retries until you reconnect or start a new Pi session.

Enable Hunk agent notes in the review to see Pi's responses.

## Configuration

Set these optional environment variables before starting Pi. Values must be whole milliseconds from 1 to 2,147,483,647. Invalid values prevent polling from starting.

| Variable                     | Default | Purpose                           |
| ---------------------------- | ------: | --------------------------------- |
| `PI_HUNK_COMMAND_TIMEOUT_MS` |    5000 | Timeout for each Hunk CLI command |
| `PI_HUNK_POLL_INTERVAL_MS`   |    2000 | Delay between successful polls    |
| `PI_HUNK_RETRY_INTERVAL_MS`  |   30000 | Delay before retrying after errors |

```sh
PI_HUNK_COMMAND_TIMEOUT_MS=10000 PI_HUNK_POLL_INTERVAL_MS=3000 PI_HUNK_RETRY_INTERVAL_MS=15000 pi
```

To use the same settings across repositories, add these lines to your shell profile (for example, `~/.zshrc`) and start Pi from a new shell:

```sh
export PI_HUNK_COMMAND_TIMEOUT_MS=10000
export PI_HUNK_POLL_INTERVAL_MS=3000
export PI_HUNK_RETRY_INTERVAL_MS=15000
```

## How it works

1. On session start, the extension runs `hunk session comment list --repo <cwd> --type user --json`. It waits two seconds between polls by default and stops polling when the session closes.
2. For each unprocessed user comment, Pi receives a visible follow-up with the comment text, file path, and starting line when available. This includes user replies, even those containing only `x` or `d`.
3. The agent is asked to address the comment if appropriate and write a concise reply. Once the agent settles, the extension posts the final assistant text with `hunk session comment add --reply-to <noteId> --summary <text> --author pi` before moving to the next comment.

If the agent is interrupted or returns no text, the extension skips the reply and the comment remains eligible for the next poll. The extension records the comment ID when the reply command returns, without checking its exit code. A failed reply can therefore go unnoticed. Reconnecting within a Pi session preserves processed comment IDs and never starts a second poller.
