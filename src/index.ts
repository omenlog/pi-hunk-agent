import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Effect, Fiber, Stream, Deferred, Result } from "effect";
import Hunk from "./hunk.ts";
import type { Note } from "./hunk.ts";

// Minimal assistant-message shape used after runtime validation in assistantText.
type AssistantMessage = {
	role: "assistant";
	content: Array<{ type: string; text?: string }>;
};

// Formats a Hunk note as the follow-up prompt sent to the Pi agent.
function notePrompt(note: Note): string {
	const line = note.newRange?.[0] ?? note.oldRange?.[0];
	return [
		"A reviewer added this Hunk review note:",
		// JSON-encode untrusted note text so quotes and newlines have an unambiguous boundary in the prompt.
		JSON.stringify(note.body, null, 2),
		`In file ${note.filePath}${line === undefined ? "" : ` line ${line}`}`,
		"",
		"Address the note in the repository if appropriate. Then write a concise reply to the reviewer. Dont make any change to the code if the user didn't asked for it" +
			"Your final response will be posted to Hunk as a reply, so include only that reply and no preamble.",
	].join("\n");
}

// Returns the final assistant response from the event's heterogeneous message list.
function assistantText(messages: unknown[] | undefined): string {
	if (!messages) return "";

	for (let index = messages.length - 1; index >= 0; index -= 1) {
		const message = messages[index];
		if (
			typeof message !== "object" ||
			message === null ||
			!("role" in message) ||
			message.role !== "assistant" ||
			!("content" in message) ||
			!Array.isArray(message.content)
		)
			continue;

		return (message as AssistantMessage).content
			.filter((part) => part.type === "text" && typeof part.text === "string")
			.map((part) => part.text)
			.join("\n")
			.trim();
	}

	return "";
}

export default function hunkExtension(pi: ExtensionAPI): void {
	let hunk: Hunk | undefined;
	let pollingFiber: Fiber.Fiber<unknown, unknown> | undefined;
	let pendingResponse: Deferred.Deferred<string | undefined> | undefined;
	let savedResponse: string | undefined;

	function notify(
		ctx: ExtensionContext,
		message: string,
		level: "info" | "warning" | "error",
	): void {
		if (ctx.hasUI) ctx.ui.notify(message, level);
	}

	function processNote(ctx: ExtensionContext) {
		return (note: Note) => {
			return Effect.gen(function* () {
				if (note.body === "d" && hunk) {
					hunk
						.deleteThread(note.noteId)
						.pipe(Effect.catch((error) => Effect.sync(() => notify(ctx, "error", error.message))));
					return;
				}
				const deferred = yield* Deferred.make<string | undefined>();
				pendingResponse = deferred;
				savedResponse = undefined;
				pi.sendMessage(
					{
						customType: "hunk-review-note",
						content: notePrompt(note),
						display: true,
					},
					{ deliverAs: "followUp", triggerTurn: true },
				);

				const response = yield* Deferred.await(deferred);
				if (response && hunk) yield* hunk.send(note.noteId, response);
			});
		};
	}

	function startPolling(client: Hunk, ctx: ExtensionContext) {
		notify(ctx, "Starting Hunk polling.", "info");
		pollingFiber = client.notes$.pipe(
			Stream.runForEach(processNote(ctx)),
			Effect.catch(() =>
				Effect.sync(() =>
					notify(ctx, "Hunk polling stopped. Run /hunk-reconnect to retry.", "error"),
				),
			),
			Effect.runFork,
		);
		pollingFiber.addObserver(() => {
			pollingFiber = undefined;
		});
	}

	pi.registerCommand("hunk-reconnect", {
		description: "Start or resume polling for Hunk review notes",
		handler: async (_args, ctx) => {
			if (pollingFiber) {
				notify(ctx, "Hunk polling is already running.", "info");
				return;
			}

			// creating hunk instance
			if (!hunk) {
				const result = Effect.runSync(Effect.result(Hunk.create(pi, ctx.cwd)));
				if (Result.isFailure(result)) {
					notify(ctx, `Invalid Hunk configuration: ${result.failure.message}`, "error");
					return;
				}
				hunk = result.success;
			}

			startPolling(hunk, ctx);
		},
	});

	pi.on("session_shutdown", async () => {
		hunk = undefined;
		if (pollingFiber) {
			await Effect.runPromise(Fiber.interrupt(pollingFiber));
			pendingResponse = undefined;
			savedResponse = undefined;
		}
	});

	pi.on("agent_end", async (event) => {
		// save agent response and wait for agent to settle
		const isHunkResponse = event.messages.some(
			(msg) => msg.role === "custom" && msg.customType === "hunk-review-note",
		);
		if (pendingResponse && isHunkResponse) {
			savedResponse = assistantText(event.messages);
		}
	});

	pi.on("agent_settled", async (event) => {
		if (!pendingResponse) return;

		const deferred = pendingResponse;
		const response = event.aborted ? undefined : savedResponse;
		pendingResponse = undefined;
		savedResponse = undefined;
		await Effect.runPromise(Deferred.succeed(deferred, response));
	});
}
