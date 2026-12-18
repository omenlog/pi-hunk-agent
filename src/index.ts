import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Effect, Fiber, Stream, Deferred } from "effect";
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
		"Address the note in the repository if appropriate. Then write a concise reply to the reviewer. " +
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

// function summaryFor(text: string): string {
// 	const firstLine =
// 		text
// 			.split("\n")
// 			.find((line) => line.trim())
// 			?.trim() ?? "Pi responded";
// 	return firstLine.slice(0, 240);
// }

export default function hunkExtension(pi: ExtensionAPI): void {
	let hunk: Hunk;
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

	function send(note: Note) {
		return Effect.gen(function* () {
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
			if (response) yield* hunk.send(note.noteId, response);
		});
	}

	pi.on("session_start", async (_event, ctx) => {
		hunk = new Hunk(pi, ctx.cwd);
	});

	pi.registerCommand("hunk-reconnect", {
		description: "Start or resume polling for Hunk review notes",
		handler: async (_args, ctx) => {
			if (pollingFiber) {
				notify(ctx, "Hunk polling is already running.", "info");
				return;
			}

			notify(ctx, "Starting Hunk polling.", "info");
			pollingFiber = hunk.notes$.pipe(
				Stream.runForEach(send),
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
		},
	});

	pi.on("session_shutdown", async () => {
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
