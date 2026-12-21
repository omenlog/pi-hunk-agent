import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Config, Data, Effect, Schedule, Schema, Stream } from "effect";
import { Atom, AtomRegistry } from "effect/reactivity";

export class ErrorGettingNotes extends Data.TaggedError("ErrorGettingNotes")<{ message: string }> {}
export class ErrorDeletingNote extends Data.TaggedError("ErrorDeletingNote")<{ message: string }> {}
export class ErrorSendingResponse extends Data.TaggedError("ErrorSendingResponse")<{
	message: string;
}> {}

const LineRange = Schema.Tuple([Schema.Finite, Schema.Finite]);

const HunkDataSchema = Schema.Struct({
	comments: Schema.Array(
		Schema.Struct({
			noteId: Schema.String,
			parentId: Schema.optional(Schema.String),
			oldRange: Schema.optional(LineRange),
			newRange: Schema.optional(LineRange),
			filePath: Schema.String,
			body: Schema.String,
		}),
	),
});

// creating decoder function from schema
const decodeHunkData = Schema.decodeEffect(Schema.fromJsonString(HunkDataSchema));
export type HunkData = typeof HunkDataSchema.Type;
export type Note = HunkData["comments"][number];

// Used by Config.schema below to parse the timeout and polling environment variables.
// Values must be positive whole milliseconds within Node's supported timer range.
const Milliseconds = Schema.NumberFromString.check(
	Schema.isInt(),
	Schema.isBetween({ minimum: 1, maximum: 2_147_483_647 }),
);

const settings = Config.all({
	commandTimeoutMs: Config.schema(Milliseconds, "PI_HUNK_COMMAND_TIMEOUT_MS").pipe(
		Config.withDefault(5_000),
	),
	pollIntervalMs: Config.schema(Milliseconds, "PI_HUNK_POLL_INTERVAL_MS").pipe(
		Config.withDefault(2_000),
	),
	retryIntervalMs: Config.schema(Milliseconds, "PI_HUNK_RETRY_INTERVAL_MS").pipe(
		Config.withDefault(30_000),
	),
});

type HunkStatus = "connected" | "disconnected";

class Hunk {
	static create(pi: ExtensionAPI, repo: string) {
		return settings.pipe(Effect.map((config) => new Hunk(pi, repo, config)));
	}

	private readonly commands = {
		listComments: (signal: AbortSignal): Parameters<ExtensionAPI["exec"]> => [
			"hunk",
			["session", "comment", "list", "--repo", this.repo, "--type", "user", "--json"],
			{ cwd: this.repo, timeout: this.config.commandTimeoutMs, signal },
		],
		replyToComment: (
			signal: AbortSignal,
			noteId: string,
			response: string,
		): Parameters<ExtensionAPI["exec"]> => [
			"hunk",
			[
				"session",
				"comment",
				"add",
				"--repo",
				this.repo,
				"--reply-to",
				noteId,
				"--summary",
				response,
				"--author",
				"pi",
			],
			{ cwd: this.repo, timeout: this.config.commandTimeoutMs, signal },
		],
		removeComment: (signal: AbortSignal, commentId: string): Parameters<ExtensionAPI["exec"]> => [
			"hunk",
			["session", "comment", "rm", "--repo", this.repo, "--type", commentId, "--json"],
			{ cwd: this.repo, timeout: this.config.commandTimeoutMs, signal },
		],
	};

	private processedCommentIds: Set<string>;

	private constructor(
		private pi: ExtensionAPI,
		private repo: string,
		private config: { commandTimeoutMs: number; pollIntervalMs: number; retryIntervalMs: number },
		private readonly statusAtom = Atom.make<HunkStatus>("disconnected"),
		private readonly atomRegistry = AtomRegistry.make(),
	) {
		this.processedCommentIds = new Set();
	}

	get retryIntervalMs() {
		return this.config.retryIntervalMs;
	}

	private updateStatus(newStatus: HunkStatus) {
		this.atomRegistry.set(this.statusAtom, newStatus);
	}

	get status() {
		return this.atomRegistry.get(this.statusAtom);
	}

	subscribeStatus(observer: (_: HunkStatus) => void) {
		return this.atomRegistry.subscribe(this.statusAtom, observer, { immediate: true });
	}

	private filterProcessedComments({ comments }: HunkData) {
		return comments.flatMap((comment) => {
			if (this.processedCommentIds.has(comment.noteId)) return [];

			return comment;
		});
	}

	private getNotes() {
		const execEffect = Effect.tryPromise({
			try: (signal) => this.pi.exec(...this.commands.listComments(signal)),
			catch: (cause) =>
				new ErrorGettingNotes({
					message: cause instanceof Error ? cause.message : String(cause),
				}),
		});

		return execEffect.pipe(
			Effect.flatMap((result) =>
				result.code === 0
					? Effect.succeed(result.stdout)
					: Effect.fail(
							new ErrorGettingNotes({
								message: result.stderr.trim() || `Hunk exited with code ${result.code}`,
							}),
						),
			),
			Effect.flatMap(decodeHunkData),
		);
	}

	send(noteId: string, response: string) {
		return Effect.tryPromise({
			try: (signal) => this.pi.exec(...this.commands.replyToComment(signal, noteId, response)),
			catch: (cause) =>
				new ErrorSendingResponse({
					message: cause instanceof Error ? cause.message : String(cause),
				}),
		}).pipe(
			Effect.tap(
				Effect.sync(() => {
					this.processedCommentIds.add(noteId);
				}),
			),
		);
	}

	private deleteNote(noteId: string) {
		return Effect.tryPromise({
			try: (signal) => this.pi.exec(...this.commands.removeComment(signal, noteId)),
			catch: (cause) =>
				new ErrorDeletingNote({
					message: cause instanceof Error ? cause.message : String(cause),
				}),
		}).pipe(
			Effect.tap(
				Effect.sync(() => {
					this.processedCommentIds.delete(noteId);
				}),
			),
		);
	}

	deleteThread(noteId: string) {
		return this.getNotes().pipe(
			Effect.map(buildNotesMap),
			Effect.map(getThreadNotesIds(noteId)),
			Effect.tap((idsToDelete) =>
				Effect.forEach(idsToDelete, (id) => this.deleteNote(id), { discard: true }),
			),
		);
	}

	get notes$() {
		return Stream.fromEffectSchedule(
			this.getNotes().pipe(
				Effect.tap(() => Effect.sync(() => this.updateStatus("connected"))),
				Effect.map((data) => this.filterProcessedComments(data)),
			),
			Schedule.spaced(this.config.pollIntervalMs),
		).pipe(
			Stream.flattenIterable,
			Stream.ensuring(Effect.sync(() => this.updateStatus("disconnected"))),
		);
	}

	tearDown() {
		this.atomRegistry.dispose();
	}
}

function getThreadNotesIds(noteId: string) {
	return (notesMap: Record<string, Note>) => {
		let currentNoteId = noteId;

		const threadNotesId = [];
		threadNotesId.push(currentNoteId);

		while (notesMap[currentNoteId].parentId) {
			const parentId = notesMap[currentNoteId].parentId;
			if (parentId) {
				currentNoteId = parentId;
				threadNotesId.push(currentNoteId);
			}
		}

		return threadNotesId;
	};
}

function buildNotesMap({ comments }: HunkData): Record<string, Note> {
	return comments.reduce(
		(acc, current) => {
			acc[current.noteId] = current;
			return acc;
		},
		{} as Record<string, Note>,
	);
}

export default Hunk;
