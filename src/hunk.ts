import { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Data, Effect, Schedule, Schema, Stream } from "effect";

export class ErrorGettingNotes extends Data.TaggedError("ErrorGettingNotes")<{ message: string }> {}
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

export type HunkData = typeof HunkDataSchema.Type;
export type Note = HunkData["comments"][number];

class Hunk {
	private processedCommentIds: Set<string>;

	constructor(
		private pi: ExtensionAPI,
		private repo: string,
	) {
		this.processedCommentIds = new Set();
	}

	private filterProcessedComments({ comments }: HunkData) {
		return comments.flatMap((comment) => {
			if (this.processedCommentIds.has(comment.noteId)) return [];

			return comment;
		});
	}

	private getNotes() {
		const execEffect = Effect.tryPromise({
			try: (signal) =>
				this.pi.exec(
					"hunk",
					["session", "comment", "list", "--repo", this.repo, "--type", "user", "--json"],
					{ cwd: this.repo, timeout: 5_000, signal },
				),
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
			Effect.flatMap(Schema.decodeEffect(Schema.fromJsonString(HunkDataSchema))),
			Effect.map((data) => this.filterProcessedComments(data)),
		);
	}

	send(noteId: string, response: string) {
		return Effect.tryPromise({
			try: (signal) =>
				this.pi.exec(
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
					{ cwd: this.repo, timeout: 5_000, signal },
				),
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

	get notes$() {
		return Stream.fromEffectSchedule(this.getNotes(), Schedule.spaced("2 seconds")).pipe(
			Stream.flattenIterable,
		);
	}
}

export default Hunk;
