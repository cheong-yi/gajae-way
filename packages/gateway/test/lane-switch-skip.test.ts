import { describe, expect, test } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { locateSavedTranscriptSync } from "../src/orchestrator/failed-turn-evidence";
import { readLaneSwitchSkip, readLaneSwitchSkipSync } from "../src/orchestrator/lane-switch-skip";
import { reportText } from "../src/orchestrator/work-lane";

const entry = (customType: string, data: unknown, timestamp = "2026-12-13T08:35:23.001Z") =>
	`${JSON.stringify({ type: "custom", customType, data, id: "id", parentId: "parent", ...(timestamp === "" ? {} : { timestamp }) })}\n`;

describe("lane model switch skip", () => {
	test("the saved transcript's last skip entry is surfaced with its reason and detail", async () => {
		const directory = await mkdtemp(join(tmpdir(), "lane-skip-"));
		try {
			const transcript = join(directory, "session.jsonl");
			await writeFile(
				transcript,
				`${entry("lane_model_switch_skip", { reason: "commit_failed", detail: "first" })}` +
					`${JSON.stringify({ type: "assistant", text: "not an entry" })}\n` +
					entry("lane_model_switch", { landed: true }) +
					entry("lane_model_switch_skip", { reason: "same_model_and_level", detail: "opencode-go/x:high" }),
			);
			const skip = {
				reason: "same_model_and_level",
				detail: "opencode-go/x:high",
				at: "2026-12-13T08:35:23.001Z",
			};
			expect(await readLaneSwitchSkip(transcript)).toEqual(skip);
			expect(readLaneSwitchSkipSync(transcript)).toEqual(skip);
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("no skip entry or an unreadable line leaves the choice unproven", async () => {
		const directory = await mkdtemp(join(tmpdir(), "lane-skip-"));
		try {
			const transcript = join(directory, "session.jsonl");
			await writeFile(transcript, entry("lane_model_switch", { landed: true }));
			expect(await readLaneSwitchSkip(transcript)).toBeUndefined();
			expect(readLaneSwitchSkipSync(transcript)).toBeUndefined();
			await writeFile(transcript, `${entry("lane_model_switch_skip", { reason: "commit_failed" })}not-json\n`);
			expect(await readLaneSwitchSkip(transcript)).toEqual({
				reason: "commit_failed",
				at: "2026-12-13T08:35:23.001Z",
			});
			expect(await readLaneSwitchSkip(join(directory, "missing.jsonl"))).toBeUndefined();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("a correction sharing its predecessor's session does not inherit the older skip", async () => {
		const directory = await mkdtemp(join(tmpdir(), "lane-skip-"));
		try {
			const transcript = join(directory, "session.jsonl");
			await writeFile(
				transcript,
				entry("lane_model_switch_skip", { reason: "commit_failed" }, "2026-12-13T08:35:23.001Z") +
					entry("lane_model_switch_skip", { reason: "same_model_and_level" }, ""),
			);
			const first = { startedAt: "2026-12-13T08:30:00.000Z", endedAt: "2026-12-13T08:40:00.000Z" };
			const corrected = { startedAt: "2026-12-13T08:50:00.000Z", endedAt: "2026-12-13T09:00:00.000Z" };
			expect(await readLaneSwitchSkip(transcript, first)).toMatchObject({ reason: "commit_failed" });
			expect(await readLaneSwitchSkip(transcript, corrected)).toBeUndefined();
			expect(readLaneSwitchSkipSync(transcript, corrected)).toBeUndefined();
			// Without a window the newest entry wins; an open second attempt claims nothing.
			expect(readLaneSwitchSkipSync(transcript)).toMatchObject({ reason: "same_model_and_level" });
			expect(readLaneSwitchSkipSync(transcript, { startedAt: "2026-12-13T08:50:00.000Z" })).toBeUndefined();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("the synchronous locator finds one plain transcript and refuses an ambiguous match", async () => {
		const directory = await mkdtemp(join(tmpdir(), "lane-skip-"));
		try {
			const sessionId = "45733672-a0cc-4534-8e88-84f705b2475d";
			const bucket = join(directory, "sessions", "bucket");
			const other = join(directory, "sessions", "other");
			await mkdir(bucket, { recursive: true });
			await mkdir(other, { recursive: true });
			const transcript = join(bucket, `2026-12-13T08-34-36-078Z_${sessionId}.jsonl`);
			await writeFile(transcript, entry("lane_model_switch_skip", { reason: "commit_failed" }));
			expect(locateSavedTranscriptSync(directory, sessionId)).toBe(transcript);
			await writeFile(join(other, `2026-12-13T09-34-36-078Z_${sessionId}.jsonl`), "");
			expect(locateSavedTranscriptSync(directory, sessionId)).toBeUndefined();
			expect(locateSavedTranscriptSync(directory, "../escape")).toBeUndefined();
		} finally {
			await rm(directory, { recursive: true, force: true });
		}
	});

	test("the lane report names the skip even when the output excerpt fills the budget", () => {
		const output = {
			disposition: "available" as const,
			excerpt: "x".repeat(4_000),
			reads: 1,
			nextReadAt: null,
			proof: null,
			knownSilence: null,
		};
		const text = reportText("a", "completed", "end_turn", "op-ref", output, undefined, undefined, false, undefined, {
			reason: "same_model_and_level",
			detail: "opencode-go/x:high",
			at: "2026-12-13T08:35:23.001Z",
		});
		expect(text).toContain("switch=skip reason=same_model_and_level");
		expect(text).toContain("switchDetail=opencode-go/x:high");
		expect(new TextEncoder().encode(text).length).toBeLessThanOrEqual(2048);
	});
});
