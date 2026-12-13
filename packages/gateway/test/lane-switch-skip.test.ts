import { describe, expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { readLaneSwitchSkip } from "../src/orchestrator/lane-switch-skip";
import { reportText } from "../src/orchestrator/work-lane";

const entry = (customType: string, data: unknown) =>
	`${JSON.stringify({ type: "custom", customType, data, id: "id", parentId: "parent", timestamp: "2026-12-13T08:35:23.001Z" })}\n`;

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
			expect(await readLaneSwitchSkip(transcript)).toEqual({
				reason: "same_model_and_level",
				detail: "opencode-go/x:high",
				at: "2026-12-13T08:35:23.001Z",
			});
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
