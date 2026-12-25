import { expect, test } from "bun:test";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { OriginRef } from "@gajae-gateway/protocol";
import { PersonaLoader } from "../src/persona/persona";
import { firstmateCaptainNotice } from "../src/server/server";
import type { Store } from "../src/store";

test("bundled firstmate skill carries the FirstMate pane and command guidance", async () => {
	const home = await mkdtemp(join(tmpdir(), "gajaeway-firstmate-skill-"));
	try {
		const persona = new PersonaLoader(home);
		await Promise.all([persona.ensureWorkspace(), persona.ensureWorkspace()]);
		const skill = await readFile(join(home, "workspace", ".gjc", "skills", "firstmate", "SKILL.md"), "utf8");
		expect(skill).toContain("name: firstmate");
		expect(skill).toContain("FirstMate must not use that ordinary start for an assignment");
		expect(skill).toContain("The secondmate starts the lane");
		expect(skill).toContain("FirstMate routes work to the secondmate and never reaches past it into the lane.");
		expect(skill).toContain(
			"Approval, `work approve`, `work start --firstmate` and `work retire --firstmate` stay with FirstMate",
		);
		expect(skill).toContain("`gajaeway work retire NAME --abandon` also closes a lane-less assignment");
		expect(skill).toContain(
			"The secondmate sends `gajaeway work start --firstmate-correction` into the same lane once that lane is settled.",
		);
		expect(skill).toContain(
			"The secondmate's trusted-local correction uses `gajaeway work start --firstmate-correction",
		);
		expect(skill).toContain("`gajaeway work approve --firstmate APPROVAL_JSON_FILE`");
		expect(skill).toContain("`gajaeway work inspect NAME --task TASK_ID --op OP_REF [--native]`");
		expect(skill).not.toContain("[WAKE:lane:<name>]");
	} finally {
		await rm(home, { recursive: true, force: true });
	}
});

test("firstmateCaptainNotice carries the per-turn FirstMate routing rules", () => {
	const thread: OriginRef = { platform: "discord", kind: "thread", conversationId: "T1", parentId: "C1" };
	const assigned = {
		work: { firstmate: { threadAssigned: () => true } },
	} as unknown as Store;
	const notice = firstmateCaptainNotice(assigned, thread);
	expect(notice).toContain("## Reporting to the captain");
	expect(notice).toContain(
		"You open the next gate yourself: review, then install, then production. A secondmate may run a checklist of steps inside one gate but never crosses into the next gate.",
	);
	expect(notice).toContain(
		"When you are FirstMate and a follow-up arrives on the same task, relay the review finding or owner addition to the secondmate with [WAKE:lane:<name>], where <name> is the lane name; the gateway resolves the pane, so never copy a thread id. Do not submit the correction yourself.",
	);
	const unassigned = {
		work: { firstmate: { threadAssigned: () => false } },
	} as unknown as Store;
	expect(firstmateCaptainNotice(unassigned, thread)).toBeUndefined();
});
