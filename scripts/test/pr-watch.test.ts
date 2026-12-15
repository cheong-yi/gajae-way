import { expect, test } from "bun:test";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const WATCH = join(import.meta.dir, "..", "pr-watch.py");

/** A fake `gh` that answers from `$PR_DIR` and logs each call. */
function fakeGh(dir: string): void {
	const path = join(dir, "gh");
	writeFileSync(
		path,
		`#!/usr/bin/env bash
echo "$*" >>"$PR_DIR/calls"
case "$1 $2" in
  "pr view") cat "$PR_DIR/view.json" ;;
  "api "*) echo '[]' ;;
  *) exit 1 ;;
esac
`,
	);
	chmodSync(path, 0o755);
}

function setup(state: string) {
	const dir = mkdtempSync(join(tmpdir(), "pr-watch-"));
	fakeGh(dir);
	const view = (prState: string) =>
		writeFileSync(
			join(dir, "view.json"),
			JSON.stringify({
				state: prState,
				isDraft: false,
				headRefOid: "abc123",
				reviewDecision: "",
				statusCheckRollup: [],
				url: "https://github.com/o/r/pull/7",
			}),
		);
	view(state);
	const tick = () => {
		const result = Bun.spawnSync(
			["python3", WATCH, "--repo", "o/r", "--pr", "7", "--state", join(dir, "state.json")],
			{ env: { PATH: `${dir}:/usr/bin:/bin`, HOME: dir, PR_DIR: dir }, stdout: "pipe", stderr: "pipe" },
		);
		expect(result.exitCode).toBe(0);
		return result.stdout.toString();
	};
	const calls = () => (existsSync(join(dir, "calls")) ? readFileSync(join(dir, "calls"), "utf8").split("\n").length - 1 : 0);
	return { dir, view, tick, calls, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

test("an open PR watch prints once, then stays quiet with no age limit", () => {
	const w = setup("OPEN");
	try {
		expect(w.tick()).toStartWith("Watching PR https://github.com/o/r/pull/7.");
		expect(w.tick()).toBe("");
		// A watch started long ago keeps going: there is no age limit to end it.
		const path = join(w.dir, "state.json");
		const saved = JSON.parse(readFileSync(path, "utf8"));
		expect(saved).not.toHaveProperty("started_at");
		writeFileSync(path, JSON.stringify({ ...saved, started_at: "2020-01-01T00:00:00+00:00" }));
		expect(w.tick()).toBe("");
		expect(JSON.parse(readFileSync(path, "utf8"))).not.toHaveProperty("stopped");
	} finally {
		w.cleanup();
	}
});

test("a merged PR prints its final line once, then nothing and no GitHub call", () => {
	const w = setup("OPEN");
	try {
		w.tick();
		w.view("MERGED");
		expect(w.tick()).toBe("PR https://github.com/o/r/pull/7 is merged. The watch stops here; this is its final message.\n");
		const calls = w.calls();
		expect(w.tick()).toBe("");
		expect(w.tick()).toBe("");
		expect(w.calls()).toBe(calls);
	} finally {
		w.cleanup();
	}
});

test("the removed age flag is refused", () => {
	const w = setup("OPEN");
	try {
		const result = Bun.spawnSync(
			["python3", WATCH, "--repo", "o/r", "--pr", "7", "--state", join(w.dir, "s.json"), "--max-age-seconds", "60"],
			{ env: { PATH: `${w.dir}:/usr/bin:/bin`, HOME: w.dir, PR_DIR: w.dir }, stdout: "pipe", stderr: "pipe" },
		);
		expect(result.exitCode).not.toBe(0);
	} finally {
		w.cleanup();
	}
});
