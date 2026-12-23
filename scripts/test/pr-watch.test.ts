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
if [[ "$1 $2" == "pr view" ]]; then cat "$PR_DIR/view.json"; exit 0; fi
if [[ $1 == api ]]; then
  shift
  paginate=0
  endpoint=
  while (($# > 0)); do
    case $1 in
      --paginate) paginate=1; shift ;;
      --jq) shift 2 ;;
      --*) shift ;;
      *) endpoint=$1; shift ;;
    esac
  done
  case "$endpoint" in
    */reviews) file="$PR_DIR/reviews.jsonl" ;;
    */pulls/*/comments) file="$PR_DIR/review_comments.jsonl" ;;
    */issues/*/comments) file="$PR_DIR/issue_comments.jsonl" ;;
    *) file=/dev/null ;;
  esac
  if ((paginate)); then cat "$file"; else head -n 1 "$file" 2>/dev/null || true; fi
  exit 0
fi
exit 1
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
	for (const name of ["reviews.jsonl", "review_comments.jsonl", "issue_comments.jsonl"])
		writeFileSync(join(dir, name), "");
	const tick = () => {
		const result = Bun.spawnSync(["python3", WATCH, "--repo", "o/r", "--pr", "7", "--state", join(dir, "state.json")], {
			env: { PATH: `${dir}:/usr/bin:/bin`, HOME: dir, PR_DIR: dir },
			stdout: "pipe",
			stderr: "pipe",
		});
		expect(result.exitCode).toBe(0);
		return result.stdout.toString();
	};
	const calls = () =>
		existsSync(join(dir, "calls")) ? readFileSync(join(dir, "calls"), "utf8").split("\n").length - 1 : 0;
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
		expect(w.tick()).toBe(
			"PR https://github.com/o/r/pull/7 is merged. The watch stops here; remove the watch with `gajaeway monitors remove <id>`.\n",
		);
		const calls = w.calls();
		expect(w.tick()).toBe("");
		expect(w.tick()).toBe("");
		expect(w.calls()).toBe(calls);
	} finally {
		w.cleanup();
	}
});

test("reviews and review comments beyond the first API page are read", () => {
	const w = setup("OPEN");
	try {
		writeFileSync(
			join(w.dir, "reviews.jsonl"),
			[
				{ id: 1, user: "reviewer-a", state: "COMMENTED" },
				{ id: 2, user: "reviewer-b", state: "CHANGES_REQUESTED" },
			]
				.map((item) => JSON.stringify(item))
				.join("\n") + "\n",
		);
		writeFileSync(
			join(w.dir, "review_comments.jsonl"),
			[
				{ id: 10, user: "reviewer-a", path: "src/first.ts" },
				{ id: 11, user: "reviewer-b", path: "src/second.ts" },
			]
				.map((item) => JSON.stringify(item))
				.join("\n") + "\n",
		);
		const started = w.tick();
		expect(started).toContain("Reviews: 2. Review comments: 2.");
		const state = JSON.parse(readFileSync(join(w.dir, "state.json"), "utf8"));
		expect(state.reviews.map((item: { id: number }) => item.id)).toEqual([1, 2]);
		expect(state.review_comments.map((item: { id: number }) => item.id)).toEqual([10, 11]);
		expect(readFileSync(join(w.dir, "calls"), "utf8")).toContain("--paginate");
		expect(w.tick()).toBe("");
	} finally {
		w.cleanup();
	}
});

test("a state file for another pull request stops the watch and is left untouched", () => {
	for (const stale of [
		{ repo: "o/other", pr: 7 },
		{ repo: "o/r", pr: 8 },
	]) {
		const w = setup("OPEN");
		try {
			const body = JSON.stringify({ ...stale, fingerprint: "stale" });
			writeFileSync(join(w.dir, "state.json"), body);
			const result = Bun.spawnSync(
				["python3", WATCH, "--repo", "o/r", "--pr", "7", "--state", join(w.dir, "state.json")],
				{ env: { PATH: `${w.dir}:/usr/bin:/bin`, HOME: w.dir, PR_DIR: w.dir }, stdout: "pipe", stderr: "pipe" },
			);
			expect(result.exitCode).not.toBe(0);
			expect(result.stderr.toString()).toContain("belongs to");
			expect(readFileSync(join(w.dir, "state.json"), "utf8")).toBe(body);
		} finally {
			w.cleanup();
		}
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
