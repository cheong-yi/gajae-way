import { expect, test } from "bun:test";
import {
	appendFileSync,
	chmodSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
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
if [[ -f "$PR_DIR/slow" ]]; then sleep "$(cat "$PR_DIR/slow")"; fi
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
    *) exit 1 ;;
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
	const checks = (rollup: object[], head = "abc123") => {
		const saved = JSON.parse(readFileSync(join(dir, "view.json"), "utf8"));
		writeFileSync(join(dir, "view.json"), JSON.stringify({ ...saved, headRefOid: head, statusCheckRollup: rollup }));
	};
	const add = (file: string, item: object) => appendFileSync(join(dir, `${file}.jsonl`), `${JSON.stringify(item)}\n`);
	view(state);
	for (const name of ["reviews.jsonl", "review_comments.jsonl"]) writeFileSync(join(dir, name), "");
	const stored = new Set<string>();
	/** One run as the gateway sees it: a line it already holds, printed again with exit code 78, is nothing new. */
	const tick = (exitCode?: number) => {
		const result = Bun.spawnSync(["python3", WATCH, "--repo", "o/r", "--pr", "7", "--state", join(dir, "state.json")], {
			env: { PATH: `${dir}:/usr/bin:/bin`, HOME: dir, PR_DIR: dir },
			stdout: "pipe",
			stderr: "pipe",
		});
		const line = result.stdout.toString();
		expect(result.exitCode).toBe(exitCode ?? (line ? 78 : 0));
		if (exitCode === undefined && stored.has(line)) return "";
		stored.add(line);
		return line;
	};
	const calls = () =>
		existsSync(join(dir, "calls")) ? readFileSync(join(dir, "calls"), "utf8").split("\n").length - 1 : 0;
	return { dir, view, checks, add, tick, calls, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

test("an open PR watch prints once, then stays quiet with no age limit", () => {
	const w = setup("OPEN");
	try {
		expect(w.tick()).toStartWith("Watching PR https://github.com/o/r/pull/7.");
		// The view, the reviews and the review comments are the only reads.
		expect(w.calls()).toBe(3);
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

test("a merged or closed PR prints its final line and exits as finished until its monitor ends", () => {
	for (const state of ["MERGED", "CLOSED"]) {
		const w = setup("OPEN");
		try {
			w.tick();
			w.view(state);
			const line = `PR https://github.com/o/r/pull/7 is ${state.toLowerCase()}. The watch stops here; remove the watch with \`gajaeway monitors remove <id>\`.\n`;
			expect(w.tick(79)).toBe(line);
			// The gateway ends the monitor once it has the line. Until then the line is repeated, never lost.
			expect(w.tick(79)).toBe(line);
		} finally {
			w.cleanup();
		}
	}
});

test("a state file stopped by an earlier version ends the watch with no second line and no GitHub call", () => {
	const w = setup("MERGED");
	try {
		writeFileSync(join(w.dir, "state.json"), JSON.stringify({ repo: "o/r", pr: 7, reviews: [], stopped: "closed" }));
		expect(w.tick(79)).toBe("");
		expect(w.calls()).toBe(0);
	} finally {
		w.cleanup();
	}
});

const run = (name: string, conclusion: string, more: object = {}) => ({
	__typename: "CheckRun",
	name,
	workflowName: "CI",
	status: conclusion ? "COMPLETED" : "IN_PROGRESS",
	conclusion,
	startedAt: "2026-12-24T10:00:00Z",
	...more,
});
const status = (context: string, state: string) => ({
	__typename: "StatusContext",
	context,
	state,
	startedAt: "2026-12-24T10:00:00Z",
});

test("a new change request, review comment or failed check prints one changed line", () => {
	const w = setup("OPEN");
	try {
		w.tick();
		w.add("reviews", { id: 1, user: "reviewer-a", state: "CHANGES_REQUESTED" });
		let line = w.tick();
		expect(line).toStartWith("PR https://github.com/o/r/pull/7 changed.");
		expect(line).toContain("reviewer-a CHANGES_REQUESTED");
		expect(w.tick()).toBe("");
		w.add("review_comments", { id: 10, user: "reviewer-b", path: "src/a.ts" });
		line = w.tick();
		expect(line).toStartWith("PR https://github.com/o/r/pull/7 changed.");
		expect(line).toContain("reviewer-b src/a.ts");
		expect(w.tick()).toBe("");
		// An approval needs no code edit.
		w.add("reviews", { id: 2, user: "reviewer-a", state: "APPROVED" });
		expect(w.tick()).toBe("");
	} finally {
		w.cleanup();
	}
});

test("check runs and commit statuses fail by the same rule as the gateway", () => {
	for (const [failed, name] of [
		...["FAILURE", "TIMED_OUT", "CANCELLED", "ACTION_REQUIRED", "STARTUP_FAILURE"].map(
			(conclusion) => [run("build", conclusion), "build"] as const,
		),
		[status("ci/legacy", "FAILURE"), "ci/legacy"],
		[status("ci/legacy", "ERROR"), "ci/legacy"],
	] as const) {
		const w = setup("OPEN");
		try {
			w.checks([run("build", "SUCCESS"), status("ci/legacy", "PENDING")]);
			w.tick();
			w.checks([failed]);
			const line = w.tick();
			expect(line).toStartWith("PR https://github.com/o/r/pull/7 changed.");
			expect(line).toContain(name);
			expect(w.tick()).toBe("");
		} finally {
			w.cleanup();
		}
	}
	const w = setup("OPEN");
	try {
		w.tick();
		w.checks([
			...["SUCCESS", "NEUTRAL", "SKIPPED", "STALE", ""].map((conclusion, n) => run(`run-${n}`, conclusion)),
			status("ok", "SUCCESS"),
			status("waiting", "PENDING"),
			// Only the latest run of one check counts, in either order.
			run("rerun", "SUCCESS", { startedAt: "2026-12-24T11:00:00Z" }),
			run("rerun", "CANCELLED"),
			run("queued", "CANCELLED"),
			run("queued", "", { startedAt: "0001-01-01T00:00:00Z" }),
		]);
		expect(w.tick()).toBe("");
		// The same name in another workflow is another check.
		w.checks([run("rerun", "FAILURE"), run("rerun", "SUCCESS", { workflowName: "Other" })]);
		expect(w.tick()).toContain("rerun");
	} finally {
		w.cleanup();
	}
});

test("a check that fails again on a new head prints again, and an old state file stays quiet", () => {
	const w = setup("OPEN");
	try {
		w.checks([run("build", "FAILURE")]);
		w.tick();
		// State files from before the head was saved carry no head.
		const path = join(w.dir, "state.json");
		const { head: _head, ...old } = JSON.parse(readFileSync(path, "utf8"));
		writeFileSync(path, JSON.stringify(old));
		expect(w.tick()).toBe("");
		w.checks([run("build", "FAILURE")], "def456");
		expect(w.tick()).toContain("changed. Head def456.");
		expect(w.tick()).toBe("");
		w.checks([run("build", "SUCCESS")], "789abc");
		expect(w.tick()).toBe("");
	} finally {
		w.cleanup();
	}
});

test("checks that differ only past the printed name or in their workflow are different checks", () => {
	const w = setup("OPEN");
	try {
		const long = "x".repeat(120);
		w.tick();
		w.checks([run(`${long}-a`, "FAILURE"), run(`${long}-b`, "SUCCESS")]);
		expect(w.tick()).toContain(`Failed checks: 1 (${long}).`);
		// The second one fails too: its printed name is the same, the check is not.
		w.checks([run(`${long}-a`, "FAILURE"), run(`${long}-b`, "FAILURE")]);
		expect(w.tick()).toContain("Failed checks: 2 (");
		w.checks([run("test", "FAILURE", { workflowName: "a" })]);
		expect(w.tick()).toContain("Failed checks: 1 (test).");
		w.checks([run("test", "FAILURE", { workflowName: "a" }), run("test", "FAILURE", { workflowName: "b" })]);
		expect(w.tick()).toContain("Failed checks: 2 (test, test).");
		expect(w.tick()).toBe("");
	} finally {
		w.cleanup();
	}
});

test("a state file with printed check names stays quiet once, then tells the checks apart", () => {
	const w = setup("OPEN");
	try {
		const long = "x".repeat(130);
		w.checks([run(long, "FAILURE"), run("test", "FAILURE", { workflowName: "a" }), status("ci/old", "FAILURE")]);
		// The earlier script saved the cut names of the failed checks.
		writeFileSync(
			join(w.dir, "state.json"),
			JSON.stringify({
				repo: "o/r",
				pr: 7,
				reviews: [],
				review_comments: [],
				failed: ["ci/old", "test", long.slice(0, 120)],
				head: "abc123",
			}),
		);
		expect(w.tick()).toBe("");
		w.checks([run(long, "FAILURE"), run("test", "FAILURE", { workflowName: "b" }), status("ci/old", "FAILURE")]);
		expect(w.tick()).toContain("Failed checks: 3 (");
	} finally {
		w.cleanup();
	}
});

test("a rollback to the earlier script and forward again reports what fails after it, each time", async () => {
	const w = setup("OPEN");
	const path = join(w.dir, "state.json");
	const read = () => JSON.parse(readFileSync(path, "utf8"));
	/** What the earlier script saves: its own fields, and every field it does not know as it was. */
	const earlier = (fields: object) => writeFileSync(path, JSON.stringify({ ...read(), head: "abc123", ...fields }));
	try {
		w.checks([run("build", "FAILURE")]);
		expect(w.tick()).toStartWith("Watching PR");
		for (let round = 0; round < 2; round++) {
			// The check passed while the earlier script ran, and fails again on the same head.
			earlier({ failed: [] });
			expect(w.tick()).toContain("changed. Head abc123.");
			expect(w.tick()).toBe("");
			// It still fails, and the earlier script has reported it: nothing to say, not even an old line.
			earlier({ failed: ["build"] });
			expect(w.tick(0)).toBe("");
			expect(read()).not.toHaveProperty("failed");
			// The time that keeps two lines apart counts seconds.
			await Bun.sleep(1_100);
		}
	} finally {
		w.cleanup();
	}
});

test("a GitHub error on the first run after a rollback is repeated until GitHub answers", () => {
	const w = setup("OPEN");
	const path = join(w.dir, "state.json");
	try {
		w.tick();
		writeFileSync(
			path,
			JSON.stringify({ ...JSON.parse(readFileSync(path, "utf8")), failed: [], error_line: "An old error." }),
		);
		writeFileSync(join(w.dir, "reviews.jsonl"), "not json");
		const line = w.tick();
		expect(line).toContain("cannot read GitHub: github_invalid.");
		// The gateway may have missed it, so the run after prints the same line.
		expect(w.tick(78)).toBe(line);
		writeFileSync(join(w.dir, "reviews.jsonl"), "");
		w.checks([run("build", "FAILURE")]);
		expect(w.tick()).toContain("Failed checks: 1 (build).");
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

test("a slow GitHub ends in one error line inside the gateway's 30 second limit", () => {
	const w = setup("OPEN");
	try {
		// No single call is slow enough to fail; together they pass the limit.
		writeFileSync(join(w.dir, "slow"), "11");
		const started = Date.now();
		expect(w.tick()).toStartWith("PR o/r#7 watch cannot read GitHub: TimeoutExpired. Noted ");
		expect(Date.now() - started).toBeLessThan(25_000);
		rmSync(join(w.dir, "slow"));
		expect(w.tick()).toStartWith("Watching PR https://github.com/o/r/pull/7.");
	} finally {
		w.cleanup();
	}
}, 60_000);

test("a large change prints counts, the first items and the link", () => {
	const w = setup("OPEN");
	try {
		w.tick();
		const long = "deep/".repeat(200);
		for (let id = 1; id <= 600; id++) {
			w.add("review_comments", { id, user: "reviewer-a", path: `${long}${id}.ts` });
			w.add("reviews", { id, user: `reviewer-${id}`, state: "CHANGES_REQUESTED" });
		}
		w.checks(Array.from({ length: 100 }, (_, n) => run(`check-${n}-${"x".repeat(300)}`, "FAILURE")));
		const line = w.tick();
		expect(line).toStartWith("PR https://github.com/o/r/pull/7 changed.");
		expect(line).toContain("Failed checks: 100 (check-0-");
		expect(line).toContain("New reviews: 600 (reviewer-1 CHANGES_REQUESTED, ");
		expect(line).toContain("New review comments: 600 (reviewer-a deep/");
		expect(line.length).toBeLessThan(4096);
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

/** The release step of docs/deployment.md, run as written against a scratch home. */
function releaseStep() {
	const dir = mkdtempSync(join(tmpdir(), "pr-watch-step-"));
	const repo = join(import.meta.dir, "..", "..");
	const section = readFileSync(join(repo, "docs", "deployment.md"), "utf8").split("### Release step: the PR watch")[1];
	const [install, rollback] = [...(section ?? "").matchAll(/```sh\n([\s\S]*?)```/g)].map((match) => match[1] ?? "");
	const home = join(dir, "state");
	const kept = join(home, "backups", "swap-1");
	mkdirSync(kept, { recursive: true });
	mkdirSync(join(dir, "bin"));
	const copies = ["a", "b c", "d"].map((name) => join(dir, name, "pr-watch.py"));
	for (const copy of copies) {
		mkdirSync(join(copy, ".."));
		writeFileSync(copy, `old ${copy}\n`);
	}
	const list = (paths: string[], exitCode = 0) => {
		const monitors = paths.map((path) => ({ trigger: { kind: "script", command: [path, "--pr", "7"] } }));
		writeFileSync(
			join(dir, "bin", "gajaeway"),
			`#!/bin/sh\ncat <<'EOF'\n${JSON.stringify({ monitors })}\nEOF\nexit ${exitCode}\n`,
			{ mode: 0o755 },
		);
	};
	list([...copies, "/srv/other.py"]);
	const run = (block: string | undefined, shell: string[] = []) => {
		const lines = (block ?? "")
			.replaceAll("/home/cheongnet/gajaeway/state", home)
			.replaceAll("/home/cheongnet/gajaeway/bin", join(dir, "bin"))
			.replaceAll("swap-<stamp>", "swap-1");
		expect(lines).not.toContain("/home/cheongnet");
		return Bun.spawnSync(["bash", "-c", [...shell, lines].join("\n")], { cwd: repo, stdout: "pipe", stderr: "pipe" });
	};
	return {
		copies,
		kept,
		list,
		install: () => run(install),
		rollback: () => run(rollback, [`B='${kept}'`]),
		read: () => copies.map((copy) => readFileSync(copy, "utf8")),
		cleanup: () => rmSync(dir, { recursive: true, force: true }),
	};
}

test("the documented release step installs every copy, keeps the first backup, and rolls back", () => {
	const w = releaseStep();
	try {
		const before = w.read();
		const released = readFileSync(WATCH, "utf8");
		for (let round = 0; round < 2; round++) {
			expect(w.install().exitCode).toBe(0);
			expect(w.read()).toEqual(before.map(() => released));
		}
		expect(w.rollback().exitCode).toBe(0);
		expect(w.read()).toEqual(before);
	} finally {
		w.cleanup();
	}
});

for (const [when, arrange, first] of [
	["the monitor list fails", (w: ReturnType<typeof releaseStep>) => w.list([], 1), false],
	["a named copy is gone", (w: ReturnType<typeof releaseStep>) => rmSync(w.copies[1]!), false],
	[
		"a copy cannot be replaced",
		(w: ReturnType<typeof releaseStep>) => mkdirSync(`${w.copies[1]}.new/x`, { recursive: true }),
		true,
	],
] as const) {
	test(`the documented install stops with an error when ${when}`, () => {
		const w = releaseStep();
		try {
			arrange(w);
			expect(w.install().exitCode).not.toBe(0);
			expect(readFileSync(w.copies[0]!, "utf8").startsWith("old")).toBe(!first);
			// Nothing after the failed step ran, and no half list is left for the rollback.
			expect(readFileSync(w.copies[2]!, "utf8")).toStartWith("old");
			expect(existsSync(join(w.kept, "pr-watch-paths"))).toBe(first);
			if (!first) return;
			rmSync(`${w.copies[1]}.new`, { recursive: true });
			expect(w.rollback().exitCode).toBe(0);
			expect(w.read()).toEqual(w.copies.map((copy) => `old ${copy}\n`));
		} finally {
			w.cleanup();
		}
	});
}

test("the documented rollback stops with an error on a lost backup or a lost list", () => {
	for (const lost of ["backup", "list"]) {
		const w = releaseStep();
		try {
			expect(w.install().exitCode).toBe(0);
			rmSync(join(w.kept, lost === "list" ? "pr-watch-paths" : `pr-watch${w.copies[1]}`));
			expect(w.rollback().exitCode).not.toBe(0);
			expect(readFileSync(w.copies[2]!, "utf8")).not.toStartWith("old");
		} finally {
			w.cleanup();
		}
	}
});
