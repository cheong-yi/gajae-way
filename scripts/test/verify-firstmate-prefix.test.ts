import { afterEach, expect, test } from "bun:test";
import {
	chmodSync,
	cpSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	realpathSync,
	rmSync,
	symlinkSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";

const REPO = join(import.meta.dir, "..", "..");
const SKILL = ".gjc/skills/verify-firstmate/scripts";
const PATCHES = "packages/cli/src/patches/gajae-code";
const PIN = "0.24.1";
const PACKAGE = "node_modules/@gajae-code/coding-agent/src";
const roots: string[] = [];

afterEach(() => {
	for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function file(path: string, body: string, mode = 0o644): void {
	mkdirSync(dirname(path), { recursive: true });
	writeFileSync(path, body);
	chmodSync(path, mode);
}

/** Copies of the scripts in a scratch checkout, with every fixed path moved into a scratch folder. */
function scratch() {
	const root = realpathSync(mkdtempSync(join(tmpdir(), "vfm-prefix-")));
	roots.push(root);
	const checkout = join(root, "checkout");
	const home = join(root, "home");
	const fakes = join(root, "fakes");
	cpSync(join(REPO, SKILL), join(checkout, SKILL), { recursive: true });
	cpSync(join(REPO, PATCHES), join(checkout, PATCHES), { recursive: true });
	for (const name of [
		"test-home-guard.sh",
		"doctor-test-home.sh",
		"swap-rollback-check.sh",
		"config-guard.sh",
		"fresh-reply-check.sh",
		"disposable-repo.sh",
		"gw.sh",
	]) {
		const path = join(checkout, SKILL, name);
		const body = readFileSync(path, "utf8")
			.replaceAll("/home/cheongnet/gajaeway/test-state-firstmate-20261015", home)
			.replaceAll("/home/cheongnet/gajaeway/state", join(root, "production"))
			.replaceAll("/home/cheongnet/gajaeway/verify-scratch", join(root, "scratch"))
			.replaceAll("/etc/opensnitchd", join(root, "opensnitchd"))
			.replaceAll("PATH=/usr/bin:/bin", `PATH=${fakes}:/usr/bin:/bin`);
		expect(body).not.toContain("/home/cheongnet");
		writeFileSync(path, body);
	}
	file(
		join(fakes, "systemctl"),
		`#!/bin/sh\ncase "$*" in *is-enabled*) exit 1 ;; *is-active*) echo active ;; *) echo "GAJAEWAY_HOME=${home}" ;; esac\n`,
		0o755,
	);
	Bun.spawnSync(["/usr/bin/git", "init", "-q", checkout]);
	file(join(home, "bin", "package.json"), JSON.stringify({ gjc: { version: PIN } }));
	/** An installed prefix. A `patched` one has everything the doctor reads. */
	const prefix = (path: string, patched = true, version = PIN) => {
		const patches = join(checkout, PATCHES);
		const receipt = new Bun.CryptoHasher("sha256")
			.update(readFileSync(join(patches, `${PIN}-lane-switch.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, `${PIN}-no-soul.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, `${PIN}-maintenance-scope.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, `${PIN}-oauth-tool-admission.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, `${PIN}-await-hold.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, `${PIN}-switched-turn-error.patch`)))
			.update("\0")
			.update(readFileSync(join(patches, "gajaeway-lane.ts")))
			.digest("hex");
		file(join(path, "bin", "gjc"), `#!/bin/sh\necho gjc/${version}\n`, 0o755);
		file(join(path, ".lane-switch-patch.sha256"), patched ? receipt : "stale");
		file(
			join(path, PACKAGE, "sdk/gajaeway-lane.ts"),
			patched ? readFileSync(join(patches, "gajaeway-lane.ts"), "utf8") : "stale",
		);
		file(
			join(path, PACKAGE, "session/agent-session.ts"),
			'runtimeAdapters: new URL("../extensibility/gjc-plugins/runtime-adapters.ts", import.meta.url).href\n',
		);
		file(join(path, PACKAGE, "extensibility/gjc-plugins/runtime-adapters.ts"), "");
		file(join(path, PACKAGE, "prompts/system/system-prompt.md"), patched ? "prompt" : "<soul>");
	};
	const current = (target: string) => symlinkSync(target, join(home, "gjc", "current"));
	const run = (name: string, args: string[] = []) => {
		const result = Bun.spawnSync(["bash", join(checkout, SKILL, name), ...args], {
			env: { PATH: `${fakes}:/usr/bin:/bin`, HOME: root, TMPDIR: root },
			stdout: "pipe",
			stderr: "pipe",
		});
		return { exitCode: result.exitCode, text: `${result.stdout}${result.stderr}` };
	};
	return { root, checkout, home, gjc: join(home, "gjc"), prefix, current, run };
}

/** The doctor's lines on the installed prefix. The others need a running daemon. */
const verdicts = (text: string) =>
	text
		.split("\n")
		.filter((line) => /^(PASS|FAIL) (pin|installed)/.test(line))
		.map((line) => line.slice(0, 4));

test("the doctor reads the folder that current resolves to, not the one named after the pin", () => {
	for (const [bare, target] of [
		["stale", `${PIN}+0a0b0c0d`],
		["absent", `${PIN}+0a0b0c0d`],
		["link", PIN],
	] as const) {
		const s = scratch();
		s.prefix(join(s.gjc, `${PIN}+0a0b0c0d`));
		if (bare === "stale") s.prefix(join(s.gjc, PIN), false);
		if (bare === "link") symlinkSync(`${PIN}+0a0b0c0d`, join(s.gjc, PIN));
		s.current(target);
		const { text } = s.run("doctor-test-home.sh");
		expect(verdicts(text)).toEqual(["PASS", "PASS", "PASS"]);
		expect(text).toContain(`${s.gjc}/${PIN}+0a0b0c0d/`);
	}
});

test("the doctor fails an unpatched, outside, missing or other-version current beside a good pin folder", () => {
	for (const kind of ["unpatched", "outside", "missing", "other version"]) {
		const s = scratch();
		s.prefix(join(s.gjc, PIN));
		if (kind === "unpatched") s.prefix(join(s.gjc, `${PIN}+1`), false);
		if (kind === "outside") s.prefix(join(s.root, "elsewhere"));
		if (kind === "other version") s.prefix(join(s.gjc, `${PIN}+1`), true, "0.21.1");
		if (kind !== "missing") s.current(kind === "outside" ? join(s.root, "elsewhere") : `${PIN}+1`);
		const { exitCode, text } = s.run("doctor-test-home.sh");
		expect(exitCode).toBe(1);
		expect(verdicts(text)[0]).toBe("FAIL");
		if (kind !== "other version") expect(verdicts(text)).toEqual(["FAIL", "FAIL", "FAIL"]);
	}
});

test("the doctor fails a firewall rule that does not accept the session host of the folder in use", () => {
	const folder = `${PIN}+0a0b0c0d`;
	const s = scratch();
	s.prefix(join(s.gjc, folder));
	s.current(folder);
	const firewall = () =>
		s
			.run("doctor-test-home.sh")
			.text.split("\n")
			.filter((line) => /^(PASS|FAIL) firewall/.test(line));
	const rule = (version: string, enabled = true, action = "allow") => {
		const source = `${s.gjc}/${version}/node_modules/@gajae-code/coding-agent/src`;
		const data = `^(bun ${s.gjc}/current/bin/gjc|${s.root}/[.]bun/bin/bun --no-env-file --config=${source}/sdk/broker/internal-source[.]bunfig[.]toml ${source}/cli[.]ts sdk session-host-internal)$`;
		const list = [
			{ operand: "process.path", type: "simple", data: "/other" },
			{ operand: "process.command", type: "regexp", data },
		];
		file(
			join(s.root, "opensnitchd/rules/100-app-gajaeway-gjc.json"),
			JSON.stringify({ enabled, action, operator: { type: "list", operand: "list", list } }),
		);
	};
	expect(firewall()).toEqual([expect.stringContaining("PASS firewall: no OpenSnitch rule")]);
	rule("[0-9]+[.][0-9]+[.][0-9]+([+][0-9a-f]{8})?");
	expect(firewall()).toEqual([expect.stringMatching(/^PASS firewall: the command pattern in .* are not checked$/)]);
	// The rule before the repaired form was known.
	rule("[0-9]+[.][0-9]+[.][0-9]+");
	expect(firewall()).toEqual([expect.stringMatching(/^FAIL firewall: .* does not accept .*session-host-internal$/)]);
	rule(".*", false);
	expect(firewall()[0]).toStartWith("FAIL");
	rule(".*", true, "deny");
	expect(firewall()[0]).toStartWith("FAIL");
	file(join(s.root, "opensnitchd/rules/100-app-gajaeway-gjc.json"), "{");
	expect(firewall()[0]).toStartWith("FAIL");
});

/**
 * A test home whose CLI answers `work start` as `kind` says: it writes the lane's session log
 * and starts a stand-in session host with the real argument order.
 */
function freshReplyHome(kind: string, folder = `${PIN}+0a0b0c0d`) {
	const s = scratch();
	for (const name of [folder, `${PIN}+ffffffff`]) {
		s.prefix(join(s.gjc, name));
		file(join(s.gjc, name, PACKAGE, "cli.ts"), "sleep 20\n");
	}
	s.current(folder);
	file(
		join(s.home, "bin", "gajaeway"),
		`#!/bin/bash
[[ $3 == work && $4 == retire ]] && { echo "$*" >>'${s.root}/retired'; pkill -f '${s.gjc}/.*session-host-internal'; exit 0; }
[[ $3 == work && $4 == start ]] || exit 0
kind='${kind}' cwd=$7 text=\${*: -1}
[[ $kind != refused ]] || { echo 'error: lane already belongs to another repository' >&2; exit 1; }
codes=(\${text##*: })
want=\${codes[1]}-\${codes[0]} at=$(date -u +%FT%T.000Z) run=${folder}
[[ $kind != reused ]] || at=2026-12-01T00:00:00.000Z
[[ $kind != 'other folder' ]] || run=${PIN}+ffffffff
[[ $kind != 'no reply' ]] || want=ready
log=$GAJAEWAY_HOME/broker/agent/sessions/x/s.jsonl
mkdir -p "\${log%/*}"
jq -cn --arg cwd "$cwd" --arg at "$at" '{type:"session",id:"sid-1",timestamp:$at,cwd:$cwd}' >"$log"
jq -cn --arg text "$text" '{type:"message",message:{role:"user",content:[{type:"text",text:$text}]}}' >>"$log"
jq -cn --arg text "$want" --arg at "$at" '{type:"message",timestamp:$at,message:{role:"assistant",provider:"p",model:"m",usage:{output:9},content:[{type:"text",text:$text}]}}' >>"$log"
[[ $kind != 'no host' ]] || exit 0
GJC_SESSION_ID=sid-1 setsid bash "$GAJAEWAY_HOME/gjc/$run/${PACKAGE}/cli.ts" sdk session-host-internal >/dev/null 2>&1 </dev/null &
`,
		0o755,
	);
	const result = s.run("fresh-reply-check.sh", ["run-1", "--wait", "2"]);
	return { ...result, s, repo: join(s.root, "scratch", "run-1", "repo") };
}

test("the fresh reply check passes a new session that a model answered from the repaired copy", () => {
	const { exitCode, text, s, repo } = freshReplyHome("ok");
	expect(text).toContain(`fresh-reply-check: ok copy=${s.gjc}/${PIN}+0a0b0c0d`);
	expect(exitCode).toBe(0);
	expect(readFileSync(join(s.root, "retired"), "utf8")).toMatch(/work retire fresh-run-1-[0-9a-f]{8}\n$/);
	expect(existsSync(repo)).toBe(false);
});

for (const [kind, reason] of [
	["reused", "FAIL no new session"],
	["other folder", "FAIL the session host does not run from"],
	["no reply", "FAIL no model reply"],
	["no host", "FAIL no session host process"],
] as const) {
	test(`the fresh reply check fails with ${kind}`, () => {
		const { exitCode, text } = freshReplyHome(kind);
		expect(text).toContain(reason);
		expect(text).not.toContain("fresh-reply-check: ok");
		expect(exitCode).toBe(1);
	});
}

test("the fresh reply check retires nothing when its lane did not start", () => {
	const { exitCode, text, s, repo } = freshReplyHome("refused");
	expect(text).toContain("FAIL work start fresh-run-1");
	expect(exitCode).toBe(1);
	expect(existsSync(join(s.root, "retired"))).toBe(false);
	// The start may have been accepted without an answer, so the repository stays for the operator.
	expect(text).toContain(`its repository ${repo} stays`);
	expect(existsSync(repo)).toBe(true);
});

test("the fresh reply check refuses the normal folder and starts nothing", () => {
	const { exitCode, text, repo } = freshReplyHome("ok", PIN);
	expect(text).toContain("not a repaired copy");
	expect(exitCode).toBe(2);
	expect(existsSync(repo)).toBe(false);
});

/** A home the rollback check accepts, and a swap that installs at gjc/<pin> and then runs `rollback`. */
function rollbackHome(rollback: string) {
	const s = scratch();
	const status = JSON.stringify({ schemaVersion: 69, forkSchemaVersion: 1006, readiness: { ready: true } });
	file(join(s.home, "bin", "gajaeway"), `#!/bin/sh\ncase "$*" in *status) echo '${status}' ;; esac\n`, 0o755);
	for (const name of ["gajaeway-discord", "gajaeway-admin", "gajaeway-gateway", "gajaeway-gateway.new"])
		file(join(s.home, "bin", name), name, 0o755);
	file(join(s.checkout, SKILL, "doctor-test-home.sh"), "echo 'doctor: ok'\n", 0o755);
	file(
		join(s.checkout, "scripts", "swap.sh"),
		`while (($#)); do [[ $1 == --gjc ]] && stage=$2; shift; done
H='${s.home}' P='${PIN}' B='${s.home}/backups/swap-1'
mkdir -p "$B/gjc"
python3 -c 'import sqlite3,sys; [sqlite3.connect(p).execute("create table t(a)") for p in sys.argv[1:]]' "$H/gateway.db" "$B.db"
link=$(readlink "$H/gjc/current")
[[ ! -e $H/gjc/$P ]] || mv "$H/gjc/$P" "$B/gjc/$P"
cp -a "$stage" "$H/gjc/$P"
ln -sfn "$P" "$H/gjc/current"
printf '%s\\n' 'rolling back reason=health-failed' restore_ok 'restore_post_check schema=69 fork=1006' "gjc prefix $P replaced" >"$B/swap.log"
${rollback}
echo "RESULT ROLLED_BACK backup=$B.db"
exit 1
`,
	);
	return s;
}
const ROLLBACK = `mv "$H/gjc/$P" "$B/gjc/failed-$P-1"
[[ ! -e $B/gjc/$P ]] || mv "$B/gjc/$P" "$H/gjc/$P"
ln -sfn "$link" "$H/gjc/current"`;

for (const bare of ["absent", "stale", "current"]) {
	test(`the rollback check stages the active folder, with gjc/<pin> ${bare}`, () => {
		const s = rollbackHome(ROLLBACK);
		const active = bare === "current" ? PIN : `${PIN}+0a0b0c0d`;
		s.prefix(join(s.gjc, active));
		if (bare === "stale") s.prefix(join(s.gjc, PIN), false);
		s.current(active);
		const { exitCode, text } = s.run("swap-rollback-check.sh");
		expect(text).not.toContain("FAIL");
		expect(exitCode).toBe(0);
		const parked = join(s.home, "backups/swap-1/gjc", `failed-${PIN}-1`);
		expect(readFileSync(join(parked, ".lane-switch-patch.sha256"), "utf8")).not.toBe("stale");
		expect(existsSync(join(s.gjc, PIN))).toBe(bare !== "absent");
	});
}

for (const [wrong, bare, rollback] of [
	["leaves a new gjc/<pin> behind", false, `${ROLLBACK}\ncp -a "$B/gjc/failed-$P-1" "$H/gjc/$P"`],
	["loses the old gjc/<pin>", true, `${ROLLBACK}\nrm -r "$H/gjc/$P"`],
	["changes the active folder", true, `${ROLLBACK}\necho x >"$H/gjc/$link/added"`],
] as const) {
	test(`the rollback check fails a swap that ${wrong}`, () => {
		const s = rollbackHome(rollback);
		s.prefix(join(s.gjc, `${PIN}+1`));
		if (bare) s.prefix(join(s.gjc, PIN), false);
		s.current(`${PIN}+1`);
		const { exitCode, text } = s.run("swap-rollback-check.sh");
		expect(text).toMatch(/FAIL gjc prefix .* changed across rollback/);
		expect(exitCode).toBe(1);
	});
}

test("run-drive saves a drive's output and exit code once per name, without the caller's gateway environment", () => {
	const s = scratch();
	// Runs the unit's command in place, with only the environment the wrapper passes on.
	file(
		join(s.root, "fakes", "systemd-run"),
		`#!/bin/bash
vars=(GJC_FROM_MANAGER=leak)
while [[ $1 == --* ]]; do [[ $1 == --setenv=* ]] && vars+=("\${1#--setenv=}"); shift; done
exec env -i "\${vars[@]}" "$@"
`,
		0o755,
	);
	const script = 'echo "arg=$1"; echo err >&2; env | grep -c "^GJC_"; exit 7';
	const drive = [s.root, "drive", "bash", "-c", script, "_", "a  $HOME"];
	expect(s.run("run-drive.sh", drive).exitCode).toBe(0);
	const saved = () => ["drive.log", "drive.log.exit"].map((name) => readFileSync(join(s.root, name), "utf8"));
	expect(saved()).toEqual(["arg=a  $HOME\nerr\n0\n", "7\n"]);
	expect(s.run("run-drive.sh", [s.root, "drive", "true"]).exitCode).toBe(2);
	expect(saved()).toEqual(["arg=a  $HOME\nerr\n0\n", "7\n"]);
	// A drive that is still running has a log and no exit code. Its name is taken too.
	file(join(s.root, "running.log"), "partial\n");
	expect(s.run("run-drive.sh", [s.root, "running", "true"]).exitCode).toBe(2);
	expect(readFileSync(join(s.root, "running.log"), "utf8")).toBe("partial\n");
});

test("run-drive leaves the name free when systemd does not start the drive", () => {
	const s = scratch();
	file(join(s.root, "fakes", "systemd-run"), "#!/bin/sh\nexit 1\n", 0o755);
	expect(s.run("run-drive.sh", [s.root, "drive", "true"]).exitCode).toBe(1);
	expect(existsSync(join(s.root, "drive.log"))).toBe(false);
});

test("the doctor fails until the live await tests have passed on this gjc version, patch set and test file", () => {
	const s = scratch();
	const liveTest = join(s.checkout, "packages/gateway/test/work-lane-await-live.e2e.test.ts");
	file(liveTest, "one");
	s.prefix(join(s.gjc, PIN));
	s.current(PIN);
	const verdict = () => s.run("doctor-test-home.sh").text.match(/^(PASS|FAIL) await-hold/m)?.[1];
	expect(verdict()).toBe("FAIL");
	const named = Bun.spawnSync(
		[
			"bash",
			"-c",
			'source "$1" "" >/dev/null && vfm_await_hold_record "$2" "$3"',
			"_",
			join(s.checkout, SKILL, "test-home-guard.sh"),
			join(s.gjc, PIN),
			s.checkout,
		],
		{ env: { PATH: `${join(s.root, "fakes")}:/usr/bin:/bin`, HOME: s.root } },
	);
	file(named.stdout.toString().trim(), "2026-12-29T00:00:00Z\n");
	expect(verdict()).toBe("PASS");
	file(liveTest, "two");
	expect(verdict()).toBe("FAIL");
	file(liveTest, "one");
	file(join(s.gjc, PIN, ".lane-switch-patch.sha256"), "another patch set");
	expect(verdict()).toBe("FAIL");
});
