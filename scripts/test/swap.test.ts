import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";
import {
	chmodSync,
	existsSync,
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	readlinkSync,
	rmSync,
	statSync,
	symlinkSync,
	utimesSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const SWAP = join(import.meta.dir, "..", "swap.sh");
const PATCH_DIR = join(import.meta.dir, "..", "..", "packages", "cli", "src", "patches", "gajae-code");

/** The receipt the CLI writes for the pinned patches and policy module. */
function laneSwitchReceipt(version = "0.24.1"): string {
	return createHash("sha256")
		.update(readFileSync(join(PATCH_DIR, `${version}-lane-switch.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, `${version}-no-soul.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, `${version}-maintenance-scope.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, `${version}-oauth-tool-admission.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, `${version}-await-hold.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, `${version}-switched-turn-error.patch`)))
		.update("\0")
		.update(readFileSync(join(PATCH_DIR, "gajaeway-lane.ts")))
		.digest("hex");
}

function deadPid(): number {
	return Bun.spawnSync(["/bin/true"]).pid;
}

/**
 * A fake `systemctl` that tracks unit state; a sticky marker keeps units active,
 * and `SYSTEMCTL_HOOK` runs before the call `SYSTEMCTL_HOOK_AT` ("stop <unit>").
 */
function fakeSystemctl(dir: string): void {
	const path = join(dir, "systemctl");
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
state=$FAKE_UNIT_STATE
[[ \${1:-} == --user ]] && shift
if [[ -n "\${SYSTEMCTL_HOOK:-}" && "$*" == "$SYSTEMCTL_HOOK_AT" ]]; then eval "$SYSTEMCTL_HOOK"; fi
cmd=$1; shift
case $cmd in
  is-enabled) exit 0 ;;
  show) printf '%s\n' "\${FAKE_MAIN_PID:-0}" ;;
  is-active)
    [ -n "\${FAKE_STICKY:-}" ] && [ -e "$FAKE_STICKY" ] && { echo active; exit 0; }
    unit=$1; grep -qx "$unit active" "$state" && echo active || echo inactive ;;
  stop) for u in "$@"; do sed -i "/^$u /d" "$state"; done ;;
  start) for u in "$@"; do sed -i "/^$u /d" "$state"; echo "$u active" >>"$state"; done ;;
  *) echo "fake systemctl: unknown $cmd" >&2; exit 1 ;;
esac
`,
	);
	chmodSync(path, 0o755);
}

/**
 * A fake CLI: `work jobs`, `ops backup`, `status`. Readiness is baked into the
 * script so the installed copy carries its own answer, every call records the
 * home and socket it saw, and `BACKUP_HOOK` runs during `ops backup`.
 */
function fakeCli(path: string, ready: string, jobs: string): void {
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
here=$(dirname "$0")
printf '%s|%s\\n' "\${GAJAEWAY_HOME:-}" "\${GAJAEWAY_SOCKET:-}" >>"$here/.envs"
case $1 in
  work)
    offset=0
    while [ $# -gt 0 ]; do [ "$1" = --offset ] && { offset=$2; }; shift; done
    [ "$offset" = 0 ] && cat "$here/.jobs" || true
    ;;
  ops)
    [[ $2 == backup ]] || exit 1
    printf 'backup-db\\n' >"$3"
    eval "\${BACKUP_HOOK:-}"
    ;;
  status)
    [ -n "\${FAKE_STICKY:-}" ] && touch "$FAKE_STICKY" 2>/dev/null
    printf '{"readiness":{"ready":${ready}},"schemaVersion":54,"forkSchemaVersion":1006,"clients":[]}\\n'
    ;;
  *) exit 1 ;;
esac
`,
	);
	chmodSync(path, 0o755);
	writeFileSync(join(path, "..", ".jobs"), jobs);
}

/**
 * A fake `mv`: fails for `FAIL_MV_SOURCE` and for the install onto
 * `FAIL_INSTALL_DEST`, runs the `MV_HOOK` snippet before the
 * move of `MV_HOOK_SOURCE` (a pattern), and can make the moved-file manifest unwritable
 * before a chosen move so the append after it fails.
 */
function fakeMv(dir: string): void {
	const path = join(dir, "mv");
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
if [[ -n "\${MV_HOOK:-}" && "\${1:-}" == $MV_HOOK_SOURCE ]]; then eval "$MV_HOOK"; fi
if [[ -n "\${FAIL_MV_SOURCE:-}" && "\${1:-}" == "$FAIL_MV_SOURCE" ]]; then
  echo "injected mv failure" >&2
  exit 1
fi
if [[ -n "\${FAIL_INSTALL_DEST:-}" && "$*" == *"/.swap-staging-"*" $FAIL_INSTALL_DEST" ]]; then
  echo "injected install failure" >&2
  exit 1
fi
if [[ -n "\${BREAK_APPEND_SOURCE:-}" && "\${1:-}" == "$BREAK_APPEND_SOURCE" ]]; then
  for f in "$SWAP_STATE"/backups/swap-*/moved.txt; do [ -e "$f" ] && chmod 000 "$f"; done
fi
exec /bin/mv "$@"
`,
	);
	chmodSync(path, 0o755);
}

/**
 * A fake gateway: `restore <backup>` records the call and installs the backup;
 * `broker-agent provision` records its args, refuses while any broker unit is
 * active, then writes a v3 manifest and rewrites the broker agent entries the
 * way provisionBrokerAgent does.
 */
function fakeGateway(path: string): void {
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
here=$(dirname "$0")
if [[ $1 == restore ]]; then
  echo "$2" >"$here/.restored"
  cp "$2" "$GAJAEWAY_HOME/gateway.db" || exit 1
  exit 0
fi
if [[ $1 == broker-agent && $2 == provision ]]; then
  printf '%s\n' "$*" >>"$here/.provision"
  if grep -qsE 'broker active$' "$FAKE_UNIT_STATE"; then
    echo "broker unit still active" >&2
    exit 1
  fi
  [[ -z "\${FAKE_PROVISION_FAIL:-}" ]] || exit 3
  agent="$GAJAEWAY_HOME/broker/agent"
  mkdir -p "$agent/model-presets"
  printf 'v3-db\n' >"$agent/agent.db"
  printf 'v3-models\n' >"$agent/models.yml"
  printf '{"v":3}\n' >"$agent/model-presets/state.json"
  if [[ -n "\${FAKE_PROVISION_FILTERED:-}" ]]; then
    jq --arg p "$FAKE_PROVISION_FILTERED" '.version = 3 | .filteredProviders = ($p | split(","))' "$GAJAEWAY_HOME/broker/provision/manifest.json" >"$agent/.manifest.tmp"
  else
    jq '.version = 3' "$GAJAEWAY_HOME/broker/provision/manifest.json" >"$agent/.manifest.tmp"
  fi
  mv "$agent/.manifest.tmp" "$GAJAEWAY_HOME/broker/provision/manifest.json"
  printf 'v3-journal\n' >"$GAJAEWAY_HOME/broker/provision/journal.json"
  exit 0
fi
exit 1
`,
	);
	chmodSync(path, 0o755);
}

interface Home {
	root: string;
	bin: string;
	state: string;
	release: string;
	stage: string;
	units: string;
	env: Record<string, string>;
}

function makeHome(
	options: {
		releaseReady?: string;
		jobs?: string;
		coLocated?: boolean;
		prefix?: boolean;
		sticky?: boolean;
		current?: string;
		binReady?: string;
		brokerVersion?: 2 | 3;
	} = {},
): Home {
	const root = mkdtempSync(join(tmpdir(), "swap-test-"));
	const state = options.coLocated ? join(root, "home") : join(root, "state");
	const bin = options.coLocated ? join(state, "bin") : join(root, "bin");
	const release = join(root, "release");
	const stage = join(root, "stage");
	const dirs = [bin, release, stage, join(state, "backups"), join(root, "fakes")];
	if (options.prefix !== false) dirs.push(join(state, "gjc", "0.24.1"));
	for (const dir of dirs) mkdirSync(dir, { recursive: true });
	const jobs = options.jobs ?? "";
	fakeCli(join(bin, "gajaeway"), options.binReady ?? "true", jobs);
	fakeGateway(join(bin, "gajaeway-gateway"));
	writeFileSync(join(bin, "gajaeway-admin"), "old-admin\n");
	writeFileSync(join(bin, "gajaeway-discord"), "old-discord\n");
	writeFileSync(join(bin, "gajaeway-slack"), "old-slack\n");
	writeFileSync(join(bin, "package.json"), '{"name":"old"}\n');
	writeFileSync(join(state, "gateway.db"), "live-db-after-swap\n");
	if (options.brokerVersion !== undefined) {
		const agent = join(state, "broker", "agent");
		const provision = join(state, "broker", "provision");
		const source = join(root, "operator", "agent");
		const dataSource = join(root, "operator", "data");
		for (const dir of [agent, provision, source, dataSource]) mkdirSync(dir, { recursive: true });
		writeFileSync(join(agent, "agent.db"), "v2-db\n");
		writeFileSync(join(agent, "models.yml"), "v2-models\n");
		writeFileSync(join(agent, "config.yml"), "v2-config\n");
		writeFileSync(join(provision, "stale.txt"), "pre-swap\n");
		writeFileSync(
			join(provision, "manifest.json"),
			`${JSON.stringify(
				{ version: options.brokerVersion, genId: "gen0", source, dataSource, agentDir: agent, entries: {} },
				null,
				2,
			)}\n`,
		);
	}
	if (options.prefix !== false) {
		writeFileSync(join(state, "gjc", "0.24.1", "marker"), "old-gjc\n");
		symlinkSync(options.current ?? "0.21.1", join(state, "gjc", "current"));
	}
	writeFileSync(join(stage, "marker"), "new-gjc\n");
	mkdirSync(join(stage, "bin"), { recursive: true });
	writeFileSync(join(stage, "bin", "gjc"), "#!/usr/bin/env bash\nprintf 'gjc/0.24.1\\n'\n");
	chmodSync(join(stage, "bin", "gjc"), 0o755);
	writeFileSync(join(stage, ".lane-switch-patch.sha256"), laneSwitchReceipt());

	fakeCli(join(release, "gajaeway"), options.releaseReady ?? "true", jobs);
	fakeGateway(join(release, "gajaeway-gateway"));
	writeFileSync(join(release, "gajaeway-admin"), "new-admin\n");
	writeFileSync(join(release, "gajaeway-discord"), "new-discord\n");
	writeFileSync(join(release, "gajaeway-slack"), "new-slack\n");
	writeFileSync(join(release, "package.json"), '{"gjc":{"version":"0.24.1"}}\n');

	// The untested-build gate: Promy runs this release's CLI and gateway, which
	// the tests point at directly instead of a live Promy process.
	const promy = join(root, "promy");
	mkdirSync(join(promy, "bin"), { recursive: true });
	writeFileSync(join(promy, "bin", "gajaeway"), readFileSync(join(release, "gajaeway")));
	writeFileSync(join(promy, "gajaeway-gateway"), readFileSync(join(release, "gajaeway-gateway")));

	fakeSystemctl(join(root, "fakes"));
	fakeMv(join(root, "fakes"));
	const unitState = join(root, "units");
	writeFileSync(
		unitState,
		"gajaeway-broker active\ngajaeway-gateway active\ngajaeway-adapter-discord active\ngajaeway-admin active\n",
	);
	return {
		root,
		bin,
		state,
		release,
		stage,
		units: unitState,
		env: {
			FAKE_UNIT_STATE: unitState,
			SWAP_STATE: state,
			PROMY_STATE: promy,
			PROMY_GATEWAY_EXE: join(promy, "gajaeway-gateway"),
			FAKE_STICKY: options.sticky ? join(root, "sticky") : "",
			PATH: `${join(root, "fakes")}:${process.env.PATH ?? ""}`,
			// An inherited socket would redirect every CLI call unless the script wins.
			GAJAEWAY_SOCKET_PATH: "/bogus/gateway.sock",
		},
	};
}

function swap(h: Home, args: string[]) {
	return Bun.spawnSync(
		["bash", SWAP, "--bin", h.bin, "--state", h.state, "--release", h.release, "--wait", "0", ...args],
		{ env: { ...process.env, ...h.env }, stdout: "pipe", stderr: "pipe" },
	);
}

/** Points gjc/current at a folder `name` that holds this release's patched copy. */
function installPatchedCurrent(h: Home, name = "0.24.1+0a0b0c0d"): void {
	Bun.spawnSync(["cp", "-a", h.stage, join(h.state, "gjc", name)]);
	rmSync(join(h.state, "gjc", "current"));
	symlinkSync(name, join(h.state, "gjc", "current"));
}

function output(result: ReturnType<typeof swap>): string {
	return `${result.stdout.toString()}${result.stderr.toString()}`;
}

function backupDir(h: Home): string {
	const dirs = readdirSync(join(h.state, "backups")).filter(
		(name) => name.startsWith("swap-") && !name.endsWith(".db"),
	);
	expect(dirs.length).toBe(1);
	return join(h.state, "backups", dirs[0]);
}

function provisionCalls(h: Home): string[] {
	const file = join(h.bin, ".provision");
	return existsSync(file) ? readFileSync(file, "utf8").trim().split("\n") : [];
}

function seenEnvs(h: Home): string[] {
	const file = join(h.bin, ".envs");
	return existsSync(file) ? readFileSync(file, "utf8").trim().split("\n") : [];
}

describe("swap.sh", () => {
	test("clean swap with separate bin and state dirs installs the release and keeps the old files", () => {
		const h = makeHome();
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		const text = output(result);
		expect(text).toContain("RESULT OK");
		expect(text).toContain('"forkSchemaVersion":1006');
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("new-admin\n");
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("new-gjc\n");
		expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.24.1");
		expect(existsSync(join(backupDir(h), "bin", "gajaeway-admin"))).toBe(true);
		expect(readFileSync(join(backupDir(h), "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
		// Every CLI call used the target state's socket, not the inherited one.
		const seen = seenEnvs(h);
		expect(seen.length).toBeGreaterThan(0);
		for (const line of seen) expect(line).toBe(`${h.state}|${h.state}/gateway.sock`);
	});

	test("a co-located bin and state home swaps too", () => {
		const h = makeHome({ coLocated: true });
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("new-admin\n");
		expect(readFileSync(join(backupDir(h), "bin", "gajaeway-discord"), "utf8")).toBe("old-discord\n");
	});

	test("failed health restores the old binaries, database, prefix and current link", () => {
		// The link already names the pin, so the swap must restore it rather than remove it.
		const h = makeHome({ releaseReady: "false", current: "0.24.1" });
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		const text = output(result);
		expect(text).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(join(h.bin, "gajaeway-discord"), "utf8")).toBe("old-discord\n");
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
		expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.24.1");
		expect(readdirSync(join(backupDir(h), "gjc")).some((name) => name.startsWith("failed-0.24.1-"))).toBe(true);
		const restoredFrom = readFileSync(join(h.bin, ".restored"), "utf8").trim();
		expect(restoredFrom).toBe(join(h.state, "backups", restoredFrom.split("/").pop() ?? ""));
		expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("backup-db\n");
	});

	test("a binary-only failed health check rolls back and exits 1", () => {
		const h = makeHome({ releaseReady: "false" });
		installPatchedCurrent(h);
		const result = swap(h, []);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("backup-db\n");
	});

	test("a failed health check after rollback reports ROLLBACK_FAILED with manual steps", () => {
		const h = makeHome({ releaseReady: "false", binReady: "false" });
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED stage=health-after-rollback");
		expect(text).toContain("manual: start");
	});

	test("a gjc prefix built for another pin is refused before any stop", () => {
		const h = makeHome();
		writeFileSync(join(h.stage, "bin", "gjc"), "#!/usr/bin/env bash\nprintf 'gjc/0.21.1\\n'\n");
		chmodSync(join(h.stage, "bin", "gjc"), 0o755);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		const text = output(result);
		expect(text).toContain("RESULT REFUSED reason=gjc-version-mismatch expect=0.24.1 got=0.21.1");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
	});

	test("a gjc prefix without the matching patch receipt is refused before any stop", () => {
		const h = makeHome();
		writeFileSync(join(h.stage, ".lane-switch-patch.sha256"), "stale-receipt\n");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		const text = output(result);
		expect(text).toContain("RESULT REFUSED reason=gjc-receipt-mismatch 0.24.1");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
	});

	test("without --gjc an installed gjc copy that this release did not patch is refused before any stop", () => {
		for (const [reason, spoil] of [
			["gjc-receipt-mismatch 0.24.1", (dir: string) => rmSync(join(dir, ".lane-switch-patch.sha256"))],
			[
				"gjc-receipt-mismatch 0.24.1",
				(dir: string) => writeFileSync(join(dir, ".lane-switch-patch.sha256"), "stale-receipt\n"),
			],
			[
				"gjc-version-mismatch expect=0.24.1 got=0.21.1",
				(dir: string) => writeFileSync(join(dir, "bin", "gjc"), "#!/usr/bin/env bash\nprintf 'gjc/0.21.1\\n'\n"),
			],
		] as const) {
			const h = makeHome();
			installPatchedCurrent(h);
			spoil(join(h.state, "gjc", "current"));
			const result = swap(h, []);
			expect(result.exitCode).toBe(2);
			expect(output(result)).toContain(`RESULT REFUSED reason=${reason}`);
			expect(output(result)).toContain("pass --gjc");
			expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
			expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
			expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		}
	});

	test("without --gjc a copy that this release patched stays, and the binaries are swapped", () => {
		const h = makeHome();
		installPatchedCurrent(h);
		const result = swap(h, []);
		expect(output(result)).toContain("RESULT OK");
		expect(result.exitCode).toBe(0);
		expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.24.1+0a0b0c0d");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("new-admin\n");
	});

	test("stale staging leftovers from an interrupted swap are reclaimed and a success leaves none", () => {
		const h = makeHome();
		const stale = join(h.bin, ".swap-staging-leftover");
		mkdirSync(stale);
		writeFileSync(join(stale, ".owner"), `${deadPid()}\n`);
		writeFileSync(join(stale, "gajaeway"), "partial");
		writeFileSync(join(h.bin, ".gajaeway-admin.swap"), "partial");
		const live = join(h.bin, ".swap-staging-live");
		mkdirSync(live);
		writeFileSync(join(live, ".owner"), `${process.pid}\n`);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(existsSync(stale)).toBe(false);
		expect(existsSync(join(h.bin, ".gajaeway-admin.swap"))).toBe(false);
		// A staging dir whose owner is still alive is preserved.
		expect(existsSync(live)).toBe(true);
		const staging = readdirSync(h.bin).filter(
			(name) => name.startsWith(".swap-staging-") && name !== ".swap-staging-live",
		);
		expect(staging).toEqual([]);
	});

	test("an ownerless fresh staging dir is preserved and an old ownerless one is reclaimed", () => {
		const h = makeHome();
		const fresh = join(h.bin, ".swap-staging-fresh");
		const old = join(h.bin, ".swap-staging-old");
		mkdirSync(fresh);
		mkdirSync(old);
		const future = new Date(Date.now() + 60_000);
		const past = new Date(Date.now() - 60_000);
		utimesSync(fresh, future, future);
		utimesSync(old, past, past);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(existsSync(fresh)).toBe(true);
		expect(existsSync(old)).toBe(false);
	});

	test("a concurrent swap holding the lock is refused before any change", async () => {
		const h = makeHome();
		const lock = join(h.bin, ".swap.lock");
		const holder = Bun.spawn(["flock", lock, "sleep", "5"], { stdout: "ignore", stderr: "ignore" });
		try {
			for (let attempt = 0; attempt < 100; attempt++) {
				const probe = Bun.spawnSync(["flock", "-n", lock, "/bin/true"]);
				if (probe.exitCode !== 0) break;
				await Bun.sleep(20);
			}
			const before = readFileSync(join(h.bin, "gajaeway-admin"), "utf8");
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(2);
			expect(output(result)).toContain("RESULT REFUSED reason=swap-locked");
			expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe(before);
			expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
		} finally {
			holder.kill();
			await holder.exited;
		}
	});

	test("a failed binary move before any gjc work leaves the prefix and link alone", () => {
		const h = makeHome();
		h.env.FAIL_MV_SOURCE = join(h.bin, "gajaeway");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
		expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.21.1");
		expect(readFileSync(join(h.bin, "gajaeway"), "utf8")).toContain("status");
	});

	test("moved binaries come back from the backup dir after a later move fails", () => {
		const h = makeHome();
		// The old manifest append breaks, then a later move fails: no append log survives
		// to tell the rollback what moved, so it must read the backup directory.
		h.env.BREAK_APPEND_SOURCE = join(h.bin, "gajaeway-discord");
		h.env.FAIL_MV_SOURCE = join(h.bin, "gajaeway-admin");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.bin, "gajaeway"), "utf8")).toContain("status");
		expect(readFileSync(join(h.bin, "gajaeway-discord"), "utf8")).toBe("old-discord\n");
		expect(readdirSync(join(backupDir(h), "bin"))).toHaveLength(0);
	});

	test("a binary-only rollback failure never tells the operator to remove the gjc pin", () => {
		const h = makeHome({ releaseReady: "false", sticky: true });
		installPatchedCurrent(h);
		const result = swap(h, []);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED");
		expect(text).toContain("manual: stop");
		expect(text).not.toContain("gjc");
	}, 30_000);

	test("a symlinked bin entry is refused before any stop", () => {
		const h = makeHome();
		rmSync(join(h.bin, "gajaeway-admin"));
		symlinkSync("/bin/true", join(h.bin, "gajaeway-admin"));
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("bin-not-regular");
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
	});

	test("a non-directory at the pin is refused before any stop", () => {
		const h = makeHome();
		rmSync(join(h.state, "gjc", "0.24.1"), { recursive: true });
		writeFileSync(join(h.state, "gjc", "0.24.1"), "not a directory\n");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("gjc-not-directory");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
	});

	test("a current link that cannot be recorded is refused", () => {
		for (const target of ["-", "a\nb", "\n", " -", "0.24.1\n"]) {
			const h = makeHome();
			rmSync(join(h.state, "gjc", "current"));
			symlinkSync(target, join(h.state, "gjc", "current"));
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(2);
			expect(output(result)).toContain("current-bad-target");
			expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		}
	});

	for (const [damage, command] of [
		["truncated", ': >"$f"'],
		["unreadable", 'chmod 000 "$f"'],
	] as const) {
		test(`a ${damage} on-disk prior record cannot steer the rollback`, () => {
			const h = makeHome();
			h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway-admin");
			h.env.MV_HOOK = `for f in "$SWAP_STATE"/backups/swap-*/prior; do [ -e "$f" ] && ${command}; done`;
			h.env.FAIL_MV_SOURCE = join(h.bin, "gajaeway-admin");
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(1);
			expect(output(result)).toContain("RESULT ROLLED_BACK");
			expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
			expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.21.1");
			expect(readFileSync(join(h.bin, "gajaeway-discord"), "utf8")).toBe("old-discord\n");
			expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
			expect(readFileSync(h.units, "utf8")).toContain("gajaeway-gateway active");
		});
	}

	test("a truncated broker entry list cannot steer the rollback", () => {
		const h = makeHome({ brokerVersion: 2, releaseReady: "false" });
		h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway");
		h.env.MV_HOOK = 'for f in "$SWAP_STATE"/backups/swap-*/broker/entries; do [ -e "$f" ] && : >"$f"; done';
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		const agent = join(h.state, "broker", "agent");
		expect(readFileSync(join(agent, "agent.db"), "utf8")).toBe("v2-db\n");
		expect(readFileSync(join(agent, "models.yml"), "utf8")).toBe("v2-models\n");
		expect(existsSync(join(agent, "model-presets"))).toBe(false);
	});

	test("a missing broker copy stops the rollback before it deletes a live entry", () => {
		const h = makeHome({ brokerVersion: 2, releaseReady: "false" });
		h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway");
		h.env.MV_HOOK = 'rm "$SWAP_STATE"/backups/swap-*/broker/agent/models.yml';
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED stage=restore-broker");
		expect(text).toContain("manual: replace");
		const agent = join(h.state, "broker", "agent");
		expect(readFileSync(join(agent, "agent.db"), "utf8")).toBe("v3-db\n");
		expect(readFileSync(join(agent, "models.yml"), "utf8")).toBe("v3-models\n");
		expect(readFileSync(join(backupDir(h), "broker", "agent", "agent.db"), "utf8")).toBe("v2-db\n");
	});

	/** A signal to swap.sh alone, or to it and its running child as Ctrl-C sends. */
	const signals = {
		TERM: 'kill -TERM "$PPID"',
		INT: 'kill -INT "$PPID"; kill -INT "$$"',
		HUP: 'kill -HUP "$PPID"',
	} as const;
	function expectOldStack(h: Home, result: ReturnType<typeof swap>): void {
		const text = output(result);
		expect(result.exitCode).toBe(1);
		expect(text).toContain("RESULT ROLLED_BACK");
		expect(text.match(/rolling back/g)).toHaveLength(1);
		expect(text).not.toContain("RESULT OK");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(join(h.bin, "gajaeway-discord"), "utf8")).toBe("old-discord\n");
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("old-gjc\n");
		expect(readlinkSync(join(h.state, "gjc", "current"))).toBe("0.21.1");
		for (const unit of ["gajaeway-broker", "gajaeway-gateway", "gajaeway-adapter-discord", "gajaeway-admin"])
			expect(readFileSync(h.units, "utf8")).toContain(`${unit} active`);
	}
	for (const [signal, send] of Object.entries(signals)) {
		// The stop and start hooks fire again inside the rollback, which must ignore them.
		for (const at of ["stop gajaeway-gateway", "start gajaeway-gateway"]) {
			test(`${signal} at "${at}" rolls back once`, () => {
				const h = makeHome();
				h.env.SYSTEMCTL_HOOK_AT = at;
				h.env.SYSTEMCTL_HOOK = send;
				expectOldStack(h, swap(h, ["--gjc", h.stage]));
			}, 30_000);
		}
		for (const file of ["bin/gajaeway-admin", "state/gjc/0.24.1", "bin/.swap-staging-*/gjc"]) {
			test(`${signal} at the move of ${file} rolls back once`, () => {
				const h = makeHome();
				h.env.MV_HOOK_SOURCE = join(h.root, file);
				h.env.MV_HOOK = send;
				expectOldStack(h, swap(h, ["--gjc", h.stage]));
			}, 30_000);
		}
	}

	test("a half-written backup copy never replaces the binary it was copied from", () => {
		const h = makeHome();
		h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway-admin");
		// A move across filesystems killed mid-copy leaves both the source and a partial copy.
		h.env.MV_HOOK = 'printf partial >"$2"; kill -TERM "$PPID"; exit 1';
		expectOldStack(h, swap(h, ["--gjc", h.stage]));
	});

	test("a half-written backup copy never replaces the prefix it was copied from", () => {
		const h = makeHome();
		h.env.MV_HOOK_SOURCE = join(h.state, "gjc", "0.24.1");
		h.env.MV_HOOK = 'mkdir "$2"; printf partial >"$2/marker"; kill -TERM "$PPID"; exit 1';
		expectOldStack(h, swap(h, ["--gjc", h.stage]));
	});

	test("an old prefix on another filesystem than the backups is refused before any stop", () => {
		const h = makeHome();
		const far = mkdtempSync("/dev/shm/swap-test-");
		try {
			expect(statSync(far).dev).not.toBe(statSync(h.state).dev);
			Bun.spawnSync(["mv", join(h.state, "gjc"), join(far, "gjc")]);
			symlinkSync(join(far, "gjc"), join(h.state, "gjc"));
			const units = readFileSync(h.units, "utf8");
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(2);
			expect(output(result)).toContain(`RESULT REFUSED reason=gjc-other-filesystem ${h.state}/gjc/0.24.1`);
			expect(readFileSync(h.units, "utf8")).toBe(units);
			expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
		} finally {
			rmSync(far, { recursive: true, force: true });
		}
	});

	for (const missing of ["bin/gajaeway-admin", "gjc/0.24.1"]) {
		test(`a rollback without the old copy of ${missing} moves nothing and names it`, () => {
			const h = makeHome({ releaseReady: "false" });
			h.env.SYSTEMCTL_HOOK_AT = "start gajaeway-gateway";
			h.env.SYSTEMCTL_HOOK = `rm -rf "$SWAP_STATE"/backups/swap-*/${missing}`;
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(3);
			const text = output(result);
			const path = join(backupDir(h), missing);
			expect(text).toContain(`RESULT ROLLBACK_FAILED stage=missing-backup ${path}`);
			expect(text).toContain(`manual: ${path} is missing; find that old copy before the next steps`);
			expect(text).not.toContain("ROLLED_BACK");
			expect(readFileSync(join(h.bin, "gajaeway-discord"), "utf8")).toBe("new-discord\n");
			expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("new-gjc\n");
			expect(readFileSync(h.units, "utf8")).not.toContain("active");
		});
	}

	for (const current of ["0.24.1", "0.21.1"]) {
		test(`the manual steps name every move that a lost copy leaves owed, with current at ${current}`, () => {
			const h = makeHome({ releaseReady: "false", current });
			h.env.SYSTEMCTL_HOOK_AT = "start gajaeway-gateway";
			h.env.SYSTEMCTL_HOOK = 'rm -rf "$SWAP_STATE"/backups/swap-*/{gjc,bin}/*';
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(3);
			const text = output(result);
			const kept = backupDir(h);
			for (const lost of ["gjc/0.24.1", "bin/gajaeway", "bin/package.json"])
				expect(text).toContain(`manual: ${join(kept, lost)} is missing; find that old copy`);
			const pin = join(h.state, "gjc", "0.24.1");
			expect(text).toContain(`manual: move ${pin} aside and move ${join(kept, "gjc", "0.24.1")} back`);
			expect(text).toContain(`manual: move each file in ${join(kept, "bin")} back to ${h.bin}`);
			expect(/manual: point .*current at 0\.21\.1/.test(text)).toBe(current === "0.21.1");
		});
	}

	test("a prefix already put back is not named when a later rollback step fails", () => {
		const h = makeHome({ releaseReady: "false", binReady: "false" });
		const text = output(swap(h, ["--gjc", h.stage]));
		expect(text).toContain("RESULT ROLLBACK_FAILED stage=health-after-rollback");
		expect(text).not.toMatch(/manual: move/);
	});

	test("a lost copy of the broker provision dir is named in the manual steps", () => {
		const h = makeHome({ brokerVersion: 2, releaseReady: "false" });
		h.env.SYSTEMCTL_HOOK_AT = "start gajaeway-gateway";
		h.env.SYSTEMCTL_HOOK = 'rm -rf "$SWAP_STATE"/backups/swap-*/broker/provision';
		const text = output(swap(h, ["--gjc", h.stage]));
		expect(text).toContain("RESULT ROLLBACK_FAILED stage=restore-broker");
		expect(text).toContain(`manual: replace ${h.state}/broker/provision with ${backupDir(h)}/broker/provision`);
	});

	test("an interrupted swap whose rollback fails prints the recovery steps", () => {
		const h = makeHome({ binReady: "false" });
		h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway-admin");
		h.env.MV_HOOK = signals.TERM;
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED stage=health-after-rollback");
		expect(text).toContain("manual: stop");
		expect(text).toContain("manual: start");
	});

	test("an interrupted broker snapshot leaves no credential copy behind", () => {
		const h = makeHome({ brokerVersion: 2 });
		const cp = join(h.root, "fakes", "cp");
		writeFileSync(cp, '#!/usr/bin/env bash\n/bin/cp "$@"; [[ "$*" == *models.yml* ]] && kill -TERM "$PPID"\nexit 0\n');
		chmodSync(cp, 0o755);
		expectOldStack(h, swap(h, ["--gjc", h.stage]));
		expect(existsSync(join(backupDir(h), "broker"))).toBe(false);
		expect(readFileSync(join(h.state, "broker", "agent", "agent.db"), "utf8")).toBe("v2-db\n");
	});

	test("TERM before the stop changes nothing", () => {
		const h = makeHome();
		const flock = join(h.root, "fakes", "flock");
		writeFileSync(flock, '#!/usr/bin/env bash\nkill -TERM "$PPID"\n');
		chmodSync(flock, 0o755);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(143);
		expect(output(result)).not.toContain("rolling back");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-gateway active");
		expect(readdirSync(h.bin).filter((name) => name.startsWith(".swap-staging-"))).toEqual([]);
	});

	test("a new prefix with no predecessor is parked by the rollback, not deleted", () => {
		const h = makeHome({ prefix: false, releaseReady: "false" });
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(existsSync(join(h.state, "gjc", "0.24.1"))).toBe(false);
		expect(existsSync(join(h.state, "gjc", "current"))).toBe(false);
		const parked = readdirSync(join(backupDir(h), "gjc"));
		expect(parked).toHaveLength(1);
		expect(readFileSync(join(backupDir(h), "gjc", parked[0], "marker"), "utf8")).toBe("new-gjc\n");
	});

	test("refuses while a lane is running and touches nothing", () => {
		const h = makeHome({ jobs: "spot run\nalpha running session=abc accepted=x op=- prewalk=on last=- head=- /w\n" });
		const before = readFileSync(join(h.bin, "gajaeway-admin"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("lanes-running alpha");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe(before);
		expect(readdirSync(join(h.state, "backups")).filter((name) => name.endsWith(".db"))).toHaveLength(0);
	});

	test("refuses a lane admitted during the backup and stops nothing", () => {
		const h = makeHome();
		h.env.BACKUP_HOOK = 'echo "beta running session=abc accepted=x op=- prewalk=on last=- head=- /w" >"$here/.jobs"';
		const units = readFileSync(h.units, "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("RESULT REFUSED reason=lanes-running beta");
		expect(readFileSync(h.units, "utf8")).toBe(units);
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("live-db-after-swap\n");
		expect(readdirSync(h.bin).filter((name) => name.startsWith(".swap-staging-"))).toEqual([]);
	});

	for (const [when, env] of [
		["the old binaries move", (h: Home) => ({ FAIL_MV_SOURCE: join(h.bin, "gajaeway") })],
		["the new binaries install", (h: Home) => ({ FAIL_INSTALL_DEST: join(h.bin, "gajaeway-admin") })],
		[
			"the new broker starts",
			() => ({ SYSTEMCTL_HOOK_AT: "start gajaeway-broker", SYSTEMCTL_HOOK: 'kill -TERM "$PPID"' }),
		],
	] as const) {
		test(`a failure while ${when} keeps rows written after the backup`, () => {
			const h = makeHome();
			Object.assign(h.env, env(h));
			h.env.BACKUP_HOOK = 'echo "row after backup" >>"$GAJAEWAY_HOME/gateway.db"';
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(1);
			expect(output(result)).toContain("RESULT ROLLED_BACK");
			expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("live-db-after-swap\nrow after backup\n");
			expect(existsSync(join(h.bin, ".restored"))).toBe(false);
			expect(readFileSync(h.units, "utf8")).toContain("gajaeway-gateway active");
		});
	}

	test("a failure once the new gateway was started restores the backup", () => {
		const h = makeHome();
		h.env.SYSTEMCTL_HOOK_AT = "start gajaeway-gateway";
		h.env.SYSTEMCTL_HOOK = 'kill -TERM "$PPID"';
		expect(swap(h, ["--gjc", h.stage]).exitCode).toBe(1);
		expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("backup-db\n");
	});

	// `owed` is whether the database still has to go back when the rollback stops.
	for (const [when, owed, arrange] of [
		["before the new gateway was started", false, (h: Home) => ({ FAIL_MV_SOURCE: join(h.bin, "gajaeway") })],
		[
			"before the restore",
			true,
			() => ({
				SYSTEMCTL_HOOK_AT: "start gajaeway-gateway",
				SYSTEMCTL_HOOK: 'rm "$SWAP_STATE"/backups/swap-*/bin/gajaeway-admin',
			}),
		],
		[
			"during the restore",
			true,
			() => ({ SYSTEMCTL_HOOK_AT: "start gajaeway-gateway", SYSTEMCTL_HOOK: 'rm "$SWAP_STATE"/backups/swap-*.db' }),
		],
		[
			"after the restore, at a unit start",
			false,
			(h: Home) => ({
				SYSTEMCTL_HOOK_AT: "start gajaeway-broker",
				SYSTEMCTL_HOOK: `[ -e "${h.bin}/.restored" ] && exit 1`,
			}),
		],
		["after the restore, at the health check", false, () => ({})],
	] as const) {
		test(`a rollback that fails ${when} ${owed ? "names" : "does not name"} the database restore`, () => {
			const h = makeHome({ binReady: "false", releaseReady: "false" });
			Object.assign(h.env, arrange(h));
			const result = swap(h, ["--gjc", h.stage]);
			expect(result.exitCode).toBe(3);
			const text = output(result);
			expect(text).toContain("RESULT ROLLBACK_FAILED");
			expect(/manual: env .* restore /.test(text)).toBe(owed);
			expect(/manual: move each file in/.test(text)).toBe(when === "before the restore");
		});
	}

	test("a lane waiting for checks does not block the swap", () => {
		const h = makeHome({ jobs: "checks awaiting_checks session=abc accepted=x op=- prewalk=on last=- head=- /w\n" });
		expect(swap(h, ["--gjc", h.stage]).exitCode).toBe(0);
	});

	test("a release missing a binary a unit runs is refused before any stop", () => {
		const h = makeHome();
		rmSync(join(h.release, "gajaeway-admin"));
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("release-file-missing gajaeway-admin");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
	});

	test("a release file that cannot be read is refused before any stop", () => {
		const h = makeHome({ prefix: false });
		chmodSync(join(h.release, "gajaeway-admin"), 0o000);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		const text = output(result);
		expect(text).toContain("RESULT REFUSED reason=stage-file gajaeway-admin");
		expect(text).not.toContain("rolling back");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-gateway active");
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
		expect(readdirSync(h.bin).filter((name) => name.startsWith(".swap-staging-"))).toEqual([]);
	});

	test("an install failure after the stop rolls back instead of refusing", () => {
		const h = makeHome({ prefix: false });
		h.env.FAIL_INSTALL_DEST = join(h.bin, "gajaeway-admin");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		const text = output(result);
		expect(text).toContain("swap failed stage=install-bin gajaeway-admin");
		expect(text).toContain("RESULT ROLLED_BACK");
		expect(text).not.toContain("REFUSED");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		// No prefix existed before, so the new one is moved out and no link is left.
		expect(existsSync(join(h.state, "gjc", "0.24.1"))).toBe(false);
		expect(existsSync(join(h.state, "gjc", "current"))).toBe(false);
	});

	test("a release rebuilt during the swap does not change what is installed", () => {
		const h = makeHome();
		const files = ["gajaeway", "gajaeway-gateway", "gajaeway-admin", "gajaeway-discord", "package.json"];
		const tested = files.map((file) => readFileSync(join(h.release, file), "utf8"));
		h.env.MV_HOOK_SOURCE = join(h.bin, "gajaeway");
		h.env.MV_HOOK = `for f in ${files.join(" ")}; do echo "# rebuilt" >>"${h.release}/$f"; done`;
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(readFileSync(join(h.release, "gajaeway"), "utf8")).toContain("# rebuilt");
		expect(files.map((file) => readFileSync(join(h.bin, file), "utf8"))).toEqual(tested);
	});

	/**
	 * Promy's home as the target, with `other` standing in for production. The
	 * script copy has every built-in /home path redirected into the fixture.
	 */
	function testModeHome() {
		const h = makeHome({ coLocated: true });
		const other = makeHome({ coLocated: true });
		writeFileSync(join(h.bin, "gajaeway-gateway.new"), readFileSync(join(h.bin, "gajaeway-gateway")));
		chmodSync(join(h.bin, "gajaeway-gateway.new"), 0o755);
		writeFileSync(
			h.units,
			"gajaeway-test-broker active\ngajaeway-test-gateway active\ngajaeway-test-adapter-discord active\ngajaeway-gateway active\n",
		);
		const script = join(h.root, "scripts", "swap.sh");
		mkdirSync(join(h.root, "scripts"));
		symlinkSync(join(import.meta.dir, "..", "..", "packages"), join(h.root, "packages"));
		const text = readFileSync(SWAP, "utf8")
			.replaceAll("/home/cheongnet/gajaeway/test-state-firstmate-20261015", h.state)
			.replaceAll("/home/cheongnet/gajaeway", join(h.root, "no-production"));
		expect(text).not.toContain("/home/cheongnet");
		writeFileSync(script, text);
		const run = (args: string[]) =>
			Bun.spawnSync(["bash", script, "--release", h.release, "--wait", "0", ...args], {
				env: { ...process.env, ...h.env },
				stdout: "pipe",
				stderr: "pipe",
			});
		return { h, other, run };
	}

	test("--test swaps Promy's home, also when --state and --bin name that same home", () => {
		for (const order of ["alone", "before", "after"]) {
			const { h, run } = testModeHome();
			installPatchedCurrent(h);
			const same = ["--state", h.state, "--bin", h.bin];
			const result = run(
				order === "alone" ? ["--test"] : order === "before" ? [...same, "--test"] : ["--test", ...same],
			);
			expect(result.exitCode).toBe(0);
			expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("new-admin\n");
			expect(existsSync(join(backupDir(h), "bin", "gajaeway-gateway.new"))).toBe(true);
			expect(existsSync(join(backupDir(h), "bin", "gajaeway-gateway"))).toBe(false);
		}
	});

	for (const flag of ["--state", "--bin"] as const) {
		for (const order of ["before", "after"]) {
			for (const kind of ["another home", "an empty value"]) {
				test(`--test with ${flag} naming ${kind}, given ${order} it, is refused before anything runs`, () => {
					const { h, other, run } = testModeHome();
					const conflict = [flag, kind === "an empty value" ? "" : flag === "--state" ? other.state : other.bin];
					const units = readFileSync(h.units, "utf8");
					const result = run(order === "before" ? [...conflict, "--test"] : ["--test", ...conflict]);
					expect(result.exitCode).toBe(2);
					expect(output(result)).toContain("RESULT REFUSED reason=test-home-conflict");
					expect(readFileSync(h.units, "utf8")).toBe(units);
					for (const home of [h, other]) {
						expect(readFileSync(join(home.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
						expect(readdirSync(join(home.state, "backups"))).toHaveLength(0);
						expect(existsSync(join(home.bin, ".envs"))).toBe(false);
						expect(existsSync(join(home.bin, ".swap.lock"))).toBe(false);
					}
				});
			}
		}
	}

	/** Refused with exit 2 before any CLI call, lock, backup or unit change in `homes`. */
	function expectUntouched(result: ReturnType<typeof swap>, reason: string, homes: Home[], units: string): void {
		expect(output(result)).toContain(`RESULT REFUSED reason=${reason}`);
		expect(result.exitCode).toBe(2);
		expect(readFileSync(homes[0].units, "utf8")).toBe(units);
		for (const home of homes) {
			expect(readFileSync(join(home.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
			expect(readdirSync(join(home.state, "backups"))).toHaveLength(0);
			expect(existsSync(join(home.bin, ".envs"))).toBe(false);
			expect(existsSync(join(home.bin, ".swap.lock"))).toBe(false);
		}
	}

	for (const part of ["", "bin", "gjc", "backups"]) {
		test(`--test refuses Promy's home when ${part || "the home itself"} is a link to another home`, () => {
			const { h, other, run } = testModeHome();
			const units = readFileSync(h.units, "utf8");
			rmSync(join(h.state, part), { recursive: true });
			symlinkSync(join(other.state, part), join(h.state, part));
			expectUntouched(run(["--test"]), "test-home-linked", [other], readFileSync(other.units, "utf8"));
			expect(readFileSync(h.units, "utf8")).toBe(units);
		});
	}

	for (const [name, args] of [
		["home and bin", (h: Home) => ["--state", h.state, "--bin", h.bin]],
		["home", (h: Home, other: Home) => ["--state", h.state, "--bin", other.bin]],
		["bin", (h: Home, other: Home) => ["--state", other.state, "--bin", h.bin]],
		["home through a link", (h: Home, other: Home) => ["--state", join(other.root, "to-promy"), "--bin", other.bin]],
	] as const) {
		test(`Promy's ${name} without --test is refused before anything runs`, () => {
			const { h, other, run } = testModeHome();
			symlinkSync(h.state, join(other.root, "to-promy"));
			expectUntouched(run([...args(h, other)]), "test-home-without---test", [h, other], readFileSync(h.units, "utf8"));
		});
	}

	for (const how of ["by its path", "by its real path", "through a link"]) {
		test(`a prefix that another home runs, given ${how}, is copied and left as it was`, () => {
			const { h, other, run } = testModeHome();
			// The other home keeps its prefixes in a store outside it.
			const store = join(other.root, "store");
			Bun.spawnSync(["mv", join(other.state, "gjc"), store]);
			symlinkSync(store, join(other.state, "gjc"));
			Bun.spawnSync(["cp", "-a", `${h.stage}/.`, join(store, "0.24.1")]);
			const installed = join(other.state, "gjc", "0.24.1");
			symlinkSync(installed, join(other.root, "linked-stage"));
			const source =
				how === "by its path"
					? installed
					: join(other.root, how === "through a link" ? "linked-stage" : "store/0.24.1");
			const inode = statSync(installed).ino;
			const result = run(["--test", "--gjc", source]);
			expect(output(result)).toContain("RESULT OK");
			expect(result.exitCode).toBe(0);
			expect(statSync(installed).ino).toBe(inode);
			expect(readFileSync(join(installed, "marker"), "utf8")).toBe("new-gjc\n");
			expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("new-gjc\n");
			// Two folders with their own files: a write to one does not reach the other.
			writeFileSync(join(h.state, "gjc", "0.24.1", "marker"), "changed\n");
			expect(readFileSync(join(installed, "marker"), "utf8")).toBe("new-gjc\n");
			expect(readdirSync(h.bin).filter((name) => name.startsWith(".swap-staging-"))).toEqual([]);
		});
	}

	test("the prefix this home runs can be its own source", () => {
		const h = makeHome();
		const pin = join(h.state, "gjc", "0.24.1");
		Bun.spawnSync(["cp", "-a", `${h.stage}/.`, pin]);
		expect(swap(h, ["--gjc", pin]).exitCode).toBe(0);
		expect(readFileSync(join(pin, "marker"), "utf8")).toBe("new-gjc\n");
		expect(existsSync(join(backupDir(h), "gjc", "0.24.1", "marker"))).toBe(true);
	});

	test("a source changed after the copy does not change what is installed", () => {
		const h = makeHome();
		h.env.BACKUP_HOOK = `echo changed >"${h.stage}/marker"`;
		expect(swap(h, ["--gjc", h.stage]).exitCode).toBe(0);
		expect(readFileSync(join(h.state, "gjc", "0.24.1", "marker"), "utf8")).toBe("new-gjc\n");
	});

	for (const [problem, reason, arrange] of [
		[
			"would run files outside itself",
			"gjc-absolute-link",
			(h: Home) => {
				Bun.spawnSync(["mv", join(h.stage, "bin", "gjc"), join(h.stage, "real-gjc")]);
				symlinkSync(join(h.stage, "real-gjc"), join(h.stage, "bin", "gjc"));
			},
		],
		[
			"cannot be copied",
			"gjc-copy",
			(h: Home) => {
				const cp = join(h.root, "fakes", "cp");
				writeFileSync(cp, '#!/usr/bin/env bash\n/bin/cp "$@"; echo "No space left on device" >&2; exit 1\n');
				chmodSync(cp, 0o755);
			},
		],
	] as const) {
		test(`a prefix that ${problem} is refused before any stop`, () => {
			const h = makeHome();
			arrange(h);
			const units = readFileSync(h.units, "utf8");
			const result = swap(h, ["--gjc", h.stage]);
			expect(output(result)).toContain(`RESULT REFUSED reason=${reason}`);
			expect(result.exitCode).toBe(2);
			expect(readFileSync(h.units, "utf8")).toBe(units);
			expect(existsSync(join(h.stage, "marker"))).toBe(true);
			expect(readdirSync(h.bin).filter((name) => name.startsWith(".swap-staging-"))).toEqual([]);
		});
	}

	test("a bin folder on another filesystem than the prefixes is refused before any stop", () => {
		const h = makeHome();
		const far = mkdtempSync("/dev/shm/swap-test-");
		try {
			Bun.spawnSync(["mv", h.bin, join(far, "bin")]);
			h.bin = join(far, "bin");
			const units = readFileSync(h.units, "utf8");
			const result = swap(h, ["--gjc", h.stage]);
			expect(output(result)).toContain(`RESULT REFUSED reason=gjc-other-filesystem ${h.bin}`);
			expect(result.exitCode).toBe(2);
			expect(readFileSync(h.units, "utf8")).toBe(units);
		} finally {
			rmSync(far, { recursive: true, force: true });
		}
	});

	test("--help and a missing --release print every option and the exit codes", () => {
		const options = [...readFileSync(SWAP, "utf8").matchAll(/^\t\t(--[a-z]+)\)/gm)].map((match) => match[1]);
		expect(options).toContain("--wait");
		for (const args of [["--help"], []]) {
			const result = Bun.spawnSync(["bash", SWAP, ...args], { stdout: "pipe", stderr: "pipe" });
			expect(result.exitCode).toBe(args.length ? 0 : 2);
			const text = `${result.stdout}${result.stderr}`;
			for (const option of options) expect(text).toMatch(new RegExp(`^  ${option} `, "m"));
			expect(text).toContain("3 rollback failed (manual steps printed).");
			expect(text).not.toContain("set -uo");
			expect(text).not.toMatch(/^#/m);
		}
	});

	test("a rollback that cannot stop a unit fails loudly with the manual steps", () => {
		const h = makeHome({ releaseReady: "false", sticky: true });
		installPatchedCurrent(h);
		const result = swap(h, []);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED");
		expect(text).toContain(`backup=${join(h.state, "backups")}`);
		expect(text).toContain("manual: stop");
		expect(text).not.toContain("ROLLED_BACK");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("new-admin\n");
	}, 30_000);

	test("a binary-only failed rollback never advises touching the gjc pin or current link", () => {
		const h = makeHome({ releaseReady: "false", sticky: true });
		rmSync(join(h.state, "gjc", "0.24.1"), { recursive: true });
		writeFileSync(join(h.state, "gjc", "0.24.1"), "untouched file\n");
		rmSync(join(h.state, "gjc", "current"));
		symlinkSync("-", join(h.state, "gjc", "current"));
		installPatchedCurrent(h, "-");
		const result = swap(h, []);
		expect(result.exitCode).toBe(3);
		const text = output(result);
		expect(text).toContain("RESULT ROLLBACK_FAILED");
		expect(text).not.toMatch(/manual: (remove|point|move) [^\n]*gjc/);
		expect(readFileSync(join(h.state, "gjc", "0.24.1"), "utf8")).toBe("untouched file\n");
	}, 30_000);

	test("a gateway Promy has not run is refused before anything changes, with both hashes", () => {
		const h = makeHome();
		// Only the gateway differs: the CLI still matches the release.
		writeFileSync(h.env.PROMY_GATEWAY_EXE, "#!/usr/bin/env bash\nexit 0\n");
		const before = readFileSync(join(h.bin, "gajaeway-admin"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		const text = output(result);
		expect(text).toContain("RESULT REFUSED reason=build-not-tested-on-promy");
		const hash = (file: string) => new Bun.CryptoHasher("sha256").update(readFileSync(file)).digest("hex");
		const releaseCli = hash(join(h.release, "gajaeway"));
		expect(text).toContain(`gateway release=${hash(join(h.release, "gajaeway-gateway"))}`);
		expect(text).toContain(`promy=${hash(h.env.PROMY_GATEWAY_EXE)}`);
		expect(text).toContain(`cli release=${releaseCli} promy=${releaseCli}`);
		// Nothing moved: no backup, no stop, no install.
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe(before);
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
		expect(existsSync(join(h.bin, ".envs"))).toBe(false);
	});

	test("a CLI Promy has not run is refused even when the gateway matches", () => {
		const h = makeHome();
		writeFileSync(join(h.env.PROMY_STATE, "bin", "gajaeway"), "#!/usr/bin/env bash\nexit 0\n");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		const text = output(result);
		expect(text).toContain("RESULT REFUSED reason=build-not-tested-on-promy");
		const hash = (file: string) => new Bun.CryptoHasher("sha256").update(readFileSync(file)).digest("hex");
		const releaseGateway = hash(join(h.release, "gajaeway-gateway"));
		expect(text).toContain(`gateway release=${releaseGateway} promy=${releaseGateway}`);
		expect(text).toContain(`cli release=${hash(join(h.release, "gajaeway"))}`);
		expect(text).toContain(`promy=${hash(join(h.env.PROMY_STATE, "bin", "gajaeway"))}`);
	});

	test("a non-positive MainPID is refused before any stop", () => {
		const h = makeHome();
		delete h.env.PROMY_GATEWAY_EXE;
		h.env.FAKE_MAIN_PID = "0";
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("RESULT REFUSED reason=promy-gateway-pid 0");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
	});

	test("a version 2 broker manifest is provisioned from the manifest paths before any unit starts", () => {
		const h = makeHome({ brokerVersion: 2 });
		const source = join(h.root, "operator", "agent");
		const dataSource = join(h.root, "operator", "data");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(provisionCalls(h)).toEqual([
			`broker-agent provision --mode update --from ${source} --data-source ${dataSource}`,
		]);
		const manifest = JSON.parse(readFileSync(join(h.state, "broker", "provision", "manifest.json"), "utf8"));
		expect(manifest.version).toBe(3);
		expect(readFileSync(join(h.state, "broker", "agent", "agent.db"), "utf8")).toBe("v3-db\n");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		// The success path keeps the credential snapshot for operator recovery.
		const snapshot = join(backupDir(h), "broker");
		expect(existsSync(snapshot)).toBe(true);
		expect(statSync(snapshot).mode & 0o777).toBe(0o700);
		expect(statSync(join(snapshot, "agent")).mode & 0o777).toBe(0o700);
		expect(readFileSync(join(snapshot, "agent", "agent.db"), "utf8")).toBe("v2-db\n");
		expect(output(result)).toContain(`broker_snapshot=${snapshot}`);
		expect(output(result)).not.toContain("provider logins must be redone");
	});

	test("a provision that filtered rotating OAuth rows tells the operator to redo logins in the broker agent dir", () => {
		const h = makeHome({ brokerVersion: 2 });
		h.env.FAKE_PROVISION_FILTERED = "anthropic,openai-codex";
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		const text = output(result);
		expect(text).toContain("provider logins must be redone under");
		expect(text).toContain(`GJC_CODING_AGENT_DIR=${join(h.state, "broker", "agent")}`);
		expect(text).toContain("filteredProviders=anthropic,openai-codex");
		expect(text).toContain(`broker_snapshot=${join(backupDir(h), "broker")}`);
	});

	test("a version 3 broker manifest skips provisioning", () => {
		const h = makeHome({ brokerVersion: 3 });
		const before = readFileSync(join(h.state, "broker", "provision", "manifest.json"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(output(result)).not.toContain("broker_snapshot=");
		expect(provisionCalls(h)).toEqual([]);
		expect(readFileSync(join(h.state, "broker", "provision", "manifest.json"), "utf8")).toBe(before);
		expect(readFileSync(join(h.state, "broker", "agent", "agent.db"), "utf8")).toBe("v2-db\n");
	});

	test("a home without a broker manifest skips provisioning", () => {
		const h = makeHome();
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(provisionCalls(h)).toEqual([]);
	});

	test("a failed health check after provisioning restores the v2 manifest, provision dir and agent entries", () => {
		const h = makeHome({ brokerVersion: 2, releaseReady: "false" });
		const provision = join(h.state, "broker", "provision");
		const agent = join(h.state, "broker", "agent");
		const before = readFileSync(join(provision, "manifest.json"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		expect(provisionCalls(h)).toHaveLength(1);
		expect(readFileSync(join(provision, "manifest.json"), "utf8")).toBe(before);
		expect(JSON.parse(before).version).toBe(2);
		expect(readFileSync(join(provision, "stale.txt"), "utf8")).toBe("pre-swap\n");
		expect(existsSync(join(provision, "journal.json"))).toBe(false);
		expect(readFileSync(join(agent, "agent.db"), "utf8")).toBe("v2-db\n");
		expect(readFileSync(join(agent, "models.yml"), "utf8")).toBe("v2-models\n");
		expect(readFileSync(join(agent, "config.yml"), "utf8")).toBe("v2-config\n");
		expect(existsSync(join(agent, "model-presets"))).toBe(false);
		expect(existsSync(join(backupDir(h), "broker"))).toBe(false);
	});

	test("a failed provision rolls back the broker state and restores the old binaries", () => {
		const h = makeHome({ brokerVersion: 2 });
		h.env.FAKE_PROVISION_FAIL = "1";
		const provision = join(h.state, "broker", "provision");
		const before = readFileSync(join(provision, "manifest.json"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		expect(output(result)).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.bin, "gajaeway-admin"), "utf8")).toBe("old-admin\n");
		expect(readFileSync(join(provision, "manifest.json"), "utf8")).toBe(before);
		expect(readFileSync(join(h.state, "broker", "agent", "agent.db"), "utf8")).toBe("v2-db\n");
		expect(existsSync(join(h.state, "broker", "agent", "model-presets"))).toBe(false);
		// The new gateway never started, so the live database stays.
		expect(readFileSync(join(h.state, "gateway.db"), "utf8")).toBe("live-db-after-swap\n");
	});

	test("a v2 manifest whose source overlaps the broker home is refused before any stop", () => {
		const h = makeHome({ brokerVersion: 2 });
		const manifestPath = join(h.state, "broker", "provision", "manifest.json");
		const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
		manifest.source = join(h.state, "broker", "agent");
		writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("RESULT REFUSED reason=broker-provision-source-overlaps-home");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
		expect(readdirSync(join(h.state, "backups"))).toHaveLength(0);
	});

	test("a v2 manifest with an absent source is refused before any stop", () => {
		const h = makeHome({ brokerVersion: 2 });
		const manifestPath = join(h.state, "broker", "provision", "manifest.json");
		const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
		manifest.dataSource = join(h.root, "missing");
		writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("RESULT REFUSED reason=broker-manifest-paths");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
	});

	test("a v2 manifest naming another agent dir is refused before any stop", () => {
		const h = makeHome({ brokerVersion: 2 });
		const manifestPath = join(h.state, "broker", "provision", "manifest.json");
		const manifest = JSON.parse(readFileSync(manifestPath, "utf8"));
		manifest.agentDir = join(h.root, "elsewhere");
		mkdirSync(manifest.agentDir, { recursive: true });
		writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("RESULT REFUSED reason=broker-agent-dir-mismatch");
		expect(readFileSync(h.units, "utf8")).toContain("gajaeway-broker active");
	});

	test("swap.sh's required broker manifest version matches broker-host.ts", () => {
		const host = readFileSync(
			join(import.meta.dir, "..", "..", "packages", "gateway", "src", "broker-host.ts"),
			"utf8",
		);
		const script = readFileSync(SWAP, "utf8");
		const required = /manifest\.version !== (\d+)/.exec(host)?.[1];
		expect(required).toBe("3");
		expect(script).toContain(`BROKER_MANIFEST_VERSION=${required}`);
	});

	test("the Promy gateway hash reads /proc/<MainPID>/exe directly", async () => {
		const h = makeHome();
		delete h.env.PROMY_GATEWAY_EXE;
		const executable = join(h.root, "sleep");
		writeFileSync(executable, readFileSync("/bin/sleep"));
		chmodSync(executable, 0o755);
		const child = Bun.spawn([executable, "10"], { stdin: "ignore", stdout: "ignore", stderr: "ignore" });
		try {
			for (let attempt = 0; attempt < 100; attempt++) {
				try {
					if (readlinkSync(`/proc/${child.pid}/exe`) === executable) break;
				} catch {}
				await Bun.sleep(10);
			}
			await Bun.sleep(50);
			rmSync(executable);
			h.env.FAKE_MAIN_PID = String(child.pid);
			const expected = new Bun.CryptoHasher("sha256").update(readFileSync(`/proc/${child.pid}/exe`)).digest("hex");
			const result = swap(h, ["--gjc", h.stage]);
			const hash = (file: string) => new Bun.CryptoHasher("sha256").update(readFileSync(file)).digest("hex");
			expect(result.exitCode).toBe(2);
			expect(output(result)).toContain(
				`build-not-tested gateway release=${hash(join(h.release, "gajaeway-gateway"))} promy=${expected}`,
			);
		} finally {
			child.kill();
			await child.exited;
		}
	});
});
