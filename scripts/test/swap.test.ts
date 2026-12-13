import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const SWAP = join(import.meta.dir, "..", "swap.sh");

/** A fake `systemctl` that tracks unit state in a file the test can read. */
function fakeSystemctl(dir: string): string {
	const path = join(dir, "systemctl");
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
state=$FAKE_UNIT_STATE
# drop the --user flag
[[ \${1:-} == --user ]] && shift
cmd=$1; shift
case $cmd in
  is-enabled) exit 0 ;;
  is-active) unit=$1; grep -qx "$unit active" "$state" && echo active || echo inactive ;;
  stop) for u in "$@"; do grep -vq "^$u " "$state" || true; sed -i "/^$u /d" "$state"; done ;;
  start) for u in "$@"; do sed -i "/^$u /d" "$state"; echo "$u active" >>"$state"; done ;;
  *) echo "fake systemctl: unknown $cmd" >&2; exit 1 ;;
esac
`,
	);
	chmodSync(path, 0o755);
	return dir;
}

/** A fake CLI: `work jobs`, `ops backup`, `status`, readiness from `.ready` beside it. */
function fakeCli(path: string, ready: string, jobs: string, tag: string): void {
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
here=$(dirname "$0")
case $1 in
  work)
    offset=0
    while [ $# -gt 0 ]; do [ "$1" = --offset ] && { offset=$2; }; shift; done
    [ "$offset" = 0 ] && cat "$here/.jobs" || true
    ;;
  ops)
    [[ $2 == backup ]] || exit 1
    printf 'backup-db\\n' >"$3"
    ;;
  status)
    printf '{"readiness":{"ready":%s},"schemaVersion":50,"clients":[]}\\n' "$(cat "$here/.ready")"
    ;;
  *) exit 1 ;;
esac
`,
	);
	chmodSync(path, 0o755);
	writeFileSync(join(path, "..", ".ready"), `${ready}\n`);
	writeFileSync(join(path, "..", ".jobs"), jobs);
	writeFileSync(join(path, "..", ".tag"), `${tag}\n`);
}

/** A fake gateway: `restore <backup>` records the call and installs the backup. */
function fakeGateway(path: string): void {
	writeFileSync(
		path,
		`#!/usr/bin/env bash
set -u
here=$(dirname "$0")
[[ $1 == restore ]] || exit 1
echo "$2" >"$here/.restored"
cp "$2" "$here/../gateway.db"
`,
	);
	chmodSync(path, 0o755);
}

interface Home {
	root: string;
	home: string;
	release: string;
	stage: string;
	unitState: string;
	env: Record<string, string>;
}

function makeHome(options: { releaseReady?: string; jobs?: string } = {}): Home {
	const root = mkdtempSync(join(tmpdir(), "swap-test-"));
	const home = join(root, "home");
	const bin = join(home, "bin");
	const release = join(root, "release");
	const stage = join(root, "stage");
	for (const dir of [bin, release, stage, join(home, "backups"), join(home, "gjc", "0.22.0"), join(root, "fakes")]) {
		mkdirSync(dir, { recursive: true });
	}
	const jobs = options.jobs ?? "";
	fakeCli(join(bin, "gajaeway"), "true", jobs, "old");
	fakeGateway(join(bin, "gajaeway-gateway"));
	writeFileSync(join(bin, "gajaeway-admin"), "old-admin\n");
	writeFileSync(join(bin, "gajaeway-discord"), "old-discord\n");
	writeFileSync(join(bin, "package.json"), '{"name":"old"}\n');
	writeFileSync(join(home, "gateway.db"), "live-db-after-swap\n");
	writeFileSync(join(home, "gjc", "0.22.0", "marker"), "old-gjc\n");
	writeFileSync(join(stage, "marker"), "new-gjc\n");

	fakeCli(join(release, "gajaeway"), options.releaseReady ?? "true", jobs, "new");
	fakeGateway(join(release, "gajaeway-gateway"));
	writeFileSync(join(release, "gajaeway-admin"), "new-admin\n");
	writeFileSync(join(release, "gajaeway-discord"), "new-discord\n");
	writeFileSync(join(release, "package.json"), '{"gjc":{"version":"0.22.0"}}\n');

	fakeSystemctl(join(root, "fakes"));
	const unitState = join(root, "units");
	writeFileSync(
		unitState,
		"gajaeway-broker active\ngajaeway-gateway active\ngajaeway-adapter-discord active\ngajaeway-admin active\n",
	);
	return {
		root,
		home,
		release,
		stage,
		unitState,
		env: { FAKE_UNIT_STATE: unitState, PATH: `${join(root, "fakes")}:${process.env.PATH ?? ""}` },
	};
}

function swap(h: Home, args: string[]) {
	return Bun.spawnSync(["bash", SWAP, "--home", h.home, "--release", h.release, "--wait", "0", ...args], {
		env: { ...process.env, ...h.env },
		stdout: "pipe",
		stderr: "pipe",
	});
}

function backupDir(h: Home): string {
	const dirs = readdirSync(join(h.home, "backups")).filter((name) => name.startsWith("swap-") && !name.endsWith(".db"));
	expect(dirs.length).toBe(1);
	return join(h.home, "backups", dirs[0]);
}

function output(result: ReturnType<typeof swap>): string {
	return `${result.stdout.toString()}${result.stderr.toString()}`;
}

describe("swap.sh", () => {
	test("clean swap installs the release and keeps the old files and prefix", () => {
		const h = makeHome();
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(output(result)).toContain("RESULT OK");
		expect(readFileSync(join(h.home, "bin", "gajaeway-admin"), "utf8")).toBe("new-admin\n");
		expect(readFileSync(join(h.home, "bin", "gajaeway-gateway"), "utf8")).toContain("restore");
		expect(readFileSync(join(h.home, "gjc", "0.22.0", "marker"), "utf8")).toBe("new-gjc\n");
		expect(existsSync(join(backupDir(h), "bin", "gajaeway-admin"))).toBe(true);
		expect(readFileSync(join(backupDir(h), "gjc", "0.22.0", "marker"), "utf8")).toBe("old-gjc\n");
	});

	test("failed health restores the old binaries, the old database and the old prefix", () => {
		const h = makeHome({ releaseReady: "false" });
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(1);
		const text = output(result);
		expect(text).toContain("RESULT ROLLED_BACK");
		expect(readFileSync(join(h.home, "gjc", "0.22.0", "marker"), "utf8")).toBe("old-gjc\n");
		expect(readdirSync(join(backupDir(h), "gjc")).some((name) => name.startsWith("failed-0.22.0-"))).toBe(true);
		const restoredFrom = readFileSync(join(h.home, "bin", ".restored"), "utf8").trim();
		expect(restoredFrom).toBe(join(h.home, "backups", restoredFrom.split("/").pop() ?? ""));
		expect(readFileSync(join(h.home, "gateway.db"), "utf8")).toBe("backup-db\n");
		expect(readFileSync(join(h.home, "bin", ".tag"), "utf8").trim()).toBe("old");
	});

	test("a lane waiting for checks does not block the swap", () => {
		const h = makeHome({
			jobs: "checks awaiting_checks session=abc accepted=x op=- prewalk=on last=- head=- /w\n",
		});
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(0);
		expect(output(result)).toContain("lanes that hold no process: checks");
	});

	test("refuses while a lane is running and touches nothing", () => {
		const h = makeHome({ jobs: "spot run\nalpha running session=abc accepted=x op=- prewalk=on last=- head=- /w\n" });
		const before = readFileSync(join(h.home, "bin", "gajaeway-admin"), "utf8");
		const result = swap(h, ["--gjc", h.stage]);
		expect(result.exitCode).toBe(2);
		expect(output(result)).toContain("REFUSED");
		expect(output(result)).toContain("lanes-running alpha");
		expect(readFileSync(join(h.home, "bin", "gajaeway-admin"), "utf8")).toBe(before);
		expect(readdirSync(join(h.home, "backups")).filter((name) => name.endsWith(".db"))).toHaveLength(0);
	});
});
