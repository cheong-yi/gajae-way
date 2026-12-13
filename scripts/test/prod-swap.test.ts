import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { appendFile, chmod, cp, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, join } from "node:path";

const SCRIPTS = join(import.meta.dir, "..");
const SWAP = join(SCRIPTS, "prod-swap.sh");
const ROLLBACK = join(SCRIPTS, "prod-swap-rollback.sh");
const UNITS = ["unit-broker", "unit-gateway"];
const TS = "20260101T000000Z";

interface World {
	readonly root: string;
	readonly home: string;
	readonly state: string;
	readonly artifact: string;
	readonly units: string;
	readonly fakebin: string;
	readonly db: string;
}

const FAKE_SYSTEMCTL = `#!/usr/bin/env bash
set -u
R=$FAKE_SYSTEMCTL_ROOT
verb=$1
[[ $verb == --user ]] && { shift; verb=$1; }
case $verb in
stop)
	unit=$2
	echo "stop $unit" >>"$R/calls.log"
	if [[ $(cat "$R/units/$unit.mode" 2>/dev/null) == stop-fails ]]; then exit 0; fi
	echo inactive >"$R/units/$unit.state" ;;
start)
	unit=$2
	echo "start $unit" >>"$R/calls.log"
	if [[ $(cat "$R/units/$unit.mode" 2>/dev/null) == start-fails ]]; then exit 1; fi
	echo active >"$R/units/$unit.state" ;;
show)
	prop= state=
	while (($#)); do
		case $1 in
		-p) prop=$2; shift 2 ;;
		--value) shift ;;
		*) state=$1; shift ;;
		esac
	done
	if [[ -f "$R/units/$state.query-fails" && $prop != ExecStart ]]; then exit 1; fi
	case $prop in
	ActiveState) cat "$R/units/$state.state" 2>/dev/null || echo inactive ;;
	LoadState)
		if [[ -f "$R/units/$state.missing" ]]; then echo not-found; else echo loaded; fi ;;
	ExecStart)
		if [[ -f "$R/units/$state.exec-fails" ]]; then exit 1; fi
		exe=$(cat "$R/units/$state.exec" 2>/dev/null || echo gajaeway-gateway)
		[[ $exe == /* ]] || exe=$R/home/bin/$exe
		echo "{ path=$exe ; argv[]=$exe ; ignore_errors=no ; start_time=[n/a] ; stop_time=[n/a] ; pid=0 ; code=(null) ; status=0/0 }" ;;
	MainPID)
		if [[ -f "$R/units/$state.cgroup-holds" ]]; then echo 4242; else echo 0; fi ;;
	ControlGroup)
		if [[ -f "$R/units/$state.cgroup-holds" ]]; then echo "/user.slice/unit-$state.scope"; else echo ""; fi ;;
	*) exit 5 ;;
	esac ;;
*) exit 0 ;;
esac
`;

const SHIM = (name: string, real: string) => `#!/usr/bin/env bash
key=FAKE_FAIL_${name}
match=\${!key:-}
if [[ -n $match ]]; then
	for arg in "$@"; do
		[[ $arg == *$match* ]] && exit 1
	done
fi
exec ${real} "$@"
`;

async function world(): Promise<World> {
	const root = await mkdtemp(join(tmpdir(), "swap-test-"));
	const home = join(root, "home");
	const state = join(root, "state");
	const artifact = join(root, "artifact");
	const units = join(root, "units");
	const fakebin = join(root, "fakebin");
	for (const dir of [join(home, "bin"), state, join(artifact, "backup"), units, fakebin])
		await mkdir(dir, { recursive: true });
	const db = join(state, "gateway.db");
	seedDb(db, "old");
	await writeFile(join(home, "bin", "gajaeway"), cli(true), { mode: 0o755 });
	await writeFile(join(home, "bin", "gajaeway-gateway"), "previous gateway\n", { mode: 0o755 });
	for (const unit of UNITS) {
		await writeFile(join(units, `${unit}.state`), "active\n");
		await writeFile(join(units, `${unit}.exec`), "gajaeway-gateway\n");
	}
	const systemctl = join(fakebin, "systemctl");
	await writeFile(systemctl, FAKE_SYSTEMCTL, { mode: 0o755 });
	await writeFile(join(fakebin, "sleep"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
	await writeFile(join(fakebin, "mv"), SHIM("MV", "/bin/mv"), { mode: 0o755 });
	await writeFile(join(fakebin, "cp"), SHIM("CP", "/bin/cp"), { mode: 0o755 });
	await writeFile(
		join(fakebin, "fuser"),
		`#!/usr/bin/env bash
R=$FAKE_SYSTEMCTL_ROOT
if [[ -f $R/fuser.error ]]; then exit 2; fi
path=\${@: -1}
if [[ -f $R/fuser.busy ]] && [[ $path == *$(cat "$R/fuser.busy")* ]]; then exit 0; fi
exit 1
`,
		{ mode: 0o755 },
	);
	return { root, home, state, artifact, units, fakebin, db };
}

function seedDb(path: string, marker: string): void {
	const db = new Database(path);
	db.run("CREATE TABLE schema_migrations(version INTEGER)");
	db.run("INSERT INTO schema_migrations VALUES (47)");
	db.run("CREATE TABLE marker(v TEXT)");
	db.run("INSERT INTO marker VALUES (?)", [marker]);
	db.close();
}

function markerRows(path: string): string[] {
	const db = new Database(path, { readonly: true });
	try {
		return (db.query("SELECT v FROM marker ORDER BY v").all() as { v: string }[]).map((row) => row.v);
	} finally {
		db.close();
	}
}

function cli(ready: boolean, writeRow = false): string {
	const row = writeRow
		? `bun -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1]); d.run("INSERT INTO marker VALUES (?)", ["new"]); d.close();' "$GAJAEWAY_HOME/gateway.db"`
		: "";
	return `#!/usr/bin/env bash
${row}
echo '{"readiness":{"ready":${ready}},"schemaVersion":50}'
`;
}

async function stageRelease(
	w: World,
	opts: { ready?: boolean; writeRow?: boolean; extra?: readonly string[]; includeExec?: boolean } = {},
): Promise<string> {
	const ready = opts.ready ?? true;
	const writeRow = opts.writeRow ?? false;
	const release = await mkdtemp(join(w.root, "release-"));
	await mkdir(join(release, "bin"), { recursive: true });
	const names = new Set(["gajaeway", "gajaeway-gateway", ...(opts.extra ?? [])]);
	if (opts.includeExec !== false)
		for (const unit of UNITS) names.add(basename((await readFile(join(w.units, `${unit}.exec`), "utf8")).trim()));
	await writeFile(join(release, "bin", "gajaeway"), cli(ready, writeRow), { mode: 0o755 });
	for (const name of names) {
		if (name === "gajaeway") continue;
		await writeFile(join(release, "bin", name), `new ${name}\n`, { mode: 0o755 });
	}
	const sums = await Promise.all(
		[...names].map(async (name) => {
			const bytes = await readFile(join(release, "bin", name));
			return `${createHash("sha256").update(bytes).digest("hex")}  ${name}`;
		}),
	);
	await writeFile(join(release, "SHA256SUMS"), `${sums.join("\n")}\n`);
	return release;
}

async function rewriteSums(release: string): Promise<void> {
	const names = (await readdir(join(release, "bin"))).sort();
	const sums = await Promise.all(
		names.map(async (name) => {
			const bytes = await readFile(join(release, "bin", name));
			return `${createHash("sha256").update(bytes).digest("hex")}  ${name}`;
		}),
	);
	await writeFile(join(release, "SHA256SUMS"), `${sums.join("\n")}\n`);
}

interface Run {
	readonly status: number | null;
	readonly stdout: string;
	readonly stderr: string;
	readonly log: string;
}

async function runScript(
	w: World,
	script: string,
	args: string[],
	env: Record<string, string> = {},
	cwd?: string,
): Promise<Run> {
	const proc = spawnSync("bash", [script, ...args], {
		cwd,
		env: {
			...process.env,
			PATH: `${w.fakebin}:${process.env.PATH}`,
			FAKE_SYSTEMCTL_ROOT: w.root,
			XDG_RUNTIME_DIR: "/run/user/0",
			...env,
		},
		encoding: "utf8",
	});
	const logPath = join(w.artifact, "result.txt");
	const log = existsSync(logPath) ? await readFile(logPath, "utf8") : "";
	return { status: proc.status, stdout: proc.stdout, stderr: proc.stderr, log };
}

const swapArgs = (w: World, release: string, extra: string[] = []) => [
	"--release",
	release,
	"--previous",
	"old-label",
	"--artifact",
	w.artifact,
	"--home",
	w.home,
	"--state",
	w.state,
	"--units",
	UNITS.join(" "),
	"--wait",
	"0",
	...extra,
];

const rollbackArgs = (w: World, extra: string[] = []) => [
	"--artifact",
	w.artifact,
	"--previous",
	"old-label",
	"--home",
	w.home,
	"--state",
	w.state,
	"--units",
	UNITS.join(" "),
	"--wait",
	"0",
	...extra,
];

async function prepareRollbackArtifact(w: World, ts = TS): Promise<void> {
	await writeFile(join(w.artifact, "BACKUP_TS"), `${ts}\n`);
	const snapshot = join(w.artifact, "backup", `gateway.db.preswap-${ts}`);
	await cp(w.db, snapshot);
	await chmod(snapshot, 0o600);
	const names = new Set(["gajaeway", "gajaeway-gateway"]);
	for (const unit of UNITS) names.add(basename((await readFile(join(w.units, `${unit}.exec`), "utf8")).trim()));
	for (const name of names) await cp(join(w.home, "bin", name), join(w.home, "bin", `${name}.prev-old-label-${ts}`));
	await writeFile(join(w.artifact, "swap.manifest"), `${[...names].join("\n")}\n`);
}

function calls(w: World): string[] {
	const path = join(w.root, "calls.log");
	return existsSync(path) ? readFileSync(path, "utf8").trim().split("\n").filter(Boolean) : [];
}

const starts = (w: World) => calls(w).filter((line) => line.startsWith("start"));

test("the swap stops every writer before the snapshot and starts them after the install", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(0);
	const snapshotAt = run.log.indexOf("db snapshot");
	expect(snapshotAt).toBeGreaterThan(-1);
	for (const unit of UNITS) {
		expect(run.log.indexOf(`stopped ${unit}`)).toBeLessThan(snapshotAt);
		expect(run.log.indexOf(`started ${unit}`)).toBeGreaterThan(snapshotAt);
	}
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("new gajaeway-gateway\n");
	const snapshots = await readdir(join(w.artifact, "backup"));
	expect(snapshots).toContain(`gateway.db.preswap-${(await readFile(join(w.artifact, "BACKUP_TS"), "utf8")).trim()}`);
	expect(await markerRows(w.db)).toEqual(["old"]);
});

test("the swap replaces the executable the units run, not just a same-named file", async () => {
	const w = await world();
	for (const unit of UNITS) await writeFile(join(w.units, `${unit}.exec`), "gajaeway-gateway.new\n");
	await writeFile(join(w.home, "bin", "gajaeway-gateway.new"), "previous gateway\n", { mode: 0o755 });
	const release = await stageRelease(w, { extra: ["gajaeway-gateway.new"] });
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(0);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway.new"), "utf8")).toBe("new gajaeway-gateway.new\n");
});

test("the swap refuses a release that lacks the executable its units run", async () => {
	const w = await world();
	await writeFile(join(w.units, "unit-gateway.exec"), "gajaeway-gateway.new\n");
	await writeFile(join(w.home, "bin", "gajaeway-gateway.new"), "previous gateway\n", { mode: 0o755 });
	const release = await stageRelease(w, { includeExec: false });
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=release-exec-missing gajaeway-gateway.new");
	expect(calls(w)).toEqual([]);
});

test("the swap refuses a unit query that does not answer", async () => {
	const w = await world();
	await writeFile(join(w.units, "unit-gateway.query-fails"), "");
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=still-active unit-gateway");
	expect((await readdir(join(w.artifact, "backup"))).length).toBe(0);
});

test("the swap refuses to touch anything when a unit will not stop", async () => {
	const w = await world();
	await writeFile(join(w.units, "unit-gateway.mode"), "stop-fails");
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED");
	expect(await readdir(join(w.artifact, "backup"))).toEqual([]);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("previous gateway\n");
	expect(starts(w)).toEqual([]);
});

test("the swap refuses an empty unit list", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const args = swapArgs(w, release).map((arg) => arg);
	args[args.indexOf("--units") + 1] = "";
	const run = await runScript(w, SWAP, args);
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=units-empty");
});

test("the swap refuses a missing database before stopping anything", async () => {
	const w = await world();
	await rm(w.db);
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=db-missing");
	expect(calls(w)).toEqual([]);
	expect(existsSync(w.db)).toBe(false);
});

test("the swap refuses a checksum list that does not cover the staged files", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(join(release, "bin", "gajaeway-admin"), "extra\n", { mode: 0o755 });
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=sums-cover");
	expect(calls(w)).toEqual([]);
});

test("the swap refuses a release whose checksum list is wrong", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(join(release, "bin", "gajaeway-gateway"), "tampered\n", { mode: 0o755 });
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=release-sums");
	expect(calls(w)).toEqual([]);
});

test("the swap accepts a relative release path", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const cwd = join(w.root, "sub");
	await mkdir(cwd, { recursive: true });
	const relative = `../${basename(release)}`;
	const run = await runScript(w, SWAP, swapArgs(w, relative), {}, cwd);
	expect(run.status).toBe(0);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("new gajaeway-gateway\n");
});

test("the swap refuses while another deployment holds the lock", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const lock = join(w.state, "deploy.lock");
	const holder = spawn("flock", [lock, "bash", "-c", "sleep 5"], { stdio: "ignore" });
	try {
		await Bun.sleep(150);
		const run = await runScript(w, SWAP, swapArgs(w, release));
		expect(run.status).toBe(2);
		expect(run.log).toContain("reason=lock-busy");
		expect(calls(w)).toEqual([]);
	} finally {
		holder.kill();
	}
});

test("a failed health check rolls back, restores the snapshot and exits 4", async () => {
	const w = await world();
	const release = await stageRelease(w, { ready: false, writeRow: true });
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(4);
	expect(run.log).toContain("RESULT ROLLED_BACK");
	expect(run.log).not.toContain("RESULT ROLLBACK_FAILED");
	expect(await markerRows(w.db)).toEqual(["old"]);
	const failed = (await readdir(join(w.artifact, "backup"))).find((name) => name.startsWith("failed-db-"));
	if (failed === undefined) throw new Error("no failed-db copy");
	expect(markerRows(join(w.artifact, "backup", failed, "gateway.db"))).toContain("new");
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("previous gateway\n");
	for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("active");
});

test("the swap reports ROLLBACK_FAILED and exits 5 when the rollback cannot recover", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const tamper = `#!/usr/bin/env bash
rm -f "$GAJAEWAY_HOME"/../home/bin/*.prev-*
echo '{"readiness":{"ready":false},"schemaVersion":50}'
`;
	await writeFile(join(release, "bin", "gajaeway"), tamper, { mode: 0o755 });
	await rewriteSums(release);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(5);
	expect(run.log).toContain("RESULT ROLLBACK_FAILED");
	expect(run.log).not.toContain("RESULT ROLLED_BACK");
});

test("the rollback refuses a missing previous file before stopping anything", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await rm(join(w.home, "bin", `gajaeway-gateway.prev-old-label-${TS}`));
	const before = await readFile(w.db);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain(`RESULT ABORTED reason=previous-file-missing bin/gajaeway-gateway.prev-old-label-${TS}`);
	expect(calls(w)).toEqual([]);
	expect(await readFile(w.db)).toEqual(before);
});

test("the rollback refuses an unreadable previous file before stopping anything", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await chmod(join(w.home, "bin", `gajaeway-gateway.prev-old-label-${TS}`), 0o000);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=previous-file-unreadable");
	expect(calls(w)).toEqual([]);
});

test("the rollback refuses a manifest that does not cover the executable the units run", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-gateway.exec"), "gajaeway-gateway.new\n");
	await cp(join(w.home, "bin", "gajaeway-gateway"), join(w.home, "bin", `gajaeway-gateway.new.prev-old-label-${TS}`));
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=manifest-exec-missing gajaeway-gateway.new");
	expect(calls(w)).toEqual([]);
});

test("the rollback refuses a missing manifest", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await rm(join(w.artifact, "swap.manifest"));
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=manifest-missing");
	expect(calls(w)).toEqual([]);
});

test("the rollback refuses a malformed manifest entry", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.artifact, "swap.manifest"), "gajaeway\n../escape\ngajaeway-gateway\n");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=manifest-entry");
	expect(calls(w)).toEqual([]);
});

test("the rollback refuses a snapshot that does not open", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.artifact, "backup", `gateway.db.preswap-${TS}`), "not a database");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=snapshot-unreadable");
	expect(calls(w)).toEqual([]);
});

test("the rollback restores the snapshot named by BACKUP_TS, not a newer one", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	const decoy = join(w.artifact, "backup", "gateway.db.preswap-20260202T000000Z");
	seedDb(decoy, "decoy");
	await Bun.sleep(20);
	await writeFile(decoy, await readFile(decoy));
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(0);
	expect(await markerRows(w.db)).toEqual(["old"]);
});

test("the rollback refuses a unit query that does not answer", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-gateway.query-fails"), "");
	const before = await readFile(w.db);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=still-active unit-gateway");
	expect(await readFile(w.db)).toEqual(before);
});

test("the rollback refuses a unit that will not stop", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-gateway.mode"), "stop-fails");
	const before = await readFile(w.db);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=still-active unit-gateway");
	expect(await readFile(w.db)).toEqual(before);
	expect((await readdir(join(w.artifact, "backup"))).some((name) => name.startsWith("failed-db-"))).toBe(false);
});

test("the rollback refuses an explicit gjc restore that is not a prefix", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w, ["--gjc-restore", join(w.root, "missing-gjc")]));
	expect(run.status).toBe(2);
	expect(run.log).toContain("reason=gjc-restore-missing");
	expect(calls(w)).toEqual([]);
});

for (const file of ["gateway.db", "gateway.db-wal", "gateway.db-shm"]) {
	test(`the rollback leaves the units stopped when moving ${file} fails`, async () => {
		const w = await world();
		await prepareRollbackArtifact(w);
		if (file !== "gateway.db") await writeFile(join(w.state, file), "");
		const run = await runScript(w, ROLLBACK, rollbackArgs(w), { FAKE_FAIL_MV: file });
		expect(run.status).toBe(2);
		expect(run.log).toContain(`RESULT ABORTED reason=move ${file}`);
		expect(starts(w)).toEqual([]);
		for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("inactive");
	});
}

test("the rollback leaves the units stopped when the snapshot copy fails", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w), { FAKE_FAIL_CP: `gateway.db.preswap-${TS}` });
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=restore-db");
	expect(starts(w)).toEqual([]);
	for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("inactive");
});

test("the rollback leaves the units stopped when a previous file cannot be restored", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w), { FAKE_FAIL_CP: ".gajaeway-gateway.rollback" });
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=restore-file gajaeway-gateway");
	for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("inactive");
	expect(starts(w)).toEqual([]);
});

test("a start failure after another unit started reports partial startup", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-gateway.mode"), "start-fails");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(6);
	expect(run.log).toContain("RESULT PARTIAL_START started=unit-broker failed=unit-gateway");
	expect((await readFile(join(w.units, "unit-broker.state"), "utf8")).trim()).toBe("active");
	expect((await readFile(join(w.units, "unit-gateway.state"), "utf8")).trim()).toBe("inactive");
});

test("a start failure on the first unit is reported as a start failure", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-broker.mode"), "start-fails");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(6);
	expect(run.log).toContain("RESULT START_FAILED failed=unit-broker");
	expect(starts(w)).toEqual(["start unit-broker"]);
});

test("the rollback restores the snapshot and the previous files on success", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(w.db, Buffer.alloc(0));
	seedDb(w.db, "new");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(0);
	expect(run.log).toContain("RESULT OK");
	expect(await markerRows(w.db)).toEqual(["old"]);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("previous gateway\n");
	for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("active");
});

test("the swap fails when a unit's ExecStart query fails", async () => {
	const w = await world();
	await writeFile(join(w.units, `${UNITS[1]}.exec-fails`), "");
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain(`RESULT ABORTED reason=exec-query ${UNITS[1]}`);
	expect(calls(w).filter((line) => line.startsWith("stop"))).toEqual([]);
});

test("the swap refuses an executable outside the installed bin directory", async () => {
	const w = await world();
	await writeFile(join(w.units, `${UNITS[1]}.exec`), "/other/bin/gajaeway-gateway\n");
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=exec-outside-bin /other/bin/gajaeway-gateway");
	expect(calls(w).filter((line) => line.startsWith("stop"))).toEqual([]);
});

test("the swap refuses a malformed checksum line before stopping", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await appendFile(join(release, "SHA256SUMS"), "deadbeef  gajaeway-extra\n");
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=release-sums");
	expect(calls(w).filter((line) => line.startsWith("stop"))).toEqual([]);
});

test("the swap refuses an outsider's lock variable while the lock is busy", async () => {
	const w = await world();
	const release = await stageRelease(w);
	const lock = join(w.state, "deploy.lock");
	const holder = spawn("flock", [lock, "bash", "-c", "sleep 5"], { stdio: "ignore" });
	await new Promise((r) => setTimeout(r, 200));
	try {
		const run = await runScript(w, SWAP, swapArgs(w, release), { PROD_SWAP_LOCK_HELD: "1" });
		expect(run.status).toBe(2);
		expect(run.log).toContain("reason=lock-busy");
	} finally {
		holder.kill();
	}
});

test("the swap refuses a database still held after the stops", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(join(w.root, "fuser.busy"), "gateway.db\n");
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=db-busy");
	expect(existsSync(join(w.artifact, "backup", `gateway.db.preswap-${TS}`))).toBe(false);
});

test("the swap refuses when the file-holder check cannot run", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(join(w.root, "fuser.error"), "");
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=db-check-failed");
});

test("the swap refuses a unit whose cgroup is not empty after the stop", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(join(w.units, `${UNITS[0]}.cgroup-holds`), "");
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(2);
});

test("the rollback refuses an unterminated manifest line", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.artifact, "swap.manifest"), "gajaeway\ngajaeway-gateway");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=manifest-unterminated");
	expect(calls(w).filter((line) => line.startsWith("stop"))).toEqual([]);
});

test("the rollback refuses an empty manifest", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.artifact, "swap.manifest"), "");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).toBe(2);
	expect(run.log).toContain("RESULT ABORTED reason=manifest-empty");
	expect(calls(w).filter((line) => line.startsWith("stop"))).toEqual([]);
});

test("the swap defaults cover the admin unit", async () => {
	const w = await world();
	await writeFile(join(w.units, "gajaeway-admin.exec"), "gajaeway-admin\n");
	const release = await stageRelease(w);
	const run = await runScript(w, SWAP, [
		"--release",
		release,
		"--previous",
		"prev",
		"--home",
		w.home,
		"--state",
		w.state,
		"--artifact",
		w.artifact,
		"--wait",
		"5",
	]);
	expect(run.status).toBe(2);
});

test("the swap rolls back when the CLI reports ready but exits nonzero", async () => {
	const w = await world();
	const release = await stageRelease(w);
	await writeFile(
		join(release, "bin", "gajaeway"),
		`#!/usr/bin/env bash
echo '{"readiness":{"ready":true},"schemaVersion":2}'
exit 1
`,
		{ mode: 0o755 },
	);
	await rewriteSums(release);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(4);
});
