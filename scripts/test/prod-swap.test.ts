import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { chmod, cp, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

const SCRIPTS = join(import.meta.dir, "..");
const SWAP = join(SCRIPTS, "prod-swap.sh");
const ROLLBACK = join(SCRIPTS, "prod-swap-rollback.sh");

interface World {
	readonly root: string;
	readonly home: string;
	readonly state: string;
	readonly artifact: string;
	readonly units: string;
	readonly fakebin: string;
	readonly db: string;
}

const UNITS = ["unit-broker", "unit-gateway"];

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
	for (const unit of UNITS) await writeFile(join(units, `${unit}.state`), "active");
	await writeFile(
		join(fakebin, "systemctl"),
		`#!/usr/bin/env bash
set -u
R=$FAKE_SYSTEMCTL_ROOT
verb=$1
[[ $verb == --user ]] && { shift; verb=$1; }
case $verb in
stop)
	unit=$2
	if [[ $(cat "$R/units/$unit.mode" 2>/dev/null) == stop-fails ]]; then exit 0; fi
	echo inactive >"$R/units/$unit.state"
	echo "stop $unit" >>"$R/calls.log" ;;
start)
	unit=$2
	echo active >"$R/units/$unit.state"
	echo "start $unit" >>"$R/calls.log" ;;
is-active)
	cat "$R/units/$2.state" 2>/dev/null || echo inactive ;;
show)
	unit=\${@: -1}
	state=$(cat "$R/units/$unit.state" 2>/dev/null || echo inactive)
	# stop-fails keeps the unit active even though the stop command exits 0.
	[[ -f "$R/units/$unit.mode" && $(cat "$R/units/$unit.mode") == stop-fails && $state == inactive ]] && state=active
	echo "$state" ;;
*) exit 0 ;;
esac
`,
		{ mode: 0o755 },
	);
	await writeFile(join(fakebin, "sleep"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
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
		? `bun -e 'import { Database } from "bun:sqlite"; const d = new Database(process.argv[1]); d.run("INSERT INTO marker VALUES (?, ?)", ["new", "new"]); d.close();' "$GAJAEWAY_HOME/gateway.db"`
		: "";
	return `#!/usr/bin/env bash
${row}
echo '{"readiness":{"ready":${ready}},"schemaVersion":50}'
`;
}

async function stageRelease(w: World, ready: boolean, writeRow = false): Promise<string> {
	const release = join(w.root, `release-${ready}-${writeRow}`);
	await mkdir(join(release, "bin"), { recursive: true });
	await writeFile(join(release, "bin", "gajaeway"), cli(ready, writeRow), { mode: 0o755 });
	await writeFile(join(release, "bin", "gajaeway-gateway"), "new gateway\n", { mode: 0o755 });
	const sums = await Promise.all(
		["gajaeway", "gajaeway-gateway"].map(async (name) => {
			const bytes = await readFile(join(release, "bin", name));
			return `${createHash("sha256").update(bytes).digest("hex")}  ${name}`;
		}),
	);
	await writeFile(join(release, "SHA256SUMS"), `${sums.join("\n")}\n`);
	return release;
}

interface Run {
	readonly status: number | null;
	readonly stdout: string;
	readonly stderr: string;
	readonly log: string;
}

async function runScript(w: World, script: string, args: string[]): Promise<Run> {
	const env = {
		...process.env,
		PATH: `${w.fakebin}:${process.env.PATH}`,
		FAKE_SYSTEMCTL_ROOT: w.root,
		XDG_RUNTIME_DIR: "/run/user/0",
	};
	const proc = spawnSync("bash", [script, ...args], { env, encoding: "utf8" });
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

async function prepareRollbackArtifact(w: World, ts = "20260101T000000Z"): Promise<void> {
	await writeFile(join(w.artifact, "BACKUP_TS"), `${ts}\n`);
	const snapshot = join(w.artifact, "backup", `gateway.db.preswap-${ts}`);
	await cp(w.db, snapshot);
	await chmod(snapshot, 0o600);
	for (const name of ["gajaeway", "gajaeway-gateway"])
		await cp(join(w.home, "bin", name), join(w.home, "bin", `${name}.prev-old-label-${ts}`));
	await writeFile(join(w.artifact, "swap.manifest"), "gajaeway\ngajaeway-gateway\n");
}

function calls(w: World): string[] {
	const path = join(w.root, "calls.log");
	return existsSync(path) ? readFileSync(path, "utf8").trim().split("\n").filter(Boolean) : [];
}

test("the swap stops every writer before the snapshot and starts them after the install", async () => {
	const w = await world();
	const release = await stageRelease(w, true);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).toBe(0);
	const log = run.log;
	const snapshotAt = log.indexOf("db snapshot");
	expect(snapshotAt).toBeGreaterThan(-1);
	for (const unit of UNITS) {
		expect(log.indexOf(`stopped ${unit}`)).toBeLessThan(snapshotAt);
		expect(log.indexOf(`started ${unit}`)).toBeGreaterThan(snapshotAt);
	}
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("new gateway\n");
	const snapshots = await readdir(join(w.artifact, "backup"));
	expect(snapshots.some((name) => name.startsWith("gateway.db.preswap-"))).toBe(true);
	expect(await markerRows(w.db)).toEqual(["old"]);
	const started = calls(w).filter((line) => line.startsWith("start"));
	expect(started).toHaveLength(UNITS.length);
});

test("the swap refuses to touch anything when a unit will not stop", async () => {
	const w = await world();
	await writeFile(join(w.units, "unit-gateway.mode"), "stop-fails");
	const release = await stageRelease(w, true);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ABORTED");
	expect(await readdir(join(w.artifact, "backup"))).toEqual([]);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("previous gateway\n");
	expect(calls(w).filter((line) => line.startsWith("start"))).toEqual([]);
});

test("a failed health check rolls back, restores the snapshot and says so", async () => {
	const w = await world();
	const release = await stageRelease(w, false, true);
	const run = await runScript(w, SWAP, swapArgs(w, release));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ROLLED_BACK");
	expect(run.log).not.toContain("RESULT ROLLBACK_FAILED");
	// The failed build wrote a row while it ran; the restore must drop it.
	expect(await markerRows(w.db)).toEqual(["old"]);
	expect(await readFile(join(w.home, "bin", "gajaeway-gateway"), "utf8")).toBe("previous gateway\n");
	expect(await readFile(join(w.home, "bin", "gajaeway"), "utf8")).toContain('"ready":true');
	const failed = (await readdir(join(w.artifact, "backup"))).filter((name) => name.startsWith("failed-db-"));
	expect(failed).toHaveLength(1);
	for (const unit of UNITS) {
		expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("active");
	}
});

test("the swap reports ROLLBACK_FAILED when the helper cannot recover", async () => {
	const w = await world();
	const tools = join(w.root, "tools");
	await mkdir(tools, { recursive: true });
	await cp(SWAP, join(tools, "prod-swap.sh"));
	await writeFile(join(tools, "prod-swap-rollback.sh"), "#!/usr/bin/env bash\nexit 1\n", { mode: 0o755 });
	const release = await stageRelease(w, false);
	const run = await runScript(w, join(tools, "prod-swap.sh"), swapArgs(w, release));
	expect(run.log).toContain("RESULT ROLLBACK_FAILED");
	expect(run.log).not.toContain("RESULT ROLLED_BACK");
	expect(run.status).not.toBe(0);
});

test("the rollback refuses a missing previous file before stopping anything", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await rm(join(w.home, "bin", "gajaeway-gateway.prev-old-label-20260101T000000Z"));
	const before = await readFile(w.db);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ABORTED");
	expect(run.log).toContain("reason=previous-file-missing bin/gajaeway-gateway.prev-old-label-20260101T000000Z");
	expect(calls(w)).toEqual([]);
	expect(await readFile(w.db)).toEqual(before);
});

test("the rollback refuses a snapshot that does not open", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.artifact, "backup", "gateway.db.preswap-20260101T000000Z"), "not a database");
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ABORTED reason=snapshot-unreadable");
	expect(calls(w)).toEqual([]);
});

test("the rollback refuses a unit that will not stop", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await writeFile(join(w.units, "unit-gateway.mode"), "stop-fails");
	const before = await readFile(w.db);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ABORTED reason=still-active unit-gateway");
	expect(await readFile(w.db)).toEqual(before);
	expect(existsSync(join(w.artifact, "backup"))).toBe(true);
	expect((await readdir(join(w.artifact, "backup"))).some((name) => name.startsWith("failed-db-"))).toBe(false);
});

test("the rollback leaves the units stopped when the database move fails", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	await chmod(join(w.artifact, "backup"), 0o500);
	try {
		const run = await runScript(w, ROLLBACK, rollbackArgs(w));
		expect(run.status).not.toBe(0);
		expect(run.log).toContain("RESULT ABORTED reason=failed-db-dir");
		for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("inactive");
	} finally {
		await chmod(join(w.artifact, "backup"), 0o700);
	}
});

test("the rollback leaves the units stopped when a previous file cannot be restored", async () => {
	const w = await world();
	await prepareRollbackArtifact(w);
	const target = join(w.home, "bin", "gajaeway-gateway.prev-old-label-20260101T000000Z");
	await chmod(target, 0o000);
	const run = await runScript(w, ROLLBACK, rollbackArgs(w));
	expect(run.status).not.toBe(0);
	expect(run.log).toContain("RESULT ABORTED reason=restore-file gajaeway-gateway");
	for (const unit of UNITS) expect((await readFile(join(w.units, `${unit}.state`), "utf8")).trim()).toBe("inactive");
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
