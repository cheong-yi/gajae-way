import { createHash, randomUUID } from "node:crypto";
import { readFileSync, realpathSync } from "node:fs";
import {
	access,
	chmod,
	lstat,
	mkdir,
	mkdtemp,
	readdir,
	readFile,
	readlink,
	realpath,
	rename,
	rm,
	symlink,
	writeFile,
} from "node:fs/promises";
import { basename, dirname, join, sep } from "node:path";
import { homeLayout, leaseHeld, readLeaseOwner } from "@gajae-gateway/home";
// Bun inlines these packaged text assets into the dist bundle and compiled binary.
import awaitHoldPatch0241 from "./patches/gajae-code/0.24.1-await-hold.patch" with { type: "text" };
import laneSwitchPatch0241 from "./patches/gajae-code/0.24.1-lane-switch.patch" with { type: "text" };
import maintenanceScopePatch0241 from "./patches/gajae-code/0.24.1-maintenance-scope.patch" with { type: "text" };
import noSoulPatch0241 from "./patches/gajae-code/0.24.1-no-soul.patch" with { type: "text" };
import oauthToolAdmissionPatch0241 from "./patches/gajae-code/0.24.1-oauth-tool-admission.patch" with { type: "text" };
import switchedTurnErrorPatch0241 from "./patches/gajae-code/0.24.1-switched-turn-error.patch" with { type: "text" };
// The lane policy is shipped as the text of a real, typechecked module; the same
// file is imported directly by lane-extension.test.ts.
import lanePolicyModule from "./patches/gajae-code/gajaeway-lane.ts" with { type: "text" };

const LANE_POLICY_SOURCE = lanePolicyModule as unknown as string;

export interface GjcInstallRunResult {
	readonly exitCode: number;
	readonly stdout: string;
	readonly stderr: string;
}

export type GjcInstallRunner = (command: readonly string[], cwd: string) => Promise<GjcInstallRunResult>;

const VERSION_PATTERN = /^\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$/;

interface InstallPatch {
	readonly name: string;
	readonly text: string;
}

// Applied in this order, which `scripts/swap.sh` and the verify-firstmate doctor
// hash. The no-soul patch deletes GJC's built-in <soul> block from the top-level system prompt.
const INSTALL_PATCHES: Readonly<Record<string, readonly InstallPatch[]>> = {
	"0.24.1": [
		{ name: "lane-switch", text: laneSwitchPatch0241 },
		{ name: "no-soul", text: noSoulPatch0241 },
		// GJC loses a prompt's end when a to-do reminder follows mid-run compaction; drop this when the pinned GJC release contains #8925.
		{ name: "maintenance-scope", text: maintenanceScopePatch0241 },
		// 0.24.1 rejects every tool call on Anthropic OAuth; drop this when the pinned GJC release contains #8821.
		{ name: "oauth-tool-admission", text: oauthToolAdmissionPatch0241 },
		// 0.24.1 holds a turn for awaited jobs only in sdk/host/session-runtime.ts. A broker's session host takes prompts
		// through sdk/bus/index.ts, which drops `holdAwaitedJobs`. Drop this when the pinned GJC release passes
		// packages/gateway/test/work-lane-await-live.e2e.test.ts without it.
		{ name: "await-hold", text: awaitHoldPatch0241 },
		// 0.24.1 ends a turn as a success, without a message, when a retryable provider error follows the lane's model
		// switch in that turn. Drop this when the pinned GJC release passes the "provider error after the model switch"
		// cases of the same test file without it.
		{ name: "switched-turn-error", text: switchedTurnErrorPatch0241 },
	],
};
const LANE_SWITCH_RECEIPT = ".lane-switch-patch.sha256";
/** Where the patched session host loads the lane policy; derived from its own module. */
export const LANE_POLICY_PATH = "node_modules/@gajae-code/coding-agent/src/sdk/gajaeway-lane.ts";

function installPatches(version: string): readonly InstallPatch[] | undefined {
	return INSTALL_PATCHES[version];
}

/** sha256 of each patch followed by a NUL, then the policy module. */
function laneSwitchDigest(version: string): string | undefined {
	const patches = installPatches(version);
	if (patches === undefined) return undefined;
	const hash = createHash("sha256");
	for (const patch of patches) hash.update(`${patch.text}\0`);
	return hash.update(LANE_POLICY_SOURCE).digest("hex");
}

/**
 * One line for the owner on the folder that `gjc/current` names, read from the folder's name
 * and its patch receipt. A receipt that is not this build's reads as unknown, never official.
 * The running broker may still use the folder that `current` named when it started.
 */
export function describeGjcCopy(home: string): string {
	const { gjcPrefix, gjcCurrent } = homeLayout(home);
	let dir: string;
	try {
		dir = realpathSync(gjcCurrent);
	} catch {
		return `gjc/current in ${home} names no folder: unknown.`;
	}
	const folder = basename(dir);
	const [, version = "", id] = /^(\d+\.\d+\.\d+)(\+[0-9a-f]{8})?$/.exec(folder) ?? [];
	const digest = laneSwitchDigest(version);
	let receipt: string | undefined;
	try {
		if (dir === join(realpathSync(gjcPrefix), folder)) receipt = readFileSync(join(dir, LANE_SWITCH_RECEIPT), "utf8");
	} catch {
		// A folder without a receipt is reported as unknown below.
	}
	if (digest === undefined || receipt !== digest)
		return `gjc/current in ${home} names gjc/${folder}: unknown. Its name and patch receipt do not match this build, so its version and patches are not confirmed.`;
	const patches = installPatches(version)?.map((patch) => patch.name);
	return `gjc/current in ${home} names the ${id === undefined ? "normal" : "repaired"} folder gjc/${folder}: official version ${version} with our patches ${patches?.join(", ")} (set ${digest.slice(0, 8)}).`;
}

async function defaultRunner(command: readonly string[], cwd: string): Promise<GjcInstallRunResult> {
	const child = Bun.spawn([...command], { cwd, stdin: "ignore", stdout: "pipe", stderr: "pipe" });
	const [stdout, stderr, exitCode] = await Promise.all([
		new Response(child.stdout).text(),
		new Response(child.stderr).text(),
		child.exited,
	]);
	return { exitCode, stdout, stderr };
}

function assertSuccessful(command: readonly string[], result: GjcInstallRunResult): void {
	if (result.exitCode !== 0) {
		const detail = result.stderr.trim();
		throw new Error(
			`${command.join(" ")} exited with status ${result.exitCode}${detail.length === 0 ? "" : `: ${detail}`}`,
		);
	}
}

function versionFromOutput(output: string): string | undefined {
	return output.match(/\b\d+\.\d+\.\d+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?\b/)?.[0];
}

async function verifyGjc(path: string, cwd: string, version: string, runner: GjcInstallRunner): Promise<void> {
	await access(path);
	const command = [path, "--version"];
	const result = await runner(command, cwd);
	assertSuccessful(command, result);
	const reported = versionFromOutput(`${result.stdout}\n${result.stderr}`);
	if (reported !== version)
		throw new Error(`gjc version verification failed: expected ${version}, got ${reported ?? "unknown"}`);
}

/**
 * Throws unless `dir` holds a complete install of `version` made of its own files:
 * this build's receipt and lane policy, and an executable that reports the version.
 */
async function verifyInstall(dir: string, version: string, runner: GjcInstallRunner): Promise<void> {
	const digest = laneSwitchDigest(version);
	const root = await realpath(dir);
	const bin = join("bin", "gjc");
	for (const file of digest === undefined ? [bin] : [LANE_SWITCH_RECEIPT, LANE_POLICY_PATH, bin])
		if (!(await realpath(join(dir, file))).startsWith(`${root}${sep}`))
			throw new Error(`${file} resolves outside the install`);
	if (digest !== undefined) {
		if ((await readFile(join(dir, LANE_SWITCH_RECEIPT), "utf8")) !== digest)
			throw new Error("receipt does not match this build's patches");
		if ((await readFile(join(dir, LANE_POLICY_PATH), "utf8")) !== LANE_POLICY_SOURCE)
			throw new Error("lane policy differs from this build");
	}
	await verifyGjc(join(dir, bin), dir, version, runner);
}

/**
 * Apply the pinned version's patches, in order, inside the installed package tree.
 * The patch paths are relative to `node_modules/@gajae-code`. Unlike git apply, patch does
 * not silently skip paths when staging is inside a Git checkout. A patch that does not apply
 * cleanly fails the install; staging is discarded and `current` never moves.
 */
async function applyInstallPatches(staging: string, version: string, runner: GjcInstallRunner): Promise<void> {
	const patches = installPatches(version);
	const digest = laneSwitchDigest(version);
	if (patches === undefined || digest === undefined) return;
	for (const patch of patches) {
		const patchPath = join(staging, `.gjc-${patch.name}.patch`);
		await writeFile(patchPath, patch.text, { mode: 0o600 });
		try {
			const command = [
				"patch",
				"--batch",
				"--forward",
				"--fuzz=0",
				"--strip=1",
				"--directory=node_modules/@gajae-code",
				"--input",
				patchPath,
			];
			assertSuccessful(command, await runner(command, staging));
		} finally {
			await rm(patchPath, { force: true });
		}
	}
	// The receipt covers every patch and the policy module, so an existing prefix
	// that predates any of them is refused instead of running a half-installed lane.
	const policyPath = join(staging, LANE_POLICY_PATH);
	await mkdir(dirname(policyPath), { recursive: true, mode: 0o700 });
	await writeFile(policyPath, LANE_POLICY_SOURCE, { mode: 0o600 });
	await writeFile(join(staging, LANE_SWITCH_RECEIPT), digest, { mode: 0o600 });
}

async function currentVersion(prefix: string, current: string): Promise<string | undefined> {
	try {
		const target = await readlink(current);
		if (target.includes("/") || !VERSION_PATTERN.test(target)) return undefined;
		const targetPath = join(prefix, target);
		if (!(await lstat(targetPath)).isDirectory()) return undefined;
		return target;
	} catch {
		return undefined;
	}
}

/**
 * The one place that deletes installs, reached only from an install. It keeps the install just
 * asked for, the one `current` reaches and every one a running process may use. The broker and
 * the gateway resolve `current` once, after taking their lease, so one that started before the
 * last move of `current` may use any directory. Every other process names its directory, or
 * `current`, in its command line.
 */
async function pruneVersions(home: string, installed: string): Promise<void> {
	const { gjcPrefix: prefix, gjcCurrent } = homeLayout(home);
	const moved = (await lstat(gjcCurrent).catch(() => undefined))?.mtimeMs ?? Number.POSITIVE_INFINITY;
	for (const name of ["broker", "gateway"] as const) {
		if (!(await leaseHeld(home, name))) continue;
		if (!(Date.parse((await readLeaseOwner(home, name))?.startedAt ?? "") > moved)) return;
	}
	const active = await realpath(gjcCurrent).catch(() => undefined);
	const retained = new Set(active === undefined ? [installed] : [installed, basename(active)]);
	const entries = await readdir(prefix, { withFileTypes: true });
	const versions = entries
		.filter((entry) => entry.isDirectory() && VERSION_PATTERN.test(entry.name))
		.map((entry) => entry.name)
		.sort((left, right) => Bun.semver.order(right, left));
	for (const version of versions) {
		if (retained.size >= 2) break;
		retained.add(version);
	}
	const unused = versions.filter((version) => !retained.has(version));
	if (unused.length === 0) return;
	const processes = await defaultRunner(["env", "LC_ALL=C", "ps", "-A", "-ww", "-o", "lstart=,command="], prefix);
	if (processes.exitCode !== 0) return;
	const roots = [prefix, await realpath(prefix)];
	const running = (name: string) =>
		processes.stdout.split("\n").filter((line) => roots.some((root) => line.includes(`${join(root, name)}/`)));
	// A process started through `current` uses what it named then. `lstart` is 24 characters, exact to about a second.
	if (running("current").some((line) => !(Date.parse(line.slice(0, 24)) > moved + 2_000))) return;
	for (const version of unused)
		if (running(version).length === 0) await rm(join(prefix, version), { recursive: true, force: true });
}

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

/** Remove staging dirs left by a killed install. Callers hold the update lease, so no live install owns them. */
async function reclaimStaleStaging(prefix: string): Promise<void> {
	for (const name of await readdir(prefix)) {
		if (!name.startsWith(".staging-")) continue;
		await rm(join(prefix, name), { recursive: true, force: true }).catch((error) => {
			console.error(`warning: could not remove stale gjc install directory ${name}: ${errorMessage(error)}`);
		});
	}
}

/**
 * Every real directory installed for `version`, the one `current` runs first. An install is
 * never replaced in place: a second one is published beside it as `<version>+<id>`.
 */
async function installedDirs(prefix: string, version: string, running: string | undefined): Promise<string[]> {
	return (await readdir(prefix, { withFileTypes: true }).catch(() => []))
		.filter((entry) => entry.isDirectory() && (entry.name === version || entry.name.startsWith(`${version}+`)))
		.map((entry) => entry.name)
		.sort((left, right) => Number(right === running) - Number(left === running));
}

async function firstVerified(
	prefix: string,
	names: readonly string[],
	version: string,
	runner: GjcInstallRunner,
): Promise<string | undefined> {
	for (const name of names) {
		try {
			await verifyInstall(join(prefix, name), version, runner);
			return name;
		} catch (error) {
			console.error(`gjc_install_rejected dir=${name} reason=${errorMessage(error)}`);
		}
	}
	return undefined;
}

/** Install `version` unless a verified copy exists, and return the directory name that holds it. */
async function ensureInstalled(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<string> {
	const { home, version } = options;
	if (!VERSION_PATTERN.test(version)) throw new Error(`invalid pinned gjc version: ${version}`);
	const { gjcPrefix, gjcCurrent } = homeLayout(home);
	const runner = options.runner ?? defaultRunner;
	await mkdir(gjcPrefix, { recursive: true, mode: 0o700 });
	await chmod(gjcPrefix, 0o700);
	await reclaimStaleStaging(gjcPrefix);

	const names = await installedDirs(gjcPrefix, version, await currentVersion(gjcPrefix, gjcCurrent));
	const installed = await firstVerified(gjcPrefix, names, version, runner);
	if (installed !== undefined) {
		await pruneVersions(home, installed);
		return installed;
	}

	const staging = await mkdtemp(join(gjcPrefix, `.staging-${process.pid}-`));
	try {
		await chmod(staging, 0o700);
		await writeFile(
			join(staging, "package.json"),
			`${JSON.stringify({ private: true, dependencies: { "gajae-code": version } }, null, 2)}\n`,
			{ mode: 0o600 },
		);
		const installCommand = ["bun", "install", "--production"];
		assertSuccessful(installCommand, await runner(installCommand, staging));
		await applyInstallPatches(staging, version, runner);
		await access(join(staging, "node_modules", ".bin", "gjc"));
		const binDir = join(staging, "bin");
		await mkdir(binDir, { mode: 0o700 });
		await symlink("../node_modules/.bin/gjc", join(binDir, "gjc"), "file");
		await verifyInstall(staging, version, runner);
		const taken = await lstat(join(gjcPrefix, version)).catch(() => undefined);
		const name = taken ? `${version}+${randomUUID().slice(0, 8)}` : version;
		await rename(staging, join(gjcPrefix, name));
		await pruneVersions(home, name);
		return name;
	} finally {
		await rm(staging, { recursive: true, force: true });
	}
}

/**
 * Install the gateway-pinned gjc into its versioned private prefix without
 * flipping the current symlink. This is used by `gajaeway update` which
 * defers the pin flip until after the broker restart succeeds.
 */
export async function installPinnedGjcWithoutFlip(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<string> {
	await ensureInstalled(options);
	return homeLayout(options.home).gjcExecutable();
}

/** Point gjc/current at an installed directory with one rename. Nothing is deleted. */
export async function pointGjcCurrent(home: string, name: string): Promise<void> {
	const { gjcPrefix, gjcCurrent } = homeLayout(home);
	const temporaryLink = join(gjcPrefix, `.current-${randomUUID()}`);
	try {
		await symlink(name, temporaryLink, "dir");
		await rename(temporaryLink, gjcCurrent);
	} finally {
		await rm(temporaryLink, { force: true });
	}
}

/**
 * Point gjc/current at a verified install of `version`, and throw when none verifies.
 * Returns true when `current` moved.
 */
export async function flipGjcPin(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<boolean> {
	const { home, version } = options;
	if (!VERSION_PATTERN.test(version)) throw new Error(`invalid pinned gjc version: ${version}`);
	const { gjcPrefix, gjcCurrent } = homeLayout(home);
	const running = await currentVersion(gjcPrefix, gjcCurrent);
	const names = await installedDirs(gjcPrefix, version, running);
	if (names.length === 0)
		throw new Error(`pinned gjc version ${version} is not installed (current: ${running ?? "unknown"})`);
	const target = await firstVerified(gjcPrefix, names, version, options.runner ?? defaultRunner);
	if (target === undefined)
		throw new Error(
			`no install of gjc ${version} verifies: ${names.join(", ")}; run \`gajaeway update --force\` to install one`,
		);
	if (target === running) return false;
	await pointGjcCurrent(home, target);
	return true;
}

/** Install the gateway-pinned gjc into its versioned private prefix and flip the pin immediately. */
export async function installPinnedGjc(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<string> {
	await pointGjcCurrent(options.home, await ensureInstalled(options));
	return homeLayout(options.home).gjcExecutable();
}
