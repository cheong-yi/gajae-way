import { createHash, randomUUID } from "node:crypto";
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
import { dirname, join } from "node:path";
import { homeLayout } from "@gajae-gateway/home";
// Bun inlines these packaged text assets into the dist bundle and compiled binary.
import laneSwitchPatch0233 from "./patches/gajae-code/0.23.3-lane-switch.patch" with { type: "text" };
import noSoulPatch0233 from "./patches/gajae-code/0.23.3-no-soul.patch" with { type: "text" };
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

// Applied in this order. The no-soul patch deletes GJC's built-in <soul> block
// from the top-level system prompt.
const INSTALL_PATCHES: Readonly<Record<string, readonly InstallPatch[]>> = {
	"0.23.3": [
		{ name: "lane-switch", text: laneSwitchPatch0233 },
		{ name: "no-soul", text: noSoulPatch0233 },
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

/** True when `dir` was installed from this build's patches and policy module. */
async function hasCurrentReceipt(dir: string, version: string): Promise<boolean> {
	const digest = laneSwitchDigest(version);
	return (
		digest !== undefined && (await readFile(join(dir, LANE_SWITCH_RECEIPT), "utf8").catch(() => undefined)) === digest
	);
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

async function pruneVersions(prefix: string, keep: readonly string[]): Promise<void> {
	const retained = new Set(keep);
	const entries = await readdir(prefix, { withFileTypes: true });
	const versions = entries
		.filter((entry) => entry.isDirectory() && VERSION_PATTERN.test(entry.name))
		.map((entry) => entry.name)
		.sort((left, right) => Bun.semver.order(right, left));
	for (const version of versions) {
		if (retained.size >= 2) break;
		retained.add(version);
	}
	for (const version of versions)
		if (!retained.has(version)) await rm(join(prefix, version), { recursive: true, force: true });
}

const STALE_STAGING_DIR = /^\.staging-/;
const STALE_REPLACING_DIR = /^\.replacing-/;

function errorMessage(error: unknown): string {
	return error instanceof Error ? error.message : String(error);
}

const ASIDE_UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// The suffix must be exactly the UUID the replacement wrote, so 0.23.3 never
// claims the aside of a dashed version such as 0.23.3-rc.1.
function isOwnReplacingAside(name: string, version: string): boolean {
	const prefix = `.replacing-${version}-`;
	return name.startsWith(prefix) && ASIDE_UUID.test(name.slice(prefix.length));
}

/**
 * Remove staging dirs and replaced copies left behind by an install that was
 * killed partway. Callers hold the update lease, so no live install owns them.
 * A versioned .replacing-<version>-<id> dir is only handled by that version's
 * install: it is restored when the version dir is missing, and deleted only when
 * the version dir carries the current receipt, holds this build's lane policy and
 * reports its version.
 */
async function reclaimStaleInstallDirs(prefix: string, version: string, runner: GjcInstallRunner): Promise<void> {
	const versionDir = join(prefix, version);
	const entries = await readdir(prefix, { withFileTypes: true }).catch(() => []);
	for (const entry of entries) {
		if (!entry.isDirectory()) continue;
		const dir = join(prefix, entry.name);
		if (STALE_STAGING_DIR.test(entry.name)) {
			await rm(dir, { recursive: true, force: true }).catch((error) => {
				console.error(`warning: could not remove stale gjc install directory ${entry.name}: ${errorMessage(error)}`);
			});
			continue;
		}
		if (!STALE_REPLACING_DIR.test(entry.name)) continue;
		if (!isOwnReplacingAside(entry.name, version)) {
			console.error(`gjc_replaced_untouched aside=${entry.name}`);
			continue;
		}
		const versionInfo = await lstat(versionDir).catch(() => undefined);
		if (versionInfo === undefined) {
			try {
				await rename(dir, versionDir);
			} catch (error) {
				throw new Error(
					`could not restore replaced gjc directory ${entry.name} to ${versionDir}: ${errorMessage(error)}`,
					{ cause: error },
				);
			}
			console.error(`gjc_replaced_restored version=${version} aside=${entry.name}`);
			continue;
		}
		if (!versionInfo.isDirectory()) {
			console.error(`gjc_replaced_kept version=${version} aside=${entry.name} reason=version-not-directory`);
			continue;
		}
		if (laneSwitchDigest(version) === undefined) {
			console.error(`gjc_replaced_kept version=${version} aside=${entry.name} reason=no-patch`);
			continue;
		}
		if (!(await hasCurrentReceipt(versionDir, version))) {
			console.error(`gjc_replaced_kept version=${version} aside=${entry.name} reason=version-receipt-not-current`);
			continue;
		}
		try {
			if ((await readFile(join(versionDir, LANE_POLICY_PATH), "utf8")) !== LANE_POLICY_SOURCE)
				throw new Error("lane policy differs from this build");
			await verifyGjc(join(versionDir, "bin", "gjc"), versionDir, version, runner);
		} catch (error) {
			console.error(
				`gjc_replaced_kept version=${version} aside=${entry.name} reason=version-not-verified detail=${errorMessage(error)}`,
			);
			continue;
		}
		await rm(dir, { recursive: true, force: true }).catch((error) => {
			console.error(`warning: could not remove replaced gjc directory ${entry.name}: ${errorMessage(error)}`);
		});
	}
}

/** A verified replacement for the active version; the next install discards it if no flip placed it. */
function pendingReplacementDir(prefix: string, version: string): string {
	return join(prefix, `.staging-ready-${version}`);
}

/** The replacement the flip must place; undefined once the version dir itself is current. */
export async function pendingGjcReplacement(home: string, version: string): Promise<string | undefined> {
	const prefix = homeLayout(home).gjcPrefix;
	const pending = pendingReplacementDir(prefix, version);
	if (!(await hasCurrentReceipt(pending, version))) return undefined;
	return (await hasCurrentReceipt(join(prefix, version), version)) ? undefined : pending;
}

/**
 * Move the old copy aside instead of deleting it first, so a failure while
 * placing the replacement keeps the old working copy in reach.
 */
async function replaceVersionDir(prefix: string, version: string, replacement: string): Promise<void> {
	const versionDir = join(prefix, version);
	const aside = join(prefix, `.replacing-${version}-${randomUUID()}`);
	await rename(versionDir, aside);
	try {
		await rename(replacement, versionDir);
	} catch (error) {
		try {
			await rename(aside, versionDir);
		} catch (restoreError) {
			throw new Error(
				`could not restore replaced gjc directory ${aside} to ${versionDir}: ${errorMessage(restoreError)}`,
				{ cause: restoreError },
			);
		}
		throw error;
	}
	await rm(aside, { recursive: true, force: true }).catch((error) => {
		console.error(`warning: could not remove replaced gjc directory ${aside}: ${errorMessage(error)}`);
	});
}

/**
 * Install the gateway-pinned gjc into its versioned private prefix without
 * flipping the current symlink. A stale version that `current` already runs is
 * left alone; its replacement waits for flipGjcPin. This is used by `gajaeway update` which
 * defers the pin flip until after the broker restart succeeds.
 */
export async function installPinnedGjcWithoutFlip(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<string> {
	const { home, version } = options;
	if (!VERSION_PATTERN.test(version)) throw new Error(`invalid pinned gjc version: ${version}`);
	const layout = homeLayout(home);
	const runner = options.runner ?? defaultRunner;
	await mkdir(layout.gjcPrefix, { recursive: true, mode: 0o700 });
	await chmod(layout.gjcPrefix, 0o700);
	await reclaimStaleInstallDirs(layout.gjcPrefix, version, runner);

	const versionDir = join(layout.gjcPrefix, version);
	let staging: string | undefined;
	try {
		let installed = false;
		try {
			const info = await lstat(versionDir);
			if (!info.isDirectory()) throw new Error(`gjc version path is not a directory: ${versionDir}`);
			installed = true;
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
		}
		// The receipt covers every patch and the policy module. A prefix installed from
		// other bytes cannot run this build's lane host, so it is replaced rather than
		// reused. The old prefix stays until the replacement is staged and verified, so
		// a failed install leaves the working one in place.
		let stale = false;
		if (installed) {
			if (laneSwitchDigest(version) !== undefined && !(await hasCurrentReceipt(versionDir, version))) {
				console.error(`gjc_lane_patch_stale version=${version} action=reinstall`);
				stale = true;
				installed = false;
			}
		}

		if (!installed) {
			staging = await mkdtemp(join(layout.gjcPrefix, `.staging-${process.pid}-`));
			await chmod(staging, 0o700);
			await writeFile(
				join(staging, "package.json"),
				`${JSON.stringify({ private: true, dependencies: { "gajae-code": version } }, null, 2)}\n`,
				{ mode: 0o600 },
			);
			const installCommand = ["bun", "install", "--production"];
			assertSuccessful(installCommand, await runner(installCommand, staging));
			await applyInstallPatches(staging, version, runner);
			const installedBin = join(staging, "node_modules", ".bin", "gjc");
			await access(installedBin);
			const binDir = join(staging, "bin");
			await mkdir(binDir, { mode: 0o700 });
			await symlink("../node_modules/.bin/gjc", join(binDir, "gjc"), "file");
			await verifyGjc(join(binDir, "gjc"), staging, version, runner);
			if (stale) {
				if ((await realpath(layout.gjcCurrent).catch(() => undefined)) === (await realpath(versionDir))) {
					// `current` runs this directory, so only the flip may replace it.
					await rename(staging, pendingReplacementDir(layout.gjcPrefix, version));
					staging = undefined;
				} else {
					await replaceVersionDir(layout.gjcPrefix, version, staging);
					staging = undefined;
					await reclaimStaleInstallDirs(layout.gjcPrefix, version, runner);
				}
			} else {
				await rename(staging, versionDir);
				staging = undefined;
			}
		} else {
			await verifyGjc(join(versionDir, "bin", "gjc"), versionDir, version, runner);
		}

		return layout.gjcExecutable();
	} finally {
		if (staging !== undefined) await rm(staging, { recursive: true, force: true });
	}
}

/**
 * Flip the gjc/current symlink to point to the specified version.
 * The version must already be installed via installPinnedGjcWithoutFlip.
 */
export async function flipGjcPin(options: { readonly home: string; readonly version: string }): Promise<void> {
	const { home, version } = options;
	if (!VERSION_PATTERN.test(version)) throw new Error(`invalid pinned gjc version: ${version}`);
	const layout = homeLayout(home);

	const versionDir = join(layout.gjcPrefix, version);
	try {
		const info = await lstat(versionDir);
		if (!info.isDirectory()) throw new Error(`gjc version path is not a directory: ${versionDir}`);
	} catch (error) {
		if ((error as NodeJS.ErrnoException).code === "ENOENT")
			throw new Error(`gjc version ${version} is not installed at ${versionDir}`);
		throw error;
	}

	const pending = await pendingGjcReplacement(home, version);
	if (pending !== undefined) await replaceVersionDir(layout.gjcPrefix, version, pending);
	const previousVersion = await currentVersion(layout.gjcPrefix, layout.gjcCurrent);
	await pruneVersions(layout.gjcPrefix, [version, ...(previousVersion === undefined ? [] : [previousVersion])]);
	const temporaryLink = join(layout.gjcPrefix, `.current-${randomUUID()}`);
	try {
		await symlink(version, temporaryLink, "dir");
		await rename(temporaryLink, layout.gjcCurrent);
	} finally {
		await rm(temporaryLink, { force: true });
	}
}

/** Install the gateway-pinned gjc into its versioned private prefix and flip the pin immediately. */
export async function installPinnedGjc(options: {
	readonly home: string;
	readonly version: string;
	readonly runner?: GjcInstallRunner;
}): Promise<string> {
	const { home, version } = options;
	await installPinnedGjcWithoutFlip(options);
	await flipGjcPin({ home, version });
	return homeLayout(home).gjcExecutable();
}
