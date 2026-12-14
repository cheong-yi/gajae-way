import { afterAll } from "bun:test";
import { tmpdir } from "node:os";
import { createScratchTmp, removeScratchTmp, sweepDeadScratch } from "./scratch-tmp";

// Loaded by the root bunfig.toml before every `bun test` run (#188).
const root = tmpdir();
await sweepDeadScratch(root);
const scratch = await createScratchTmp(root);
process.env.TMPDIR = scratch;
// Agent lanes run tests with the live home in their env. A test or child that
// falls back to the caller's home must land in scratch, never the live database
// (2026-12-14: a fake restore copied a fixture over production's database).
process.env.GAJAEWAY_HOME = `${scratch}/gajaeway-home`;
delete process.env.GAJAEWAY_SOCKET;
delete process.env.GAJAEWAY_SOCKET_PATH;

// A preload-level afterAll runs once, after the last test file of the run.
afterAll(async () => {
	process.env.TMPDIR = root;
	await removeScratchTmp(scratch);
});
