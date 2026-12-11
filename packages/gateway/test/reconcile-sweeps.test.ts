import { expect, test } from "bun:test";
import { runReconcileSweeps } from "../src/server/reconcile-sweeps";

const describe = (error: unknown): string => (error instanceof Error ? error.message : String(error));

function deferred(): { promise: Promise<void>; resolve: () => void; reject: (error: Error) => void } {
	let resolve = (): void => {};
	let reject = (_error: Error): void => {};
	const promise = new Promise<void>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	return { promise, resolve, reject };
}

const settle = async (): Promise<void> => {
	for (let i = 0; i < 10; i++) await Promise.resolve();
};

test("the dead-session sweep waits for the persona sweep's probes to finish", async () => {
	const persona = deferred();
	const order: string[] = [];
	const tick = runReconcileSweeps(
		{
			persona: async () => {
				order.push("persona:start");
				await persona.promise;
				order.push("persona:end");
			},
			lanes: async () => void order.push("lanes"),
			retireDead: async () => void order.push("retireDead"),
			log: (line) => order.push(line),
		},
		describe,
	);
	await settle();
	// The lane sweeps do not wait: only the liveness-proof step shares the saturated command pool.
	expect(order).toEqual(["persona:start", "lanes"]);
	persona.resolve();
	await tick;
	expect(order).toEqual(["persona:start", "lanes", "persona:end", "retireDead"]);
});

test("a failed persona sweep is logged and the dead-session sweep still runs after it", async () => {
	const persona = deferred();
	const order: string[] = [];
	const tick = runReconcileSweeps(
		{
			persona: async () => await persona.promise,
			lanes: async () => void order.push("lanes"),
			retireDead: async () => void order.push("retireDead"),
			log: (line) => order.push(line),
		},
		describe,
	);
	await settle();
	expect(order).toEqual(["lanes"]);
	persona.reject(new Error("broker down"));
	await tick;
	expect(order).toEqual(["lanes", "persona recovery sweep failed: broker down", "retireDead"]);
});

test("a persona sweep that throws before its first await is logged, not raised", async () => {
	const order: string[] = [];
	await runReconcileSweeps(
		{
			persona: () => {
				throw new Error("store closed");
			},
			lanes: async () => void order.push("lanes"),
			retireDead: async () => void order.push("retireDead"),
			log: (line) => order.push(line),
		},
		describe,
	);
	expect(order).toEqual(["lanes", "persona recovery sweep failed: store closed", "retireDead"]);
});

test("a failed lane sweep is logged and skips the dead-session sweep", async () => {
	const order: string[] = [];
	await runReconcileSweeps(
		{
			persona: async () => void order.push("persona"),
			lanes: async () => {
				throw new Error("recover failed");
			},
			retireDead: async () => void order.push("retireDead"),
			log: (line) => order.push(line),
		},
		describe,
	);
	expect(order).toEqual(["persona", "lane recovery/sweep failed: recover failed"]);
});

test("a failed dead-session sweep is logged", async () => {
	const order: string[] = [];
	await runReconcileSweeps(
		{
			persona: async () => {},
			lanes: async () => {},
			retireDead: async () => {
				throw new Error("probe failed");
			},
			log: (line) => order.push(line),
		},
		describe,
	);
	expect(order).toEqual(["lane recovery/sweep failed: probe failed"]);
});
