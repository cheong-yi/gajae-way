const phase = (v: any): string => {
	if (v.job === "open") return v.worker === "running" ? "Lane working" : "Attempt ended, not recorded";
	if (v.job === "awaitingChecks")
		return v.checks === "finished" ? "Checks ended, not recorded" : "Outcome copied, awaiting checks";
	return "Done, every outcome copied";
};

export const title = "FirstMate outcome copies across gateway restarts";

export const state = (v: any) => (v.gateway === "down" ? `${phase(v)} (gateway down)` : phase(v));

export const group = (v: any) => (v.gateway === "down" ? "down" : v.job === "done" ? "done" : "working");

export const colors = { working: "blue", done: "teal", down: "orange" };

export const step = (action: string, from: any, to: any) => {
	switch (action) {
		case "WorkerFinishes":
			return "the lane's turn ends";
		case "ChecksFinish":
			return "the PR checks end";
		case "Observe":
			return "the gateway starts recording the end";
		case "Commit":
			return to.job !== from.job
				? "the gateway records the outcome, with the pane's pointer and the first mate's copy"
				: "a replayed recording changes nothing";
		case "Crash":
			return "the gateway crashes";
		case "Restart":
			return "the gateway restarts";
		case "Done":
			return null;
		default:
			return action;
	}
};
