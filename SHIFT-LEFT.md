# SHIFT-LEFT

Read this before coding a change. It names the planned check ids, levels, and log format for this fork. Where it conflicts with the `shift-left` skill, this file wins.

## Status

None of these checks are built yet. No automated check runs in a gate, hook, or commit. The four warn-level checks in the registry (`sl-prod-channel-fallback`, `sl-undo-before-refusal`, `sl-state-guard-identity`, `sl-tool-receipt-readback`) are planned blocking checks: they do not run yet and block nothing. The guide entries are reviewer guidance. No `.gjc/shift-left/log.tsv` is written yet; the logging section describes the planned format.

## Levels

- refuse: when built, stops the work, no override.
- warn: when built, blocks until the finding is fixed or an override names the id and a written reason. The reviewer marks each override agreed or disagreed.
- guide: guidance only. Use the id to name the check a review miss should have hit.

A check moves up only after per-batch counts. A check with too few fires stays where it is.

## Check registry

| Id | Level | Claim | Builder action on a hit |
|---|---|---|---|
| `sl-prod-channel-fallback` | warn | An added line in `packages/**/src` or `scripts/` assigns `1511673764574793798` or another live channel id. | Fail closed on a missing lookup. Remove the constant. |
| `sl-undo-before-refusal` | warn | A commit adds `markPaneClosed` or a closed `metaSet` inside a `beforeClose` or `closeIfIdle` callback with no undo. | Return an undo on refusal, or move the write after the close. |
| `sl-state-guard-identity` | warn | A commit adds a state-file unlink guarded only by a directory basename such as `pr-watch`. | Match the script name and owner, not the folder. |
| `sl-tool-receipt-readback` | warn | A commit adds `setActiveTools` or `tools.active.set` without reading the applied set (`tools.list` or `Q20`). | Read the applied tools and refuse on a mismatch. |
| `sl-prod-channel-mention` | guide | Any added mention of a live channel id in docs or feature files. | Do not encode production ids in specs. |
| `sl-expect-swap` | guide | A semantic change to an existing `expect(...)` on a test file from upstream. | Keep a case for the old input and the old result. |
| `sl-keep-old-case` | guide | Same action as `sl-expect-swap`, stated for the builder. | When an expectation changes, retain the old-input case unless the spec changes that input's result. |
| `sl-refuse-to-overwrite` | guide | A refusal is replaced with an overwrite or discard. | Keep the refusal failing test, or name the contract change in the spec. |
| `sl-vary-paths` | guide | Only one caller or success path was tested. | Test every caller, entry point, close or update path, and platform. A scripted double for the helper does not count. |
| `sl-vary-format` | guide | Only one form was parsed or matched. | Vary whitespace, bracket form, encoding, split values, and values past every cap. |
| `sl-vary-membership` | guide | A predicate keys on a field whose default matches unrelated inputs. | Use an explicit flag. Test a default-only member and one that sets the field. |
| `sl-fail-closed-bound` | guide | A cap, symlink, or unreadable walk warns and accepts. | Refuse the item. An exemption runs only on the exempt class. |
| `sl-session-must-not-act` | guide | A prompt forbids edits, or the rule says a session takes no action. | Test unchanged HEAD and status, not the note text. |
| `sl-bind-identity` | guide | Proof of a survivor does not exclude the object being deleted, or does not bind the path to the expected repo. | Prove the survivor is distinct and bound before deleting metadata. |
| `sl-class-not-instance` | guide | One instance of a counterexample was fixed. | Add the other values of the dimension that the counterexample varied. |

## Planned logging

When checks are built, each check result is planned as one line in `.gjc/shift-left/log.tsv`, tab separated:

```
utc_iso	batch	item	check_id	result	detail
```

- `batch`: lane branch and head, or `dev` head.
- `item`: file:line, or commit hash.
- `result`: `fire`, `pass`, `override`, or `reviewer-miss`.
- `detail`: short text, no credentials, no message bodies.

An override line names a warn-level id in `check_id` and carries the written reason in `detail`. A review record lists each miss with its cause class and the check id that should have caught it, or `none`, and gives agreed or disagreed for every override in the batch.

Once a log exists, this command summarizes it:

```sh
python3 -c 'import collections,csv,sys
d=collections.defaultdict(lambda:[0,0,0])
for r in csv.reader(open(".gjc/shift-left/log.tsv"),delimiter="\t"):
    if not r or r[0].startswith("utc_iso"): continue
    if len(r)<5: continue
    k=r[3]; d[k][0 if r[4]=="fire" else 1 if r[4]=="override" else 2]+=1
for k,(f,o,p) in sorted(d.items()):
    print(f"{k}\tfires={f}\toverrides={o}\tpasses={p}")'
```

A check with too few fires stays where it is. A guide entry with two or more reviewer misses becomes a candidate for a coded warning, subject to a fires and false-alarm count over the next batch.
