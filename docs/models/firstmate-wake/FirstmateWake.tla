---------------------------- MODULE FirstmateWake ----------------------------
\* One FirstMate lane: its attempt settles, and may then wait for PR checks.
\* Each terminal event (the attempt outcome "A", the checks outcome "C") is
\* written in one transaction: the pointer to the pane's inbox and a copy to
\* the first mate's inbox, both keyed by a message id fixed by the event.
\* The gateway can crash at any point; a crash loses only in-memory work.
\* After a restart, recovery may run a settlement again (a replay).
EXTENDS Naturals, FiniteSets

CONSTANT MaxInflight

VARIABLES
    worker,      \* "running" | "finished": the lane's turn, outside the gateway
    checks,      \* "none" | "pending" | "finished": the PR checks, outside the gateway
    job,         \* durable: "open" | "awaitingChecks" | "done"
    settled,     \* durable: set of terminal events already settled
    pane,        \* durable: bag of pointer rows in the pane inbox, event -> count
    firstmate,   \* durable: bag of copy rows in the first mate inbox, event -> count
    gateway,     \* "up" | "down"
    inflight     \* in memory: bag of settlements started but not committed, event -> count

vars == <<worker, checks, job, settled, pane, firstmate, gateway, inflight>>
Events == {"A", "C"}

Init ==
    /\ worker = "running"
    /\ checks = "none"
    /\ job = "open"
    /\ settled = {}
    /\ pane = [e \in Events |-> 0]
    /\ firstmate = [e \in Events |-> 0]
    /\ gateway = "up"
    /\ inflight = [e \in Events |-> 0]

\* The inbox insert is ON CONFLICT(message_id) DO NOTHING, and the id is fixed by the event.
Insert(bag, e) == [bag EXCEPT ![e] = IF bag[e] > 0 THEN bag[e] ELSE bag[e] + 1]

WorkerFinishes ==
    /\ worker = "running"
    /\ worker' = "finished"
    /\ UNCHANGED <<checks, job, settled, pane, firstmate, gateway, inflight>>

ChecksFinish ==
    /\ checks = "pending"
    /\ checks' = "finished"
    /\ UNCHANGED <<worker, job, settled, pane, firstmate, gateway, inflight>>

\* The gateway sees an ended event and starts settling it; recovery after a restart
\* and a second observer can start the same settlement again (a replay).
Observe(e) ==
    /\ gateway = "up"
    /\ inflight[e] < MaxInflight
    /\ IF e = "A" THEN worker = "finished" ELSE checks = "finished"
    /\ inflight' = [inflight EXCEPT ![e] = @ + 1]
    /\ UNCHANGED <<worker, checks, job, settled, pane, firstmate, gateway>>

\* One transaction. The attempt settlement checks settledAt and the row version;
\* the checks settlement runs under the lane lock only while the job awaits checks.
Commit(e) ==
    /\ gateway = "up"
    /\ inflight[e] > 0
    /\ inflight' = [inflight EXCEPT ![e] = @ - 1]
    /\ IF (e = "A" /\ job = "open") \/ (e = "C" /\ job = "awaitingChecks")
         THEN /\ settled' = settled \cup {e}
              /\ pane' = Insert(pane, e)
              /\ firstmate' = Insert(firstmate, e)
              /\ IF e = "A"
                   THEN \E next \in {"awaitingChecks", "done"} :
                          /\ job' = next
                          /\ checks' = IF next = "awaitingChecks" THEN "pending" ELSE checks
                   ELSE /\ job' = "done"
                        /\ UNCHANGED checks
         ELSE UNCHANGED <<settled, pane, firstmate, job, checks>>
    /\ UNCHANGED <<worker, gateway>>

Crash ==
    /\ gateway = "up"
    /\ gateway' = "down"
    /\ inflight' = [e \in Events |-> 0]
    /\ UNCHANGED <<worker, checks, job, settled, pane, firstmate>>

Restart ==
    /\ gateway = "down"
    /\ gateway' = "up"
    /\ UNCHANGED <<worker, checks, job, settled, pane, firstmate, inflight>>

Done ==
    /\ job = "done"
    /\ inflight = [e \in Events |-> 0]
    /\ UNCHANGED vars

Next ==
    \/ WorkerFinishes
    \/ ChecksFinish
    \/ \E e \in Events : Observe(e)
    \/ \E e \in Events : Commit(e)
    \/ Crash
    \/ Restart
    \/ Done

Spec == Init /\ [][Next]_vars

\* The first mate gets exactly one copy of each terminal event that settled.
ExactlyOneCopy == \A e \in settled : firstmate[e] = 1

\* No copy reaches the first mate for an event that has not settled.
NoCopyWithoutSettle == \A e \in Events : firstmate[e] > 0 => e \in settled

\* The pane's pointer and the first mate's copy are written together.
CopyBesidePointer == \A e \in Events : firstmate[e] = pane[e]

TypeOK ==
    /\ worker \in {"running", "finished"}
    /\ checks \in {"none", "pending", "finished"}
    /\ job \in {"open", "awaitingChecks", "done"}
    /\ settled \subseteq Events
    /\ gateway \in {"up", "down"}
=============================================================================
