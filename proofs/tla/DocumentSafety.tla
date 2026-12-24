---- MODULE DocumentSafety ----
\* lean: none
\* crates: defra-raft-core
\* models: CoordinationSM.documentGuard
EXTENDS Naturals

\* One document starts live at index 1 and is deleted at index 2.
\* A delayed create (expected 0) competes with an intentional recreation
\* (expected 2) after recovery. No request receipt is assumed to survive.
\* ReadIndexSafety supplies the quorum fence. A replica's independent
\* document projection may lag even after its state machine catches up.
CONSTANTS DropTombstone, ReadProjection
VARIABLES commit, applied, version, projected, snapshot, phase, staleCreate,
          fence, staleRead

vars == <<commit, applied, version, projected, snapshot, phase, staleCreate,
          fence, staleRead>>

Init ==
  /\ commit = 1 /\ applied = 1 /\ version = 1 /\ projected = 1
  /\ snapshot = 0 /\ phase = "running"
  /\ staleCreate = FALSE /\ fence = 0 /\ staleRead = FALSE

CommitDelete ==
  /\ commit = 1 /\ commit' = 2
  /\ UNCHANGED <<applied, version, projected, snapshot, phase, staleCreate, fence, staleRead>>

ApplyDelete ==
  /\ phase = "running" /\ commit = 2 /\ applied = 1
  /\ applied' = 2 /\ version' = 2
  /\ UNCHANGED <<commit, projected, snapshot, phase, staleCreate, fence, staleRead>>

SnapshotAndCrash ==
  /\ phase = "running" /\ applied = 2
  /\ snapshot' = IF DropTombstone THEN 0 ELSE version
  /\ phase' = "down" /\ fence' = 0 /\ applied' = 0 /\ version' = 0
  /\ UNCHANGED <<commit, projected, staleCreate, staleRead>>

Restore ==
  /\ phase = "down"
  /\ phase' = "restored" /\ applied' = 2 /\ version' = snapshot
  /\ UNCHANGED <<commit, projected, snapshot, staleCreate, fence, staleRead>>

Put(expected) ==
  /\ phase = "restored" /\ commit < 4
  /\ commit' = commit + 1 /\ applied' = commit'
  /\ version' = IF expected = version THEN commit' ELSE version
  /\ staleCreate' = (staleCreate \/ (expected = 0 /\ expected = version))
  /\ UNCHANGED <<projected, snapshot, phase, fence, staleRead>>

Project ==
  /\ phase # "down" /\ projected' = version
  /\ UNCHANGED <<commit, applied, version, snapshot, phase, staleCreate, fence, staleRead>>

\* Capture the committed prefix. A rejected put advances the log without
\* changing the document, so the fence applies to applied, not version.
ReadIndex ==
  /\ phase # "down" /\ fence = 0
  /\ fence' = commit
  /\ UNCHANGED <<commit, applied, version, projected, snapshot, phase, staleCreate, staleRead>>

Serve ==
  /\ fence > 0 /\ applied >= fence
  /\ LET answer == IF ReadProjection THEN projected ELSE version
     IN staleRead' = (staleRead \/ (fence >= 2 /\ answer < 2))
  /\ fence' = 0
  /\ UNCHANGED <<commit, applied, version, projected, snapshot, phase, staleCreate>>

Next == CommitDelete \/ ApplyDelete \/ SnapshotAndCrash \/ Restore \/
        Put(0) \/ Put(2) \/ Project \/ ReadIndex \/ Serve
Spec == Init /\ [][Next]_vars

NoStaleCreate == ~staleCreate
NoPreDeleteReply == ~staleRead
====
