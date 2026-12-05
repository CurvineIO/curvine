--------------------------- MODULE SnapshotRedirect ---------------------------
(***************************************************************************)
(* Which snapshot the leader ships to a far-behind follower.               *)
(*                                                                         *)
(* RocksLogStorage::entries() decides, under the storage lock, to send the *)
(* latest snapshot instead of the log when that snapshot is owned by the   *)
(* leader and its UFS replay watermark reaches its index. It answers       *)
(* `Compacted`, and raft-rs then calls Storage::snapshot(), which takes    *)
(* the lock again and ships whatever SNAP_KEY holds at that moment.        *)
(* create_snapshot() writes SNAP_KEY from other threads (the local         *)
(* checkpoint job and follower ReportSnapshot), so it can change between   *)
(* the two lock acquisitions.                                              *)
(*                                                                         *)
(* A follower that installs a snapshot keeps its log only above the        *)
(* snapshot index, and the checkpoint carries state only up to the         *)
(* snapshot's `ufs` watermark. If `ufs < index`, the entries in between    *)
(* exist nowhere on that member, and UFS replay stalls once it is leader.  *)
(* It downloads the checkpoint from the snapshot's owner, so a snapshot    *)
(* owned by another node depends on that node being up.                    *)
(*                                                                         *)
(* Constants:                                                              *)
(*   RecheckAtSend    snapshot() re-applies the redirect predicate to the  *)
(*                    record it reads (the fix) instead of shipping it.    *)
(*   CompactedPath    the follower also needs entries below the leader's   *)
(*                    first index, so raft-rs answers `Compacted` itself   *)
(*                    without calling Storage::entries() (pre-existing     *)
(*                    path, unchanged by the redirect).                    *)
(*                                                                         *)
(* Run (tla2tools.jar from github.com/tlaplus/tlaplus/releases):           *)
(*   java -cp tla2tools.jar pcal.trans SnapshotRedirect.tla                *)
(*   java -cp tla2tools.jar tlc2.TLC -config <cfg> SnapshotRedirect.tla    *)
(* SnapshotRedirect.cfg            fixed: all properties hold              *)
(* SnapshotRedirect_unfixed.cfg    RedirectShipsEligible is violated       *)
(* SnapshotRedirect_compacted.cfg  InstallLeavesNoReplayGap is violated by *)
(*                                 the pre-existing compacted path         *)
(***************************************************************************)
EXTENDS Naturals, TLC

CONSTANTS
    MaxIndex,       \* highest committed index a snapshot can describe
    MaxRegs,        \* snapshot registrations explored
    MaxDrops,       \* sends abandoned before snapshot() runs, explored
    Leader, Other,  \* the sending leader and another member
    RecheckAtSend,
    CompactedPath

NoSnap == [index |-> 0, owner |-> 0, ufs |-> 0, via |-> "none"]

\* The redirect predicate (RocksLogStorage::snapshot_instead_of_log). The
\* follower is empty and the threshold is 1, so any snapshot covers it.
Eligible(s) == s.index > 0 /\ s.owner = Leader /\ s.ufs >= s.index

(* --algorithm SnapshotRedirect
variables
    latest = NoSnap,    \* SNAP_KEY
    regs = 0,
    drops = 0,
    marker = NoSnap,    \* redirect validated by entries(), consumed by snapshot()
    shipped = NoSnap;   \* snapshot the follower received and installs

define
    \* Every snapshot shipped because of the redirect passes the predicate:
    \* the follower downloads from the leader and owes no UFS replay.
    RedirectShipsEligible ==
        shipped.via = "redirect" => Eligible(shipped)

    \* Whatever was shipped, the installing follower can replay UFS from its
    \* own checkpoint and log once it is promoted.
    InstallLeavesNoReplayGap ==
        shipped.index > 0 => shipped.ufs >= shipped.index

    Done == shipped /= NoSnap
end define;

\* create_snapshot(): the local checkpoint job or a follower's report. A
\* record at index i carries the UFS watermark at the time it was taken.
\* SNAP_KEY is not monotone: create_snapshot only refuses indexes below the
\* applied snapshot, not below the latest registered one.
fair process Registrar = "registrar"
begin
Register:
    while regs < MaxRegs do
        with i \in 1..MaxIndex, u \in 0..MaxIndex, o \in {Leader, Other} do
            if u <= i then
                latest := [index |-> i, owner |-> o, ufs |-> u, via |-> "none"];
            end if;
        end with;
        regs := regs + 1;
    end while;
end process;

\* The leader's raft thread: maybe_send_append -> prepare_send_snapshot.
fair process Sender = "sender"
begin
Append:
    while shipped = NoSnap do
        either
            \* Storage::entries(): one lock acquisition. It records the
            \* snapshot it validated, or clears a stale record.
            marker := IF Eligible(latest) THEN latest ELSE NoSnap;
            if Eligible(latest) then
                either
                    goto Snapshot;
                or
                    \* prepare_send_snapshot gives up before calling
                    \* snapshot() (follower not recently active); the
                    \* marker is left behind.
                    await drops < MaxDrops;
                    drops := drops + 1;
                end either;
            else
                \* Log catch-up from the leader's retained entries: the
                \* follower ends with the full log, nothing owed.
                shipped := [index |-> 0, owner |-> Leader, ufs |-> 0, via |-> "log"];
            end if;
        or
            await CompactedPath;
            \* raft_log.slice() answers Compacted before reaching
            \* Storage::entries(), so no redirect decision is made.
            goto Snapshot;
        end either;
    end while;
    goto Finish;
Snapshot:
    \* Storage::snapshot(): a second lock acquisition.
    if RecheckAtSend /\ marker /= NoSnap
       /\ ~(Eligible(latest) /\ latest.index >= marker.index) then
        \* SnapshotTemporarilyUnavailable: raft-rs keeps the progress
        \* replicating and decides again on the next append.
        marker := NoSnap;
    elsif latest = NoSnap then
        marker := NoSnap;
    else
        shipped := [latest EXCEPT !.via = IF marker /= NoSnap
                                          THEN "redirect" ELSE "compacted"];
        marker := NoSnap;
    end if;
    goto Append;
Finish:
    skip;
end process;
end algorithm; *)
\* BEGIN TRANSLATION
VARIABLES pc, latest, regs, drops, marker, shipped

(* define statement *)
RedirectShipsEligible ==
    shipped.via = "redirect" => Eligible(shipped)



InstallLeavesNoReplayGap ==
    shipped.index > 0 => shipped.ufs >= shipped.index

Done == shipped /= NoSnap


vars == << pc, latest, regs, drops, marker, shipped >>

ProcSet == {"registrar"} \cup {"sender"}

Init == (* Global variables *)
        /\ latest = NoSnap
        /\ regs = 0
        /\ drops = 0
        /\ marker = NoSnap
        /\ shipped = NoSnap
        /\ pc = [self \in ProcSet |-> CASE self = "registrar" -> "Register"
                                        [] self = "sender" -> "Append"]

Register == /\ pc["registrar"] = "Register"
            /\ IF regs < MaxRegs
                  THEN /\ \E i \in 1..MaxIndex:
                            \E u \in 0..MaxIndex:
                              \E o \in {Leader, Other}:
                                IF u <= i
                                   THEN /\ latest' = [index |-> i, owner |-> o, ufs |-> u, via |-> "none"]
                                   ELSE /\ TRUE
                                        /\ UNCHANGED latest
                       /\ regs' = regs + 1
                       /\ pc' = [pc EXCEPT !["registrar"] = "Register"]
                  ELSE /\ pc' = [pc EXCEPT !["registrar"] = "Done"]
                       /\ UNCHANGED << latest, regs >>
            /\ UNCHANGED << drops, marker, shipped >>

Registrar == Register

Append == /\ pc["sender"] = "Append"
          /\ IF shipped = NoSnap
                THEN /\ \/ /\ marker' = IF Eligible(latest) THEN latest ELSE NoSnap
                           /\ IF Eligible(latest)
                                 THEN /\ \/ /\ pc' = [pc EXCEPT !["sender"] = "Snapshot"]
                                            /\ drops' = drops
                                         \/ /\ drops < MaxDrops
                                            /\ drops' = drops + 1
                                            /\ pc' = [pc EXCEPT !["sender"] = "Append"]
                                      /\ UNCHANGED shipped
                                 ELSE /\ shipped' = [index |-> 0, owner |-> Leader, ufs |-> 0, via |-> "log"]
                                      /\ pc' = [pc EXCEPT !["sender"] = "Append"]
                                      /\ drops' = drops
                        \/ /\ CompactedPath
                           /\ pc' = [pc EXCEPT !["sender"] = "Snapshot"]
                           /\ UNCHANGED <<drops, marker, shipped>>
                ELSE /\ pc' = [pc EXCEPT !["sender"] = "Finish"]
                     /\ UNCHANGED << drops, marker, shipped >>
          /\ UNCHANGED << latest, regs >>

Snapshot == /\ pc["sender"] = "Snapshot"
            /\ IF RecheckAtSend /\ marker /= NoSnap
                  /\ ~(Eligible(latest) /\ latest.index >= marker.index)
                  THEN /\ marker' = NoSnap
                       /\ UNCHANGED shipped
                  ELSE /\ IF latest = NoSnap
                             THEN /\ marker' = NoSnap
                                  /\ UNCHANGED shipped
                             ELSE /\ shipped' = [latest EXCEPT !.via = IF marker /= NoSnap
                                                                       THEN "redirect" ELSE "compacted"]
                                  /\ marker' = NoSnap
            /\ pc' = [pc EXCEPT !["sender"] = "Append"]
            /\ UNCHANGED << latest, regs, drops >>

Finish == /\ pc["sender"] = "Finish"
          /\ TRUE
          /\ pc' = [pc EXCEPT !["sender"] = "Done"]
          /\ UNCHANGED << latest, regs, drops, marker, shipped >>

Sender == Append \/ Snapshot \/ Finish

(* Allow infinite stuttering to prevent deadlock on termination. *)
Terminating == /\ \A self \in ProcSet: pc[self] = "Done"
               /\ UNCHANGED vars

Next == Registrar \/ Sender
           \/ Terminating

Spec == /\ Init /\ [][Next]_vars
        /\ WF_vars(Registrar)
        /\ WF_vars(Sender)

Termination == <>(\A self \in ProcSet: pc[self] = "Done")

\* END TRANSLATION

\* The follower always ends up caught up, by log or by snapshot.
EventuallyDone == <>Done

=============================================================================
