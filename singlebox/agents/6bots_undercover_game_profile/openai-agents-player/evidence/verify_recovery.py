"""Reconcile offline observations of one-node BCS runs. Never contact a live Bot."""
import hashlib
import json
from pathlib import Path
import re


TRIAL = "9842616df4926c7b56a95d7c323f9dd7b1e710d7"
CACHE_FIX = "db2c2f604cb268e3b8b36db41d1c78e31e124f6d"
SOURCE = Path(__file__).with_name("recovery.jsonl")
# Captures fields (e.g. exact timings and redacted targets) which cannot be
# derived from event order. This detects edits, not the origin of the data.
OBSERVED = "774c517fd14435ebc7af8efd49dfad2482be78c708b5790fb41671ab3f2725bd"


def check(row):
    """Check one ordered exchange, including the failed single-attempt run."""
    sid, rid = row["session"], row["run"]

    def require(ok, field):
        if not ok:
            raise ValueError(f"{sid}: inconsistent {field}")

    require(re.fullmatch("[a-f0-9]{8}", sid) and re.fullmatch("sm-[0-9a-f-]{36}", rid), "session/run")
    real = row["version"] == TRIAL
    kind, mode, attempts = row["kind"], row["mode"], row["max_attempts"]
    limit = 30000 if real else 6000
    require(type(attempts) is int and attempts in (1, 2) and row["timeout_ms"] == limit, "budget")
    if real:
        require(row["model"] == "Spark-X2.6" and mode == "inflight" and attempts == 2
                and kind in ("speak", "vote"), "live setup")
    else:
        require(row["version"] == CACHE_FIX and row["model"] == "fixture" and kind == "vote"
                and (mode, attempts) in (("control", 1), ("inflight", 1), ("inflight", 2), ("held", 2)),
                "fixture setup")
    retry, held = attempts == 2, mode == "held"
    success = retry or mode == "control"
    names = ["connected", "dispatch", "ack"]
    audit = ["connected", "accepted"]
    if mode != "control":
        if held:
            names.append("worker_final")
            audit += ["vote_evidence", "final"]
        else:
            if real:
                names.append("model_request_sent")
            audit.append("interrupted")
        names += ["disconnect", "connected"]
        audit += ["reconnect", "connected"]
    if retry:
        names += ["dispatch"] + (["release_old", "read_before_new"] if held else []) + ["ack"]
        audit.append("accepted")
    if success:
        names += ["worker_final", "manager"]
        audit += (["vote_evidence"] if kind == "vote" else []) + ["final"]
    events = row["events"]
    require([item["event"] for item in events] == names and row["audit"] == audit, "event order")
    times = [item["ms"] for item in events]
    require(all(type(t) is int and t >= 0 for t in times) and sorted(times) == times, "clock")
    first = f"smnode-{rid}-{kind}_4-0"
    last = first[:-1] + str(attempts - 1)
    delivery = first
    serial = dispatched = 0
    for event in events:
        name = event["event"]
        if name == "connected":
            serial += 1
            require(event["connection"] == serial, "connection")
        if name == "dispatch":
            delivery = first if serial == 1 else last
            dispatched = event["ms"]
            require(event["budget"] == limit, "dispatch timeout")
        if name == "worker_final":
            require(0 < event["ms"] - dispatched <= limit, "final outside attempt budget")
        if name in ("dispatch", "ack", "worker_final", "release_old", "read_before_new"):
            require(event["delivery"] == (first if name == "release_old" else delivery), "attempt identity")
        if name == "read_before_new":
            require(event["ms"] - times[names.index("release_old")] >= 250, "early observation")
            require(event["empty"] is True and event["status"] == "running" and event["attempt"] == 1,
                    "stale artifact")
    expected = "completed" if success else "failed"
    require(row["status"] == row["graph"] == row["reread_graph"] == expected and row["reread"] is True
            and row["delivery"] == last and type(row["attempt"]) is int and row["attempt"] == attempts - 1,
            "BCS result on reread")
    require(type(row["model_calls"]) is int and row["model_calls"] == attempts, "model calls")
    if not success:
        require(row["artifact"] is None and row["target"] is None, "late result after timeout")
        return None
    final, manager = events[-2:]
    require(manager["scope"] is True and manager["method"] == "chat.send", "manager receipt")
    if real:
        require(manager["matched"] is True and row["matches"] is True and row["valid"] is True
                and type(row["chars"]) is int and row["chars"] == final["length"], "result agreement")
        if kind == "speak":
            require(0 < row["chars"] <= 25 and row["target"] is None, "speech")
        else:
            require(row["chars"] == 4 and type(row["target"]) is int and row["target"] in (1, 2), "vote")
    else:
        ballot = f"我投{attempts}号"
        require(row["artifact"] == final["ballot"] == ballot and manager["ballots"] == [ballot]
                and type(row["target"]) is int and row["target"] == attempts, "accepted ballot")
        if held:
            require(events[3]["ballot"] == "我投1号", "original ballot")
    if retry:
        dropped = times[names.index("disconnect")]
        return times[names.index("connected", 1)] - dropped, times[-1] - dropped
    return None


def verify(rows):
    plan = [(TRIAL, kind, "inflight", 2) for kind in ("speak", "vote")] * 5
    plan += [(CACHE_FIX, "vote", mode, n) for mode, n in
             [("control", 1), ("inflight", 1), ("inflight", 2)] + [("held", 2)] * 5]
    if ([(r["version"], r["kind"], r["mode"], r["max_attempts"]) for r in rows] != plan
            or any(len({r[field] for r in rows}) != len(plan) for field in ("session", "run"))):
        raise ValueError("Missing, reordered or repeated recovery trial")
    measurements = [check(row) for row in rows]
    data = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(data).hexdigest() != OBSERVED:
        raise ValueError("Published recovery observations changed")
    for kind in ("speak", "vote"):
        sample = [m for row, m in zip(rows, measurements) if row["version"] == TRIAL and row["kind"] == kind]
        links, receipts = zip(*sample)
        print(f"{TRIAL[:8]} {kind} {len(sample)}/5 | disconnect to reconnect {min(links)}-{max(links)} ms"
              f" | disconnect to manager {min(receipts)}-{max(receipts)} ms")
    print(f"{CACHE_FIX[:8]} fixture | control 1, failed without retry 1, retry 1, only new ballot received 5/5")


if __name__ == "__main__":
    verify([json.loads(line) for line in SOURCE.read_text(encoding="utf-8").splitlines()])
