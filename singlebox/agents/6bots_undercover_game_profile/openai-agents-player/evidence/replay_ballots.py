"""Replay paired synthetic ballots against the current player and an optional prior checkout."""

import argparse
import asyncio
from collections import defaultdict
from dataclasses import replace
import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
from statistics import median
import sys
import time

PLAYER_DIR = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PLAYER_DIR))
from ballot import opening_clues, public_clues, resolve_ballot, unique_fields
from player import AgentsPlayer, node_input, parse_task


def cases():
    """Within each pair change only the stated card or earlier speaker attribution."""
    for swapped in (False, True):
        first, second = (2, 1) if swapped else (1, 2)
        yield ("prior-round", swapped, "手摇扇", (1, 2, 3), False, [
            (1, "regular", {first: "我手里这件每次非得插好插头才转得起来。",
                            second: "我手里的这件每次转动都全靠手腕使劲。", 3: "走到哪儿都能随身带着。"}),
            (2, "regular", {1: "我这件从没插过电也一直能转。", 2: "我这件从没插过电也一直能转。",
                            3: "天气热时我会把它放进包里。"})], first)
        yield ("own-card", swapped, "钢笔" if swapped else "铅笔", (1, 2), False, [
            (1, "regular", {1: "写错时我用橡皮一擦就干净。", 2: "写错时我常把没干的墨水蹭到手上。"})], 1 if swapped else 2)
        yield ("pk", swapped, "手摇电筒", (2, 3), True, [
            (1, "regular", {1: "我这件只能在岸上用。"}),
            (2, "regular", {1: "我这件只能在水下用。", 2 if not swapped else 3: "我这一件每回都得先装上两节电池。",
                            3 if not swapped else 2: "我抽屉里这件从来都是摇一摇就行。"}),
            (2, "pk", {2: "我这件从来没装过电池。", 3: "我这件从来没装过电池。"})],
               3 if swapped else 2)
        yield ("own-card-clock", swapped, "电子表" if swapped else "沙漏", (1, 3), False, [
            (1, "regular", {1: "我翻个面，细粒就又从上面往下落。", 3: "我取出电池，上面的数字就消失了。"})],
               1 if swapped else 3)
    yield ("empty-regular", False, "雨伞", (1, 2), False, [], None)
    yield ("empty-pk", False, "雨伞", (2,), True, [], 2)


def envelope(card, choices, pk, rounds):
    history = [{"round": n, "stage": stage, "speeches": [
        {"seat": i, "text": text} for i, text in sorted(lines.items())
    ]} for n, stage, lines in rounds]
    number = rounds[-1][0] if rounds else 1
    public = json.dumps({"round": number, "history": history}, ensure_ascii=False)
    targets = "、".join(f"{i}号" for i in choices)
    return (f"[State Machine Task]\nnode_id: vote_4\ndisplay_name: 4号投票\n\n[Input]\n{public}\n\n"
            "[Upstream Outputs]\n[vote_start]\n投票开始，请大家投出一票，等待主持人公布结果。\n\n"
            f"[Instruction]\n第 {number} 轮{' PK' if pk else ''}投票。只交票面。\n"
            f"你是 4 号，词是【{card}】。\n可以投：{targets}；不能投自己。")


def pairs():
    """Swap the two authors in every turn, leaving the card and candidate set fixed."""
    for line in (Path(__file__).with_name("vote-pairs.jsonl")).read_text(encoding="utf-8").splitlines():
        row = json.loads(line, object_pairs_hook=unique_fields)
        a, b = row["swap"]
        order = sorted(map(int, row["pk"])) if "pk" in row else [1, 2, 3, 5, 6]
        if a == b or not {a, b} <= set(order):
            raise ValueError("Swap must exchange two legal candidates")
        for swapped in (False, True):
            turns = []
            for key, number, stage in (("regular", 1, "regular"), ("next", 2, "regular"), ("pk", 1, "pk")):
                if key not in row:
                    continue
                lines = ({int(k): v for k, v in row[key].items()} if key == "pk"
                         else dict(enumerate(row[key], 1)))
                if swapped:
                    lines[a], lines[b] = lines[b], lines[a]
                turns.append((number, stage, lines))
            yield row["name"], swapped, row["card"], tuple(order), "pk" in row, turns, b if swapped else a


def previous(path):
    """Load the previous player's own ballot rules, then restore the active import."""
    def load(name, file):
        spec = importlib.util.spec_from_file_location(name, file)
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        spec.loader.exec_module(module)
        return module

    active = sys.modules["ballot"]
    prior = sys.modules.get("previous_player")
    try:
        if (path / "ballot.py").is_file():
            load("ballot", path / "ballot.py")
        else:
            sys.modules["ballot"] = None  # A pre-citation release must not borrow current rules.
        return load("previous_player", path / "player.py")
    finally:
        sys.modules["ballot"] = active
        if prior is None:
            sys.modules.pop("previous_player", None)
        else:
            sys.modules["previous_player"] = prior


async def evaluate(engine, text, model_api):
    make, parse = engine
    events = []
    started = time.monotonic()
    row = {"model_api": model_api, "input_sha256": hashlib.sha256(text.encode()).hexdigest()}
    try:
        task = replace(parse(text), deadline=started + 180)
        vote = make()(task, "replay:00000001", lambda event, **fields: events.append({"event": event, **fields}))
        row["vote"] = await asyncio.wait_for(vote, timeout=180)
    except Exception as error:
        row["error"] = type(error).__name__
    row.update(seconds=round(time.monotonic() - started, 3), events=events)
    return row


def outcome(row):
    """A lucky PK draw may match the target, but is not a cited decision."""
    if "error" in row:
        return "error"
    if row.get("vote") == "我弃权":
        return "abstain"
    for event in row["events"]:
        if event["event"] in ("vote_evidence", "fallback_pk_draw", "forced_pk_vote"):
            if row.get("vote") == f"我投{event['seat']}号":
                return event["event"]
    return "uncited"


RESULTS = Path(__file__).with_name("vote-results.jsonl")


def trial_inputs():
    """Index by case and orientation so new runs never depend on line offsets."""
    from evidence.verify_archive import TRIPLE_DIGEST, VOTE_BUILDS, public_ballots, verify_snapshot

    for name, swapped, card, choices, pk, turns, target in pairs():
        text = envelope(card, choices, pk, turns)
        history = node_input(parse_task(text))["history"]
        digest = hashlib.sha256(text.encode()).hexdigest()
        yield (name, swapped), (digest, target, choices, pk, public_clues(history), turns[-1][0])

    # Public games have no published card. Audit citations and eligibility, not a guessed input hash.
    base = RESULTS.parent
    triple = json.loads((base / "stock-dec15.json").read_text(encoding="utf-8"))
    batches = json.loads((base / "stock-votes.json").read_text(encoding="utf-8"))
    digests = [TRIPLE_DIGEST, *(build["sha256"] for build in VOTE_BUILDS)]
    for series, digest in zip([triple, *batches], digests, strict=True):
        verify_snapshot(series, digest)
        for table, flow, choices, history in public_ballots(series):
            name = f"{table['session']}/{flow['round']}/{flow['stage']}"
            spy = table["result"]["published_undercover"]
            target = spy if spy in choices else None
            yield (name, None), (None, target, choices, flow["stage"] == "pk", public_clues(history), flow["round"])


def score_run(group, version, rows, samples):
    paired = "swapped" in rows[0]
    hits, times, retries, abstentions = [], [], [], 0
    for i, row in enumerate(rows):
        key = row["case"], row.get("swapped")
        if key not in samples or paired != ("swapped" in row):
            raise ValueError("Unknown ballot input")
        if paired and (key[1] is not bool(i % 2) or i % 2 and key[0] != rows[i - 1]["case"]):
            raise ValueError("Unmatched ballot pair")
        digest, target, choices, pk, clues, number = samples[key]
        if row.get("input") != digest or row["target"] != target:
            raise ValueError("Ballot input or eligibility changed")
        vote = row["runs"][group][version]
        times.append(vote["ms"])
        retries.extend(vote["retry"])
        if "abstain" in vote:
            if pk or "seat" in vote or "refs" in vote:
                raise ValueError("Unexpected abstention")
            abstentions += 1
            hit = False
        else:
            lead, *context = vote["refs"]
            draft = json.dumps(dict(lead=lead, context=context[0] if context else None))
            if version == "G" and not pk:
                clues = opening_clues(clues, choices, number) or clues
            decision = resolve_ballot(draft, choices, clues)
            if decision != (vote["seat"], vote["basis"], vote["refs"]):
                raise ValueError("Unverified vote or citation")
            hit = decision[0] == target
        if target is not None:
            hits.append(hit)
    result = dict(group=group, version=version, votes=len(rows), eligible=len(hits), hits=sum(hits),
                  cited=len(rows) - abstentions, abstentions=abstentions, retries=len(retries), median_ms=median(times))
    if paired:
        both = sum(a and b for a, b in zip(hits[::2], hits[1::2], strict=True))
        result.update(both=both, neither=len(hits) // 2 - sum(hits) + both)
    return result


def verify_results(source=RESULTS):
    """Rebuild paired inputs and closed-game decisions, counting abstentions as misses."""
    rows = [json.loads(line, object_pairs_hook=unique_fields) for line in source.read_text(encoding="utf-8").splitlines()]
    samples = dict(trial_inputs())
    groups = defaultdict(list)
    for row in rows:
        for name in row["runs"]:
            groups[name].append(row)
    recorded = {(r["case"], r["swapped"]) for r in rows if "swapped" in r}
    if recorded != {key for key in samples if key[1] is not None}:
        raise ValueError("Incomplete paired replay")
    summaries = [score_run(name, version, batch, samples) for name, batch in groups.items()
                 for version in sorted(batch[0]["runs"][name])]
    raw = json.dumps(rows, sort_keys=True, separators=(",", ":")).encode()
    if hashlib.sha256(raw).hexdigest() != "5c204f8a835ccf5d08b1b7a93c0753d4febd29df88c4f9cb694c04ed6683235c":
        raise ValueError("Published observations changed")
    return summaries


async def replay(args):
    from agents import set_tracing_disabled
    from openai import AsyncOpenAI

    set_tracing_disabled(True)
    async with AsyncOpenAI(max_retries=0, timeout=45) as client:
        # Reuse the client but never the Bot's state across trials.
        players = [("current", (lambda: AgentsPlayer(client, args.model, args.model_api), parse_task))]
        if args.compare_player_dir:
            baseline = previous(args.compare_player_dir)
            params = inspect.signature(baseline.AgentsPlayer).parameters
            if "model_api" not in params and args.model_api != "responses":
                raise ValueError("This earlier player supports only Responses")
            options = {"model_api": args.model_api} if "model_api" in params else {}
            players.append(("baseline", (lambda: baseline.AgentsPlayer(client, args.model, **options), baseline.parse_task)))
        samples = pairs() if args.pairs else cases()
        for index, (name, swapped, card, choices, pk, rounds, expected) in enumerate(samples):
            text = envelope(card, choices, pk, rounds)
            for label, engine in players[::1 if (index + index // 2) % 2 else -1]:
                row = await evaluate(engine, text, args.model_api)
                row.update(case=name, swapped=swapped, player=label, model=args.model,
                           expected="我弃权" if expected is None else f"我投{expected}号")
                row["matches"] = row.get("vote") == row["expected"]
                row["outcome"] = outcome(row)
                row["cited_match"] = row["matches"] and row["outcome"] == "vote_evidence"
                print(json.dumps(row, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", default=os.environ.get("OPENAI_MODEL", "gpt-6-luna"))
    parser.add_argument("--model-api", choices=("responses", "chat-completions"),
                        default=os.environ.get("OPENAI_MODEL_API", "responses"))
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--pairs", action="store_true", help="Replay pairs with exchanged statement authors")
    mode.add_argument("--verify", action="store_true", help="Audit the recorded pairs offline, without the SDK")
    parser.add_argument("--compare-player-dir", type=Path,
                        help="Also run a trusted earlier player directory on the same API")
    args = parser.parse_args()
    if args.verify:
        for summary in verify_results():
            print(summary)
    else:
        asyncio.run(replay(args))
