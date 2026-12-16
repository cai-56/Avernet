"""The stock-game replay binds the SDK artifact and actual voting seats to an original BCS run."""
import copy
import json
from pathlib import Path
import runpy
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from evidence.verify_archive import REFEREE


class BallotReplayTest(unittest.TestCase):
    def test_standalone_replay_binds_the_history_even_when_citation_numbers_are_unchanged(self):
        from evidence.replay_ballots import RESULTS, verify_results
        read = Path.read_text

        def edited(path, **kwargs):
            text = read(path, **kwargs)
            if path.name != "stock-dec15.json":
                return text
            series = json.loads(text)
            series["tables"][0]["flows"][0]["public"]["4"] = "替换同一位作者的证词。"
            return json.dumps(series)

        with patch.object(Path, "read_text", edited), self.assertRaisesRegex(ValueError, "games changed"):
            verify_results(RESULTS)

    def test_opening_archive_cannot_use_a_players_own_quote_even_with_a_new_checksum(self):
        import hashlib
        from evidence.verify_archive import verify_citations
        path = Path(__file__).parent / "evidence" / "stock-votes.json"
        batches = json.loads(path.read_text(encoding="utf-8"))
        opening = next(b for b in batches if b["version"].startswith("789bef31"))
        opening["tables"][0]["flows"][1]["sdk"]["refs"][1] = "E1"
        raw = json.dumps(opening, sort_keys=True, separators=(",", ":")).encode()
        with self.assertRaisesRegex(ValueError, "vote_evidence_refs"):
            verify_citations(opening, hashlib.sha256(raw).hexdigest())

    def test_earlier_checkout_cannot_borrow_current_rules_or_replace_them_after_a_failure(self):
        from evidence.replay_ballots import previous
        active = sys.modules["ballot"]
        with TemporaryDirectory() as directory:
            src = Path(directory)
            (src / "player.py").write_text("import ballot\nrule = ballot.resolve_ballot\n", encoding="utf-8")
            with self.assertRaises(ImportError):
                previous(src)
            self.assertIs(sys.modules["ballot"], active)
            (src / "ballot.py").write_text("resolve_ballot = 'old'\n", encoding="utf-8")
            self.assertEqual(previous(src).rule, "old")
            self.assertIs(sys.modules["ballot"], active)

    def test_lucky_draw_and_forced_pk_are_not_cited_hits(self):
        from evidence.replay_ballots import outcome
        for choice in ("fallback_pk_draw", "forced_pk_vote", "vote_evidence"):
            row = dict(vote="我投2号", events=[dict(event=choice, seat=2)])
            self.assertEqual(outcome(row), choice)
            self.assertEqual(outcome(dict(row, vote="我投1号")), "uncited")
        self.assertEqual(outcome(dict(vote="我弃权")), "abstain")
        self.assertEqual(outcome(dict(error="TimeoutError")), "error")

    def test_independent_pairs_require_both_attributions_and_the_recorded_decision(self):
        from evidence.replay_ballots import RESULTS, verify_results
        report = verify_results()
        totals = [r for r in report if r["group"] == "independent"]
        self.assertEqual([(r["hits"], r["both"]) for r in totals], [(6, 1), (9, 4), (6, 2)])
        other = [r for r in report if r["group"] == "second"]
        self.assertEqual([(r["hits"], r["abstentions"]) for r in other], [(7, 1), (5, 0), (4, 0)])
        self.assertEqual([a["neither"] + b["neither"] for a, b in zip(totals, other)][:2], [3, 6])
        rows = [json.loads(line) for line in RESULTS.read_text(encoding="utf-8").splitlines()]
        with TemporaryDirectory() as directory:
            path = Path(directory) / "edited.jsonl"
            duplicate = RESULTS.read_text(encoding="utf-8").replace('"seat":5', '"seat":4,"seat":5', 1)
            path.write_text(duplicate, encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "vote_evidence_json"):
                verify_results(path)
            vote = rows[0]["runs"]["development"]["D"]
            for obj, key, value in ((rows[0], "swapped", True), (rows[0], "target", 1),
                                    (rows[0], "input", "0" * 64),
                                    (vote, "seat", 4), (vote, "refs", ["E404"]), (vote, "ms", 1)):
                old, obj[key] = obj[key], value
                path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
                with self.subTest(key=key), self.assertRaises(ValueError):
                    verify_results(path)
                obj[key] = old

    def test_closed_replays_keep_ineligible_votes_and_exclude_non_candidates_from_openings(self):
        from evidence.replay_ballots import RESULTS, verify_results
        stats = {(r["group"], r["version"]): r for r in verify_results()}
        self.assertEqual([(stats[g, "G"]["votes"], stats[g, "G"]["eligible"], stats[g, "G"]["hits"])
                          for g in ("past_1", "past_2", "later_1")], [(10, 7, 5), (10, 7, 3), (5, 2, 2)])
        rows = [json.loads(line) for line in RESULTS.read_text(encoding="utf-8").splitlines()]
        excluded = next(r for r in rows if "past_1" in r["runs"] and r["case"].endswith("/pk"))
        first = next(r for r in rows if r["case"] == "e74df414/1/regular")
        with TemporaryDirectory() as directory:
            path = Path(directory) / "edited.jsonl"
            for obj, key, value, error in ((excluded, "target", 2, "eligibility"),
                                           (first["runs"]["past_1"]["G"]["refs"], 1, "E2", "vote_evidence_refs")):
                old, obj[key] = obj[key], value
                path.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
                with self.assertRaisesRegex(ValueError, error):
                    verify_results(path)
                obj[key] = old


class StockReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.parse_vote = staticmethod(runpy.run_path(str(REFEREE))["parse_vote"])

    def test_disconnect_receipts_require_new_attempt_and_one_matching_manager_delivery(self):
        from evidence.verify_recovery import SOURCE, verify
        rows = [json.loads(line) for line in SOURCE.read_text(encoding="utf-8").splitlines()]
        verify(rows)
        real, vote, timeout, held = rows[0], rows[1], rows[11], rows[-1]
        first = real["events"][1]["delivery"]
        before = next(e for e in held["events"] if e["event"] == "read_before_new")
        for obj, field, value in (
            (real, "events", real["events"] + real["events"][-1:]),
            (real["events"][6], "delivery", first), (real["events"][7], "ms", 0),
            (real["events"][-1], "matched", False), (real, "reread_graph", "running"),
            (real, "events", [dict(event, ms=0) for event in real["events"]]),
            (real, "events", real["events"][:-2] + [dict(real["events"][-2], ms=80000),
                                                  dict(real["events"][-1], ms=81000)]),
            (vote, "target", True), (vote, "target", 1), (vote, "attempt", 0),
            (timeout, "artifact", "我投2号"),
            (held, "session", vote["session"]), (held["events"][-1], "ballots", ["我投1号", "我投2号"]),
            (before, "empty", False), (held["events"][3], "ballot", "我投2号"),
        ):
            old, obj[field] = obj[field], value
            with self.subTest(field=field), self.assertRaises(ValueError):
                verify(rows)
            obj[field] = old
        with self.assertRaises(ValueError):
            verify(rows[:11] + rows[12:])

    def test_stock_speeches_set_distinguishes_a_text_value_from_a_history_object(self):
        from contextlib import redirect_stdout
        from io import StringIO
        from tempfile import TemporaryDirectory
        from types import SimpleNamespace
        from unittest.mock import patch

        judge = runpy.run_path(str(REFEREE))
        line = "清晨赶路时偶尔会想到它。"
        state = {"session_id": "bcs_grp_test:archive", "phase": "SPEAK_RUNNING", "round": 1,
                 "words": {"civilian": "钢琴", "undercover": "古筝"},
                 "seats": [{"seat": 1, "display": "示例", "word": "钢琴", "kind": "bot"}],
                 "rounds": [{"order": [1], "renders": {"speak": 1}, "speeches": {}}]}
        with TemporaryDirectory() as temp, patch.dict("os.environ", BOT_DATA_DIR=temp):
            for value in ({"player": "1号 示例", "text": line}, line):
                judge["save_state"](state)
                args = SimpleNamespace(session=state["session_id"], round=1, stage="regular", attempt=1,
                                       json=json.dumps({"1": value}), flag=[])
                with redirect_stdout(StringIO()):
                    judge["cmd_speeches_set"](args)
                saved = judge["load_state"](args.session)["rounds"][0]["speeches"]["1"]
                self.assertEqual(saved["raw"], str(value))
                self.assertEqual(bool(saved["violation"]), isinstance(value, dict))

    def test_archive_replay_binds_same_seat_to_both_ends_and_keeps_failures(self):
        from evidence.verify_archive import verify
        data = json.loads((Path(__file__).parent / "evidence/stock-archive.json").read_text(encoding="utf-8"))
        first, wrapped = data["series"][0]["tables"][:2]
        totals = verify(data)
        self.assertGreaterEqual(totals[0]["wrapped"], 6)
        self.assertFalse(wrapped["sdk_strict"])
        speech, vote = first["flows"][:2]
        partial = data["series"][1]["tables"][0]
        for obj, key, value in ((wrapped, "sdk_strict", True), (first, "recovery", 1), (partial, "seat", 4),
                                (first["result"], "session_suffix", wrapped["session"]),
                                (vote, "stage", "pk"), (vote, "counts", {"1": 6}), (vote, "tie", True),
                                (vote, "order", [2, 4]), (vote, "parents_verified", [True, 2, 3, 4, 5, 6]),
                                (first, "actions", {}), (data["series"][0], "version", "0" * 40),
                                (speech, "changed", [False]), (first, "restored", "false"),
                                (speech["sdk"], "source_violation", -1), (speech["sdk"], "source_violation", True),
                                (wrapped["flows"][0]["lengths"], "6", [26, 48]), (vote, "eliminated", True),
                                (vote, "run", speech["run"]), (speech, "completed", 2),
                                (vote["sdk"], "events", ["accepted", "forced_pk_vote", "final"]),
                                (speech["lengths"], str(first["seat"]), [13, 46])):
            previous, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(data)
            obj[key] = previous

    def test_same_process_must_not_reuse_a_run_or_misattribute_a_ballot(self):
        from evidence.verify_archive import verify_continuous
        folder = Path(__file__).parent / "evidence"
        history = json.loads((folder / "stock-archive.json").read_text(encoding="utf-8"))
        series = json.loads((folder / "continuous-games.json").read_text(encoding="utf-8"))
        counts = verify_continuous(series, history)
        self.assertEqual((counts["finished"], counts["nodes"], counts["handoffs"]), (2, 43, 34))
        one, two = series["tables"]
        for obj, key, value in ((series, "deployments", 2), (two, "session", one["session"]),
                                (one["flows"][1], "violations", [one["seat"]]),
                                (one["flows"][0], "violations", [one["seat"]]),
                                (two, "start_ms", one["start_ms"]), (two, "sdk_strict", False),
                                (two["flows"][0], "run", one["flows"][0]["run"]),
                                (two["flows"][1]["sdk"], "ballot", one["flows"][1]["sdk"]["ballot"])):
            original, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_continuous(series, history)
            obj[key] = original

    def test_public_pk_rebuilds_digests_and_citations_from_prior_turns_only(self):
        from evidence.verify_archive import verify_triple
        folder = Path(__file__).parent / "evidence"
        series, history, pair = [json.loads((folder / name).read_text(encoding="utf-8"))
                                 for name in ("stock-dec15.json", "stock-archive.json", "continuous-games.json")]
        totals = verify_triple(series, history, pair)
        self.assertEqual((totals["public_turns"], totals["pk_speeches"], totals["pk_cited_votes"]), (67, 1, 1))
        last = series["tables"][-1]
        speech, pk = last["flows"][2:4]
        for obj, key, value in (
            (series, "tables", series["tables"][1:]), (series, "version", pair["version"]),
            (speech["public"], "4", speech["public"]["4"][::-1]),
            (speech, "run", pair["tables"][0]["flows"][0]["run"]),
            (pk["public"], "5", "我投1号"), (pk, "eliminated", 4), (pk, "sha256", ["0" * 64] * 2),
            (pk["sdk"], "refs", ["E4", "E11"]), (pk["sdk"], "refs", ["E5", "E8"]),
            (pk["sdk"], "basis", "comparison"), (pk["sdk"], "elapsed_ms", 0),
        ):
            previous, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_triple(series, history, pair)
            obj[key] = previous

    def test_every_voting_build_has_three_games_and_a_pinned_hint_mode(self):
        from evidence.verify_archive import VOTE_BUILDS, verify_vote_games
        path = Path(__file__).parent / "evidence" / "stock-votes.json"
        batches = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(len(batches), len(VOTE_BUILDS))
        for build in VOTE_BUILDS:
            self.assertEqual(len(set(build["sessions"])), 3)
        wrong = batches[0]["tables"][0]
        wrong["format_hints"] = []
        with self.assertRaisesRegex(ValueError, "missing handoff"):
            verify_vote_games(batches, [])

    def test_count_only_eligible_civilian_votes_and_keep_another_players_invalid_vote(self):
        from evidence.verify_archive import verify_vote_games
        path = Path(__file__).parent / "evidence" / "stock-votes.json"
        batches = json.loads(path.read_text(encoding="utf-8"))
        first, second, opening, *_ = verify_vote_games(batches, [])
        self.assertEqual((opening["eligible"], opening["hits"], opening["cited_hits"]), (3, 1, 1))
        self.assertEqual((first["eligible"], first["hits"], first["spy_votes"]), (2, 0, 2))
        self.assertEqual((second["eligible"], second["hits"], second["spy_votes"]), (2, 1, 3))
        self.assertEqual((second["public_turns"], second["natural_pk"], second["tied_pk"]), (56, 1, 1))
        tables = batches[1]["tables"]
        invalid = tables[0]["flows"][1]
        self.assertEqual(invalid["counted"]["6"], "invalid")
        for obj, key, value in ((invalid["counted"], "6", "abstain"),
                                (tables[1]["flows"][3]["sdk"], "refs", ["E1"]),
                                (tables[1]["result"], "published_undercover", 2)):
            old, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_vote_games(batches, [])
            obj[key] = old

    def test_completed_archives_cannot_be_excluded_by_changing_their_status(self):
        from evidence.verify_archive import verify
        data = json.loads((Path(__file__).parent / "evidence/stock-archive.json").read_text(encoding="utf-8"))
        for index in range(len(data["series"])):
            altered = copy.deepcopy(data)
            table = altered["series"][index]["tables"][-1]
            table.update(bcs="running", phase="SPEAK_RUNNING", result=None, sdk_strict=False)
            with self.subTest(index=index), self.assertRaises(ValueError):
                verify(altered)

    def test_finished_attachments_reconcile_both_rounds_with_the_known_workflows(self):
        from evidence.verify_archive import verify
        data = json.loads((Path(__file__).parent / "evidence/stock-archive.json").read_text(encoding="utf-8"))
        regular, pk = data["prior_pk"]["tallies"]
        partial = data["series"][1]["tables"][0]["attachment"]
        alternative = copy.deepcopy(data)
        different_pk = alternative["prior_pk"]["tallies"][1]
        different_pk["votes"]["3"] = 1
        different_pk["counts"] = {"1": 5, "6": 1}
        with self.assertRaises(ValueError):
            verify(alternative)
        for obj, key, bad in ((regular["votes"], "6", 3), (pk["votes"], "5", 6), (pk["counts"], "1", 3),
                              (data["prior_pk"], "undercover", 6), (data["prior_pk"], "sha256", "0" * 64),
                              (partial["tallies"][1]["votes"], "5", 2), (partial, "session", "222fddd0"),
                              (data["series"][0]["tables"][0]["result"], "published_undercover", 3)):
            previous, obj[key] = obj[key], bad
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify(data)
            obj[key] = previous

    def test_live_pk_retains_the_second_tie_and_the_unmatched_earlier_speech(self):
        from evidence.verify_archive import verify
        data = json.loads((Path(__file__).parent / "evidence/stock-archive.json").read_text(encoding="utf-8"))
        session = data["series"][1]["tables"][3]
        self.assertEqual((session["session"], session["seat"], session["sdk_strict"]), ("e2fe1208", 6, False))
        totals = verify(data)[1]
        self.assertEqual((totals["natural_pk"], totals["pk_votes"], totals["pk_speeches"]), (1, 1, 0))
        self.assertEqual((totals["changed"], totals["dropped_outer_bold"]), (1, 1))
        speech, vote, pk_speech, pk_vote, final_speech, final_vote = session["flows"][4:]
        self.assertEqual(vote["counts"], {"3": 2, "5": 2})
        self.assertEqual(pk_vote["counts"], vote["counts"])
        self.assertEqual(pk_vote["sdk"]["ballot"], "我投3号")
        for retain_citation in (False, True):
            altered = copy.deepcopy(data)
            sdk = altered["series"][1]["tables"][3]["flows"][7]["sdk"]
            sdk["events"][-2] = "fallback_pk_draw"
            if not retain_citation:
                del sdk["cited_seat"]
            with self.subTest(retain_citation=retain_citation), self.assertRaises(ValueError):
                verify(altered)
        for obj, field, value in ((speech, "dropped_outer_bold", [5]), (speech["lengths"], "6", [19, 16]),
                                  (vote, "tie", False), (pk_speech, "completed", 5), (pk_vote, "eliminated", 3),
                                  (pk_vote, "original", {**pk_vote["original"], "6": 5}),
                                  (final_speech, "stage", "pk"), (final_vote, "eliminated", None)):
            old, obj[field] = obj[field], value
            with self.subTest(field=field), self.assertRaises(ValueError):
                verify(data)
            obj[field] = old

    def test_pk_needs_positive_tied_original_votes_and_the_same_counted_leaders(self):
        from evidence.verify_archive import leaders
        seats = [1, 2, 3, 4, 5, 6]
        votes = dict(zip(map(str, seats), [2, 1, 2, 1, 1, 2]))
        self.assertEqual(leaders(votes, seats, seats, False), ([1, 2], {"1": 3, "2": 3}))
        self.assertEqual(leaders(dict.fromkeys(votes, "abstain"), seats, seats, False), ([], {}))
        self.assertEqual(leaders({**votes, "3": 1}, seats, seats, False)[0], [1])
        for bad in (3, 4, "abstain", True, 0, "1"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                leaders({**votes, "3": bad}, seats, [1, 2], True)
        with self.assertRaises(ValueError):
            leaders({"1": 2}, seats, seats, False)

    def test_recount_pk_requires_the_triggering_votes_and_an_actual_elimination(self):
        from evidence.verify_archive import replay
        data = json.loads((Path(__file__).parent / "evidence/stock-archive.json").read_text(encoding="utf-8"))
        trial = data["series"][0]["tables"][0]
        trial["revealed"] = {"undercover": [2], "max_rounds": 6}
        trial["result"].update(round=1, winner="civilian", published_undercover=2)
        speech, vote, second, last = trial["flows"]
        # Synthetic round. Seats 2 and 4 tie and speak. All six vote again.
        for old, source in ((second, speech), (last, vote)):
            clone = copy.deepcopy(source)
            clone.update(run=old["run"], time=old["time"], stage="pk")
            clone["sdk"]["delivery"] = clone["sdk"]["delivery"].replace(source["run"], old["run"])
            old.update(clone)
        second.update(nodes=["speak_2", "speak_4", "collect"], completed=3,
                      lengths={"2": [8, 8], "4": [9, 9]}, parents_verified=[2, 4], archive_verified=[2, 4])
        for row, choices in ((vote, [4, 4, 2, 2, 2, 4]), (last, [2, 4, 2, 2, 2, 2])):
            counts = {"2": choices.count(2), "4": choices.count(4)}
            ballots = dict(zip("123456", choices))
            row.update(counts=counts, original=ballots, counted=ballots, eliminated=2, tie=row is vote,
                       order=list(range(1, 7)) if row is vote else [2, 4])
            row["sdk"].update(ballot="我投2号", cited_seat=2)
        last["sdk"]["events"] = ["accepted", "forced_pk_vote", "final"]
        del last["sdk"]["cited_seat"]

        def check():
            return replay(trial, set(), self.parse_vote)

        self.assertEqual(check()["natural_pk"], 1)
        self.assertEqual(check()["pk_speeches"], 1)
        self.assertEqual(check()["forced_pk_vote"], 1)
        for obj, field, value in ((vote, "eliminated", 1), (trial["result"], "winner", "undercover"),
                                  (trial["revealed"], "undercover", [3]), (second, "completed", 7),
                                  (last, "order", [2, 3]), (last["sdk"], "ballot", "我弃权"), (last["sdk"], "ballot", "我投4号"),
                                  (last["sdk"], "events", ["accepted", "fallback_pk_draw", "final"]),
                                  (trial, "sdk_strict", 5)):
            original, obj[field] = obj[field], value
            with self.subTest(field=field), self.assertRaises(ValueError):
                check()
            obj[field] = original
        vote.update(args=0, parents_verified=[], archive_verified=[])
        self.assertEqual(check()["natural_pk"], 0)
        self.assertEqual(check()["tied_pk"], 1)

    def test_pk_deadline_observations_reparse_with_the_original_referee(self):
        path = Path(__file__).parent / "evidence/pk-deadline.jsonl"
        pairs = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([p["case"] for p in pairs], ["slow_pk", "invalid_pk", "forced_pk", "normal_pk",
                                                     "incomplete_pk", "slow_regular"])
        for pair in pairs:
            case = pair["case"]
            order = [1, 4] if case == "forced_pk" else [1, 2]
            state = {"seats": [{"seat": n, "kind": "bot", "alive": True, "bot_uuid": f"bot-{n}"} for n in (1, 2, 4)],
                     "rounds": [{} if case == "slow_regular" else {"pk": {"order": order}}]}
            for revision in ("before", "after"):
                row = pair[revision]
                success = case in ("slow_regular", "normal_pk") or (revision == "after" and case != "incomplete_pk")
                self.assertEqual(row["status"], "completed" if success else "failed")
                self.assertTrue(row["stable_on_reread"])
                self.assertEqual(self.parse_vote(state, 4, row["artifact"] or ""), (row["parsed"], row["note"]))
                self.assertEqual(row["events"][-1]["event"], "final" if success else "error")
                if success:
                    self.assertLess(row["events"][-1]["elapsed_ms"], row["timeout_ms"])
                    if case == "slow_regular":
                        self.assertEqual(row["artifact"], "我弃权")
                    else:
                        self.assertIn(row["parsed"], set(order) - {4})
                else:
                    self.assertIsNone(row["artifact"])
        self.assertEqual(pairs[2]["after"]["requests"], 0)
