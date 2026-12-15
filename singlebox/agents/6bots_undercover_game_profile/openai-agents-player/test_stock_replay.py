"""The stock-game replay binds the SDK artifact and actual voting seats to an original BCS run."""
import copy
import json
from pathlib import Path
import runpy
import unittest

from evidence.verify_free_table import (
    REFEREE, verify_deployments, verify_direct_check, verify_first_use, verify_owner_use, verify_player_games,
    verify_spark, verify_stock,
)


class StockReplayTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).parent / "evidence/grounded-games.json"
        cls.sample = json.loads(path.read_text(encoding="utf-8"))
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

    def test_new_stock_tables_keep_blocked_starts_and_the_automation_label(self):
        data = json.loads((Path(__file__).parent / "evidence/spark-dec14.json").read_text(encoding="utf-8"))
        failed, completed, counts, elapsed = verify_spark(data, self.parse_vote)
        self.assertEqual((failed, elapsed), (2, 40.153))
        self.assertEqual(completed, ["2c052110", "d10e3ad4", "aa5b9ee8"])
        self.assertEqual((counts["completed_nodes"], counts["valid_votes"]), (58, 4))
        exercise = data["guided_exercise"]
        second = data["sessions"][1]
        last = data["sessions"][-1]
        for obj, key, value in ((data, "attempts", data["attempts"][:2] + data["attempts"][3:]),
                                (exercise, "session_suffix", second["session_suffix"]),
                                (exercise["saved_record"], "operator", "first_self_report"),
                                (second, "live_player_verified", True),
                                (second["vote_evidence"][0], "referee_display", "我弃权"),
                                (second["restoration"], "same_identity", False),
                                (data["sessions"][0]["graphs"][0], "run", last["graphs"][0]["run"]),
                                (last["worker_sha256"], "bcn.py", "f" * 64),
                                (last["counted_player_receipt"]["player"]["turns"][-1], "refs", ["E99"]),
                                (last, "all_six_role_and_word_lines_verified", False),
                                (second, "recovery", 1)):
            previous, obj[key] = obj[key], value
            with self.subTest(key=key), self.assertRaises(ValueError):
                verify_spark(data, self.parse_vote)
            obj[key] = previous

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

    def test_regular_workflows_cannot_be_relabelled_as_pk(self):
        from evidence.verify_free_table import stock_ballots
        room = json.loads((Path(__file__).parent / "evidence/spark-delivery.json").read_text(encoding="utf-8"))["sessions"][0]
        room["ballots"][0]["stage"] = room["vote_evidence"][0]["stage"] = "pk"
        with self.assertRaises(ValueError):
            stock_ballots(room, self.parse_vote)

    def test_fixed_release_needs_the_original_counted_receipt_for_a_rewritten_vote(self):
        data = json.loads((Path(__file__).parent / "evidence/spark-delivery.json").read_text(encoding="utf-8"))
        verify_deployments(data, self.parse_vote)
        first = data["sessions"][0]
        self.assertFalse(first["live_player_verified"])
        self.assertFalse(first["vote_evidence"][0]["same_verbatim"])
        del first["counted_player_receipt"]
        with self.assertRaises(ValueError):
            verify_deployments(data, self.parse_vote)

    def test_published_delivery_cannot_add_vote_evidence_after_final(self):
        data = json.loads((Path(__file__).parent / "evidence/spark-delivery.json").read_text(encoding="utf-8"))
        vote = data["sessions"][0]["vote_evidence"][0]
        vote["delivery"]["events"].append("vote_evidence")
        with self.assertRaises(ValueError):
            verify_deployments(data, self.parse_vote)

    def test_unfinished_room_cannot_hide_changes_between_bcs_and_the_archive(self):
        data = json.loads((Path(__file__).parent / "evidence/spark-delivery.json").read_text(encoding="utf-8"))
        room = data["sessions"][2]
        self.assertFalse(room["fully_closed"])
        speeches = room["sdk_speech_deliveries"]
        self.assertEqual([(s["sdk_chars"], s["referee_chars"]) for s in speeches], [(13, 46)] * 3)
        verify_deployments(data, self.parse_vote)
        speeches[0]["same_raw"] = True
        with self.assertRaises(ValueError):
            verify_deployments(data, self.parse_vote)

    def test_multiple_releases_cannot_be_reported_as_one_build(self):
        data = json.loads((Path(__file__).parent / "evidence/spark-dec14.json").read_text(encoding="utf-8"))
        last = data["sessions"][-1]
        data.update(release=last["release"], worker_sha256=last["worker_sha256"])
        with self.assertRaises(ValueError):
            verify_spark(data, self.parse_vote)

    def test_successful_practice_cannot_replace_a_failed_default_game(self):
        folder = Path(__file__).parent / "evidence"
        pins = json.loads((folder / "player-games.json").read_text(encoding="utf-8"))["worker_sha256"]
        data = json.loads((folder / "direct-dec13.json").read_text(encoding="utf-8"))
        self.assertEqual(verify_direct_check(data, pins), (307.7, 40.308))
        summary = data["direct_game"]["summary"]
        for name, value in (("session_status", "completed"), ("worker_received", 1),
                            ("session_suffix", data["separate_group_exercise"]["session_suffix"])):
            previous, summary[name] = summary[name], value
            with self.subTest(field=name), self.assertRaises(ValueError):
                verify_direct_check(data, pins)
            summary[name] = previous
        data["separate_group_exercise"]["receipt"]["timing"]["elapsed_seconds"] = 5
        with self.assertRaises(ValueError):
            verify_direct_check(data, pins)

    def test_model_referee_receipts_match_live_seats_and_available_citations(self):
        path = Path(__file__).parent / "evidence/player-games.json"
        sample = json.loads(path.read_text(encoding="utf-8"))
        stats = verify_player_games(sample, self.parse_vote)
        self.assertEqual((stats["games"], stats["workflows"], stats["nodes"]), (3, 22, 135))
        self.assertEqual((stats["speeches"], stats["speech_violations"], stats["valid_votes"]), (6, 0, 6))
        for change in ("missing game", "duplicate", "lost turn", "changed text", "wrong round", "future citation",
                       "wrong seat", "lost node", "different ballot", "direct"):
            with self.subTest(change=change), self.assertRaises(ValueError):
                data = copy.deepcopy(sample)
                room = data["sessions"][1]
                if change == "missing game":
                    data["sessions"].pop()
                elif change == "duplicate":
                    data["sessions"][2] = room
                elif change == "lost turn":
                    room["turns"].pop()
                elif change == "changed text":
                    room["public_history_at_last_sdk_vote"][0]["speeches"][-1]["text"] += "。"
                elif change == "wrong round":
                    room["turns"][1]["round"] = 2
                elif change == "future citation":
                    room["turns"][1]["refs"][1] = "E7"
                elif change == "wrong seat":
                    room["turns"][1]["refs"][0] = "E1"
                elif change == "lost node":
                    room["workflows"][1]["completed"].remove("vote_6")
                elif change == "different ballot":
                    room["tally"][0]["target"] = 1
                else:
                    data["stock_referee_direct_transport"] = True
                verify_player_games(data, self.parse_vote)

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

    def test_first_use_binds_both_terminal_records_and_both_clocks(self):
        folder = Path(__file__).parent / "evidence"
        record = json.loads((folder / "cold-onboarding.json").read_text(encoding="utf-8"))
        transcript = (folder / "cold-onboarding-receipts.jsonl").read_bytes()
        receipt = verify_first_use(record, transcript)
        self.assertEqual(receipt["sdk_finals"], 2)
        for changed in (transcript.splitlines()[0], transcript.replace(b'"sdk_finals": 2', b'"sdk_finals": 1', 1)):
            with self.assertRaises(ValueError):
                verify_first_use(record, changed)
        changed = copy.deepcopy(record)
        changed["actual_receipt"]["timing"]["elapsed_seconds"] = 1
        with self.assertRaises(ValueError):
            verify_first_use(changed, transcript)
        record["wall_clock"]["seconds_command_to_final_check"] += 1
        with self.assertRaises(ValueError):
            verify_first_use(record, transcript)

    def test_followup_rejects_older_rooms_and_out_of_order_labels(self):
        path = Path(__file__).parent / "evidence/stock-followup.json"
        series = json.loads(path.read_text(encoding="utf-8"))["series"][0]
        verify_stock(series, self.parse_vote)
        for key, value in (("registered_label", "unexpected"), ("session_created_at_ms", 1),
                           ("human_start_at_ms", [1, 2])):
            with self.subTest(changed=key):
                changed = copy.deepcopy(series)
                changed["sessions"][0][key] = value
                with self.assertRaises(ValueError):
                    verify_stock(changed, self.parse_vote)

    def test_published_speech_is_bound_to_its_actual_bytes_and_seat(self):
        path = Path(__file__).parent / "evidence/stock-followup.json"
        series = json.loads(path.read_text(encoding="utf-8"))["series"][0]
        room = next(g for g in series["sessions"] if g["session_suffix"] == "154f4a4b")
        speech = room["sdk_speech_deliveries"][0]
        self.assertEqual(len(speech["public_speech"]), speech["sdk_chars"])
        for key, value in (("public_speech", "替换后的发言"), ("node", "speak_6"),
                           ("sdk_final_matches_bcs_delivery", False)):
            with self.subTest(changed=key):
                original = speech[key]
                speech[key] = value
                with self.assertRaises(ValueError):
                    verify_stock(series, self.parse_vote)
                speech[key] = original

    def test_registered_series_binds_the_worker_and_host_configuration(self):
        source = Path(__file__).parent / "evidence/stock-followup.json"
        series = next(s for s in json.loads(source.read_text(encoding="utf-8"))["series"]
                      if "native_loop_guard" in s["protocol"])
        for changed in ("worker", "threshold", "room", "admission"):
            with self.subTest(changed=changed):
                record = copy.deepcopy(series)
                room = record["sessions"][0]
                if changed == "worker":
                    record["worker_sha256"]["main.py"] = "0" * 64
                elif changed == "threshold":
                    room["native_tool_observation"]["loop_guard"]["criticalThreshold"] += 1
                elif changed == "room":
                    room["native_tool_observation"]["session_suffix"] = record["sessions"][1]["session_suffix"]
                else:
                    room["native_loop_guard_verified_before_session"] = False
                with self.assertRaises(ValueError):
                    verify_stock(record, self.parse_vote)

    def test_split_model_tables_bind_each_seat_and_the_original_game_files(self):
        path = Path(__file__).parent / "evidence/stock-followup.json"
        series = next(s for s in json.loads(path.read_text(encoding="utf-8"))["series"] if "player_model" in s)
        verify_stock(series, self.parse_vote)
        for changed in ("host", "stock_player", "sdk", "role_files", "missing_player_model"):
            with self.subTest(changed=changed):
                data = copy.deepcopy(series)
                admission = data["sessions"][0]["admission"]
                if changed == "host":
                    admission["openclaw_role_models"]["undercover-referee"] = data["player_model"]
                elif changed == "stock_player":
                    admission["openclaw_role_models"]["undercover-player-hehe"] = data["model"]
                elif changed == "sdk":
                    admission["sdk_model"] = data["model"]
                elif changed == "role_files":
                    admission["original_role_inputs"]["sha256"] = "0" * 64
                else:
                    del data["player_model"]
                with self.assertRaises(ValueError):
                    verify_stock(data, self.parse_vote)

        observed = next(g for g in series["sessions"] if "opening_observation" in g)
        observed["opening_observation"]["session_suffix"] = "other-room"
        with self.assertRaises(ValueError):
            verify_stock(series, self.parse_vote)

    def test_owner_first_use_keeps_failed_attempts_separate_from_repeat_runs(self):
        folder = Path(__file__).parent / "evidence"
        owner = json.loads((folder / "cold-onboarding.json").read_text(encoding="utf-8"))["self_provisioned"]
        lines = (folder / owner["receipt_file"]).read_bytes().splitlines()
        verify_owner_use(owner, b"\n".join(lines))
        with self.assertRaises(ValueError):
            verify_owner_use(owner, b"\n".join(lines[2:] + lines[:2]))
        owner["elapsed_seconds"]["first_read_to_first_visible_receipt"] -= 60
        with self.assertRaises(ValueError):
            verify_owner_use(owner, b"\n".join(lines))

    def test_completed_games_and_pk_use_recorded_workflows(self):
        rooms, counts = verify_stock(self.sample, self.parse_vote)
        self.assertEqual(len(self.sample["sessions"]), 7)
        self.assertEqual(rooms, ["d9f8e220", "222fddd0", "bcea0ca9"])
        self.assertEqual(counts["valid_votes"], 5)
        self.assertEqual(counts["speeches"], 4)

    def test_current_tables_bind_vote_delivery_to_its_referee_round_and_decision(self):
        source = Path(__file__).parent / "evidence/stock-acceptance.json"
        series = json.loads(source.read_text(encoding="utf-8"))["ordinary_ollama_followup"]
        rooms, _ = verify_stock(series, self.parse_vote)
        self.assertEqual(len(series["sessions"]), series["protocol"]["planned_rooms"])
        self.assertIn("d27669f8", rooms)
        room = next(g for g in series["sessions"] if g["session_suffix"] == "d27669f8")
        abstention = next(v for v in room["vote_evidence"] if v["artifact"] == "我弃权")
        with self.subTest(reason="another round"):
            abstention["round"] += 1
            with self.assertRaises(ValueError):
                verify_stock(series, self.parse_vote)
            abstention["round"] -= 1
        with self.subTest(reason="changed vote"):
            abstention["referee_display"] = "我投3号"
            with self.assertRaises(ValueError):
                verify_stock(series, self.parse_vote)

    def test_unfinished_room_ballot_is_bound_to_its_bcs_vote_and_referee(self):
        source = Path(__file__).parent / "evidence/stock-acceptance.json"
        original = json.loads(source.read_text(encoding="utf-8"))["ordinary_ollama_followup"]
        for change in ("decision", "counted", "seat roster", "delivery", "round", "all attempts"):
            with self.subTest(change=change):
                series = copy.deepcopy(original)
                room = next(g for g in series["sessions"] if g["session_suffix"] == "5e10ff93")
                vote = room["vote_evidence"][0]
                if change == "decision":
                    vote["referee_display"] = "我弃权"
                elif change == "counted":
                    vote["same_counted_ballot"] = False
                elif change == "seat roster":
                    room["graphs"][1]["node_ids"].remove("vote_2")
                elif change == "delivery":
                    room["vote_evidence"].clear()
                elif change == "round":
                    vote["round"] += 1
                else:
                    series["totals_all_attempts"]["worker"]["valid_votes"] += 1
                with self.assertRaises(ValueError):
                    verify_stock(series, self.parse_vote)

    def test_delivered_vote_awaiting_tally_is_separate_from_counted_ballots(self):
        source = Path(__file__).parent / "evidence/stock-acceptance.json"
        series = json.loads(source.read_text(encoding="utf-8"))["ordinary_ollama_followup"]
        room = next(g for g in series["sessions"] if g["session_suffix"] == "5e10ff93")
        room["phase"] = "VOTE_RUNNING"
        tally = room["graphs"][-1]
        tally.update(status="running", nodes={"completed": len(tally["node_ids"]) - 1, "running": 1})
        room["all_graphs_completed"] = False
        proof = room["vote_evidence"][0]
        proof.update(referee_display=None, same_counted_ballot=False)
        room["ballots"].clear()
        room["actions"]["valid_votes"] -= 1
        series["totals_all_attempts"]["worker"]["valid_votes"] -= 1
        verify_stock(series, self.parse_vote)
        proof["same_counted_ballot"] = True
        with self.assertRaises(ValueError):
            verify_stock(series, self.parse_vote)

    def test_preregistered_release_requires_every_attempt_and_the_shipped_rule_files(self):
        source = Path(__file__).parent / "evidence/stock-dec11.json"
        original = json.loads(source.read_text(encoding="utf-8"))["clean_tables"]
        verify_stock(original, self.parse_vote)
        for change in ("missing attempt", "missing integrity checks", "different release rules", "unreported live edit", "unearned result"):
            with self.subTest(change=change):
                series = copy.deepcopy(original)
                if change == "missing attempt":
                    series["sessions"].pop()
                elif change == "missing integrity checks":
                    del series["original_rule_sha256"]
                elif change == "unearned result":
                    series["sessions"][0]["same_result_on_reread"] = True
                elif change == "different release rules":
                    series["original_rule_sha256"]["scripts/undercover.py"] = "0" * 64
                else:
                    sample = series["sessions"][0]["rule_checks"]
                    sample["last"]["scripts/undercover.py"] = "0" * 64
                    sample["changed_during_observation"] = False
                with self.assertRaises(ValueError):
                    verify_stock(series, self.parse_vote)

    def test_model_selected_table_requires_the_result_receipt_from_that_same_room(self):
        source = Path(__file__).parent / "evidence/stock-dec11.json"
        series = json.loads(source.read_text(encoding="utf-8"))["optional_model_selected_table"]
        rooms, totals = verify_stock(series, self.parse_vote)
        self.assertEqual(rooms, ["1347714a"])
        self.assertEqual(totals["completed_nodes"], 48)
        receipt = series["sessions"][0]["result_receipt"]
        receipt["session_suffix"] = "another-room"
        with self.assertRaises(ValueError):
            verify_stock(series, self.parse_vote)

    def test_wrong_pk_seat_changed_artifact_and_duplicate_games_are_rejected(self):
        for change in ("pk", "artifact", "duplicate", "published_total"):
            with self.subTest(change=change):
                data = copy.deepcopy(self.sample)
                game = next(g for g in data["sessions"] if g["session_suffix"] == "222fddd0")
                if change == "pk":
                    names = game["graphs"][-2]["node_ids"]
                    names[names.index("speak_1")] = "speak_3"
                elif change == "artifact":
                    game["vote_evidence"][-1]["artifact"] = "我投6号"
                elif change == "duplicate":
                    data["sessions"].append(game)
                else:
                    data["totals_finished_only"]["completed_nodes"] += 1
                with self.assertRaises(ValueError):
                    verify_stock(data, self.parse_vote)
