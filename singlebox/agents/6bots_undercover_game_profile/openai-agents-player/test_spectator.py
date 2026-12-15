"""The offline viewer embeds only a projection of the published, completed games."""
import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parent


class SpectatorGameTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        html = (ROOT / "spectator.html").read_text(encoding="utf-8")
        embedded = re.search(r'<script type="application/json" id="matches">(.*?)</script>', html, re.S)
        cls.games = json.loads(embedded[1])

    def test_new_tables_show_only_prior_clues_and_the_observed_pk_order(self):
        records = json.loads((ROOT / "evidence/stock-dec15.json").read_text(encoding="utf-8"))["tables"]
        self.assertEqual(self.games[0]["source"], "0c6c6029")
        for g, t in zip(self.games[:3], reversed(records), strict=True):
            self.assertEqual(g["source"], t["session"])
            self.assertEqual(g["worker"], t["seat"])
            self.assertEqual(g["undercover"], t["result"]["published_undercover"])
            self.assertEqual((g["result"], t["result"]["winner"]), ("原桌平民获胜。", "civilian"))
            spoken = []
            for turn, a, v in zip(g["rounds"], t["flows"][::2], t["flows"][1::2], strict=True):
                self.assertEqual(turn, dict(
                    round=a["round"], stage=a["stage"], speeches=[[int(s), x] for s, x in a["public"].items()],
                    ballots=[[int(s), x] for s, x in v["counted"].items()], tied=v["tie"],
                    out=None if v["tie"] else v["eliminated"], refs=v["sdk"]["refs"]))
                spoken.extend(turn["speeches"])
                lead, context = [spoken[int(ref[1:]) - 1] for ref in turn["refs"]]
                self.assertEqual(lead[0], v["counted"][str(g["worker"])])
                self.assertEqual(lead[0] == context[0], v["sdk"]["basis"] == "contradiction")

    def test_playable_rounds_match_the_original_public_record(self):
        games = self.games[3:]
        original = json.loads((ROOT / "evidence/mixed-games.json").read_text(encoding="utf-8"))["games"]
        self.assertEqual([g["source"] for g in games], [g["session_suffix"] for g in original])
        for game, reference in zip(games, original):
            self.assertEqual(reference["rules"]["undercover"], 1)
            self.assertEqual(reference["result"]["reason"], "卧底已经全部出局")
            self.assertEqual(game["undercover"], reference["rounds"][-1]["eliminated_seat"])
            self.assertEqual(game["worker"], reference["replacement_seat"])
            self.assertEqual(len(game["rounds"]), len(reference["rounds"]))
            for turn, archive in zip(game["rounds"], reference["rounds"]):
                self.assertTrue(archive["tallied"])
                self.assertEqual(turn, {
                    "round": archive["round"], "stage": archive["stage"],
                    "speeches": [[s["seat"], s["text"]] for s in archive["public_speeches"]],
                    "ballots": [[v["seat"], v["target"]] for v in archive["public_ballots"]],
                    "out": archive["eliminated_seat"], "tied": archive["tied"],
                })
