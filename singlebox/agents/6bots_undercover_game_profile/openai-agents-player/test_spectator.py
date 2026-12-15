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

    def test_each_viewer_round_is_a_projection_of_the_same_published_turn(self):
        evidence = ROOT / "evidence"
        first = json.loads((evidence / "stock-dec15.json").read_text(encoding="utf-8"))
        later = json.loads((evidence / "stock-votes.json").read_text(encoding="utf-8"))
        records = [(g["version"][:8], t) for g in [first, *later] for t in reversed(g["tables"])]
        self.assertEqual(self.games[0]["source"], "0c6c6029")
        for g, (version, t) in zip(self.games, records, strict=True):
            self.assertEqual((g["build"], g["source"], g["worker"]), (version, t["session"], t["seat"]))
            self.assertEqual(g["undercover"], t["result"]["published_undercover"])
            winner = "平民" if t["result"]["winner"] == "civilian" else "卧底"
            self.assertEqual(g["result"], f"原桌{winner}获胜。")
            spoken = []
            for turn, a, v in zip(g["rounds"], t["flows"][::2], t["flows"][1::2], strict=True):
                self.assertEqual(turn, dict(
                    round=a["round"], stage=a["stage"], speeches=[[int(s), x] for s, x in a["public"].items()],
                    ballots=[[int(s), 0 if x == "abstain" else x] for s, x in v["counted"].items()], tied=v["tie"],
                    out=None if v["tie"] else v["eliminated"], refs=v.get("sdk", {}).get("refs")))
                spoken.extend(turn["speeches"])
                if turn["refs"]:
                    lead, *rest = [spoken[int(ref[1:]) - 1] for ref in turn["refs"]]
                    self.assertEqual(lead[0], v["counted"][str(g["worker"])])
                    if rest:
                        self.assertEqual(lead[0] == rest[0][0], v["sdk"]["basis"] == "contradiction")
