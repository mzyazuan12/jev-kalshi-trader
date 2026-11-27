import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path

from crypto_edge.config import SETTINGS
from crypto_edge.autobot import CryptoAutoTrader


class FakeK:
    def rate_stats(self):
        return {"requests": 0, "429s": 0, "retries": 0}
    def get_balance(self):
        return {"balance_dollars": "100.00", "portfolio_value_dollars": "100.00"}
    def sell_outcome(self, ticker, side, qty, bid):
        return {"fill_count": qty / 2, "average_fill_price": bid if side == "yes" else 1-bid, "order_id": "EXIT1"}


class FakeEngine:
    def __init__(self): self.k = FakeK()


class PartialExitTest(unittest.TestCase):
    def test_partial_exit_splits_ledger_without_sql_error(self):
        td = tempfile.TemporaryDirectory()
        settings = replace(SETTINGS, db_path=str(Path(td.name) / "bot.sqlite3"))
        bot = CryptoAutoTrader(engine=FakeEngine(), settings=settings)
        with bot._connect() as con:
            cur = con.execute(
                """INSERT INTO positions(ticker,event_ticker,asset,side,qty,entry_price,entry_fee,entry_total,entry_ts,model_probability,quant_probability,jev_probability,robust_edge,status) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,'open')""",
                ("T","E","BTC","yes",10,.40,.10,4.10,time.time(),.7,.68,.72,.15),
            )
            pid = cur.lastrowid
        self.assertTrue(bot._exit_position(pid, .50, "test"))
        rows = bot.positions()
        open_rows = [r for r in rows if r["status"] == "open"]
        closed_rows = [r for r in rows if r["status"] == "closed"]
        self.assertEqual(len(open_rows), 1)
        self.assertEqual(len(closed_rows), 1)
        self.assertAlmostEqual(open_rows[0]["qty"], 5.0)
        self.assertAlmostEqual(closed_rows[0]["qty"], 5.0)

if __name__ == "__main__":
    unittest.main()
