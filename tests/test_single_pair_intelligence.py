"""Offline SPI replay, statistical/timing gates, isolation and Telegram transport."""
import ast
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch, AsyncMock

from single_pair_intelligence import PAIR, SYMBOL
from single_pair_intelligence.engine import Engine
from single_pair_intelligence.lab import candidates, laboratory, metrics, VERSION, outcome
from single_pair_intelligence import runtime

BASE = 1_800_000_000 // 60 * 60


def bar(ts, o=1, c=1.01, source="history/load"):
    return {"bucket_ts": ts, "open": o, "close": c, "high": max(o,c)+.001,
            "low": min(o,c)-.001, "source": source}


def proposal(entry=BASE+60, payout=90):
    return {"pair": PAIR, "platform_symbol": SYMBOL, "entry": entry, "expiry": entry+60,
            "payout": payout, "direction": "CALL", "strategy": "momentum", "regime": "trend_up",
            "mode": "paper", "reason": "offline fixture", "channel_id": -100555}


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name)/"spi.sqlite3"
        self.e = Engine(self.path)

    def tearDown(self):
        self.e.db.close()
        self.tmp.cleanup()

    def seed_resolution(self, entry, close=1.1, payout=90):
        self.e.ingest(SYMBOL, [(entry+.2,1), (entry+59.5,close)], [], entry+62)
        self.e.market_sample(entry+1,payout,True)

    def test_only_fixed_pair_and_complete_valid_m1_accepted(self):
        with self.assertRaises(ValueError):
            self.e.ingest("USDBRL_otc", [], [], BASE)
        rows = [bar(BASE-120), bar(BASE), bar(BASE-119), bar(BASE-180,o=-1),
                dict(bar(BASE-240),high=float("nan")), bar(BASE-300,source="octopus_checkpoint")]
        self.e.ingest(SYMBOL, [], rows, BASE+2)
        self.assertEqual([b["ts"] for b in self.e.bars(BASE+2)], [BASE-120])

    def test_partial_live_minute_and_internal_gap_never_become_ohlc(self):
        ticks = [(BASE+i,1+i/10000) for i in range(0,60,2) if not 10<i<40]
        self.e.ingest(SYMBOL,ticks,[bar(BASE,source="live_ticks")],BASE+62)
        self.assertEqual(self.e.bars(BASE+62),[])
        ticks = [(BASE+i,1+i/10000) for i in range(0,60,2)]
        self.e.ingest(SYMBOL,ticks,[],BASE+62)
        bars = self.e.bars(BASE+62)
        self.assertEqual(len(bars),1)
        self.assertEqual(bars[0]["source"],"quotes/stream")

    def test_history_cannot_substitute_live_boundary_quotes(self):
        self.e.ingest(SYMBOL,[],[bar(BASE)],BASE+62)
        self.assertIsNone(self.e.boundary_prices(BASE))

    def test_reserve_is_idempotent_and_enforces_lead_payout_identity(self):
        p = proposal()
        self.assertTrue(self.e.reserve(p,BASE+5))
        self.assertFalse(self.e.reserve(p,BASE+6))
        self.assertFalse(self.e.reserve(proposal(BASE+120,84),BASE+70))
        self.assertFalse(self.e.reserve(proposal(BASE+120),BASE+110))
        with self.assertRaises(ValueError):
            self.e.reserve(dict(proposal(BASE+180),pair="EUR/USD (OTC)"),BASE+120)

    def test_paper_result_uses_entry_payout_and_retains_channel(self):
        p = proposal(BASE,90)
        self.e.reserve(p,BASE-30)
        self.e.delivered(BASE,77,BASE-20)
        self.seed_resolution(BASE,payout=85)
        self.e.resolve(BASE+65)
        s = self.e.status()
        self.assertEqual(s["published"]["wins"],1)
        self.assertEqual(s["published"]["net_units"],.85)
        r = self.e.result_outbox()[0]
        self.assertEqual(json.loads(r["payload"])["channel_id"],-100555)
        self.assertEqual(self.e.result_outbox(),[])

    def test_missing_payout_or_low_payout_not_counted_as_win(self):
        self.e.reserve(proposal(BASE),BASE-30)
        self.e.delivered(BASE,77,BASE-20)
        self.seed_resolution(BASE,payout=84)
        self.e.resolve(BASE+65)
        self.assertEqual(self.e.status()["unresolved"],1)
        self.assertEqual(self.e.status()["published"]["n"],0)

    def test_missing_boundaries_mark_unresolved_after_grace(self):
        self.e.reserve(proposal(BASE),BASE-30)
        self.e.delivered(BASE,77,BASE-20)
        self.e.resolve(BASE+239)
        self.assertIsNone(self.e.status()["recent"][0]["result"])
        self.e.resolve(BASE+240)
        self.assertEqual(self.e.status()["unresolved"],1)

    def test_late_and_ambiguous_deliveries_do_not_inflate_performance(self):
        self.e.reserve(proposal(BASE),BASE-30)
        self.e.delivered(BASE,77,BASE-5)
        self.seed_resolution(BASE)
        self.e.resolve(BASE+65)
        self.assertEqual(self.e.status()["published"]["n"],0)
        self.assertEqual(self.e.status()["recent"][0]["status"],"late_delivery")

    def test_restart_preserves_data_and_never_retries_unknown_send(self):
        self.e.reserve(proposal(),BASE+1)
        self.e.set("channel_id",-100555)
        self.e.db.close()
        self.e = Engine(self.path)
        self.assertEqual(self.e.status()["delivery_unknown"],1)
        self.assertFalse(self.e.reserve(proposal(),BASE+2))
        self.assertEqual(self.e.get("channel_id"),-100555)

    def test_live_shadow_settlement_uses_actual_price_not_ohlc(self):
        self.e.db.execute("INSERT INTO forecasts VALUES (?,?,?,?,?,?,?,?,?)",
            ("f",BASE,"momentum","trend_up","CALL",90,None,None,"forward_shadow:"+VERSION))
        self.e.db.commit()
        self.seed_resolution(BASE,close=.9,payout=88)
        self.e.resolve(BASE+62)
        m = self.e.forward_metrics("momentum","trend_up",BASE+120)
        self.assertEqual((m["losses"],m["net_units"]),(1,-1))

    def test_decision_fails_closed_on_weak_history_or_no_forward_evidence(self):
        rows = [bar(BASE-60*i,o=1-i*.01,c=1-i*.01+.005) for i in range(40,0,-1)]
        self.e.ingest(SYMBOL,[],rows,BASE+2)
        self.assertIsNone(self.e.decide(BASE+3,{"payout":90},True))
        self.assertIsNone(self.e.decide(BASE+3,{"payout":84},True))
        self.assertIsNone(self.e.decide(BASE+20,{"payout":90},True))
        self.assertIsNone(self.e.decide(BASE+3,{"payout":90},False))

    def test_qualified_cohort_can_emit_without_other_state(self):
        rows = [bar(BASE-60*i,o=1-i*.001,c=1-i*.001+.0006) for i in range(40,0,-1)]
        self.e.ingest(SYMBOL,[],rows,BASE+2)
        c = {"strategy":"momentum","regime":"trend_up","direction":"CALL","reason":"fixture","version":VERSION}
        self.e.set("lab",{"version":VERSION,"evaluated_at":BASE,"z":3,"alpha":.00001,
            "cohorts":[{"strategy":"momentum","regime":"trend_up","historical_gate":True,
                        "holdout":{"wilson_lower":.8}}]})
        self.e.set("cohort_proofs",{"momentum:trend_up":{"cutoff":BASE-12*86400,
            "version":VERSION,"alpha":.00001,"historical_lower":.8}})
        for i in range(300):
            self.e.db.execute("INSERT INTO forecasts VALUES (?,?,?,?,?,?,?,?,?)",
                (str(i),BASE-86400*(1+i//30)-60*(i%30),"momentum","trend_up","CALL",90,"win",.9,"forward_shadow:"+VERSION))
        self.e.db.commit()
        with patch("single_pair_intelligence.engine.candidates",return_value=[c]):
            p = self.e.decide(BASE+3,{"payout":90},True)
        self.assertEqual(p["entry"],BASE+60)
        self.assertEqual(p["mode"],"paper")

    def test_forward_gate_excludes_prequalification_results(self):
        for i in range(150):
            self.e.db.execute("INSERT INTO forecasts VALUES (?,?,?,?,?,?,?,?,?)",
                (str(i),BASE-60*i,"momentum","trend_up","CALL",90,"win",.9,"forward_shadow:"+VERSION))
        self.e.db.commit()
        self.assertEqual(self.e.forward_metrics("momentum","trend_up",BASE+60)["n"],150)
        self.assertEqual(self.e.forward_metrics("momentum","trend_up",BASE+60,since=BASE)["n"],0)

    def test_frozen_historical_proof_does_not_reset_after_hourly_lab(self):
        self.e.ingest(SYMBOL,[],[bar(BASE-60*i) for i in range(110,0,-1)],BASE+2)
        report = {"cohorts":[{"strategy":"momentum","regime":"range","historical_gate":True,
                             "holdout":{"wilson_lower":.8}}],"alpha":.0001}
        with patch("single_pair_intelligence.engine.laboratory",return_value=report):
            self.e.run_lab(BASE+2)
            cutoff=self.e.get("cohort_proofs")["momentum:range"]["cutoff"]
            self.e.run_lab(BASE+3603)
        self.assertEqual(self.e.get("cohort_proofs")["momentum:range"]["cutoff"],cutoff)


class LaboratoryTests(unittest.TestCase):
    def test_metrics_loss_streak_and_ties(self):
        rows = [{"ts":i*60,"result":r} for i,r in enumerate(["loss","tie","loss","win","loss"])]
        m = metrics(rows)
        self.assertEqual((m["n"],m["ties"],m["max_loss_streak"],m["current_loss_streak"]),(4,1,2,1))
        self.assertEqual(outcome("PUT",1,1),"tie")

    def test_correlated_outcomes_reduce_effective_sample_size(self):
        rows=[{"ts":i*60,"result":"win" if i<80 else "loss"} for i in range(100)]
        self.assertLess(metrics(rows)["effective_n"],30)

    def test_short_perfect_history_never_qualifies(self):
        bars = [{"ts":BASE+i*60,"o":1+i*.001,"c":1+i*.001+.0008,
                 "h":1+i*.001+.001,"l":1+i*.001-.0001} for i in range(300)]
        r = laboratory(bars)
        self.assertFalse(any(c["historical_gate"] for c in r["cohorts"]))
        self.assertFalse(r["historical_payout_verified"])
        self.assertLess(laboratory(bars,1)["alpha"],r["alpha"])

    def test_causality_fixed_lead_gap_and_target(self):
        bars = [{"ts":BASE+i*60,"o":1,"h":1.2,"l":.8,"c":1.1 if i%2 else .9} for i in range(100)]
        seen = []
        def fixed(window):
            seen.append(window[-1]["ts"])
            return [{"strategy":"momentum","regime":"range","direction":"CALL"}]
        with patch("single_pair_intelligence.lab.candidates",side_effect=fixed):
            r = laboratory(bars)
        self.assertEqual(max(seen),bars[-3]["ts"])
        cohort = r["cohorts"][0]
        # Target is two bars later (same parity), never the interim publication bar.
        expected = sum(bars[i+2]["c"]>1 for i in range(39,98))
        self.assertEqual(cohort["development"]["wins"]+cohort["holdout"]["wins"],expected)
        gap = [dict(b) for b in bars]
        gap[50]["ts"] += 1
        self.assertEqual(candidates(gap[20:60]),[])


class RuntimeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.e = Engine(Path(self.tmp.name)/"spi.sqlite3")

    async def asyncTearDown(self):
        self.e.db.close()
        self.tmp.cleanup()

    async def test_channel_rejects_alias_of_existing_channel(self):
        bot = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(id=-100555,type="channel")))
        with self.assertRaises(ValueError):
            await runtime.configure_channel(bot,"@newalias",{"CHANNEL_ID":"@existing"})
        self.assertIsNone(self.e.get("channel_id"))

    async def test_new_channel_checks_bot_permissions_and_configures(self):
        bot = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(id=-100555,type="channel")),
            get_me=AsyncMock(return_value=SimpleNamespace(id=9)),
            get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator",can_post_messages=True)))
        with patch.object(runtime,"engine",return_value=self.e):
            await runtime.configure_channel(bot,"-100555",{})
        self.assertEqual(self.e.get("channel_id"),-100555)

    async def test_timeout_is_ambiguous_no_retry_or_duplicate(self):
        self.e.set("channel_id",-100555)
        bot = SimpleNamespace(send_message=AsyncMock(side_effect=TimeoutError()))
        context = SimpleNamespace(bot=bot)
        await runtime.publish(context,self.e,proposal(BASE+60),BASE)
        await runtime.publish(context,self.e,proposal(BASE+60),BASE)
        self.assertEqual(bot.send_message.await_count,1)
        self.assertEqual(self.e.status()["delivery_unknown"],1)

    async def test_permission_denied_does_not_write_channel(self):
        bot = SimpleNamespace(get_chat=AsyncMock(return_value=SimpleNamespace(id=-100555,type="channel")),
            get_me=AsyncMock(return_value=SimpleNamespace(id=9)),
            get_chat_member=AsyncMock(return_value=SimpleNamespace(status="member")))
        with patch.object(runtime,"engine",return_value=self.e), self.assertRaises(ValueError):
            await runtime.configure_channel(bot,"-100555",{})
        self.assertIsNone(self.e.get("channel_id"))

    async def test_history_capture_excludes_forming_bar_and_quotes_isolation(self):
        with runtime._ticks_lock:
            runtime._history.clear()
            runtime._ticks.clear()
        runtime.record_history(SYMBOL,[bar(BASE-60),bar(BASE)],BASE+3)
        runtime.record_quote_tick("EURUSD_otc",BASE,1)
        self.assertEqual(list(runtime._history),[BASE-60])
        self.assertEqual(len(runtime._ticks),0)

    async def test_feed_identity_and_metadata_staleness_fail_closed(self):
        info = {"name":PAIR,"is_otc":True,"payout":90,"updated_at":datetime.fromtimestamp(BASE,timezone.utc).isoformat()}
        feed = SimpleNamespace(lock=threading.Lock(), connected=True, instruments={SYMBOL:info},
            last_tick={SYMBOL:{"time":BASE+2,"source":"quotes/stream"}},
            add_symbol=lambda s:None, request_m1_history=lambda *a,**k:None)
        health=runtime.snapshot({"quotex_otc_feed":feed},BASE+3)
        self.assertTrue(health[3])
        self.assertEqual(health[4]["instruments_count"],1)
        self.assertEqual(health[4]["brl_instruments"][SYMBOL]["name"],PAIR)
        self.assertFalse(runtime.snapshot({"quotex_otc_feed":feed},BASE+180)[3])
        info["name"] = "BRL/USD (OTC)"
        self.assertFalse(runtime.snapshot({"quotex_otc_feed":feed},BASE+3)[3])


class IntegrationTests(unittest.TestCase):
    def test_real_feed_parsers_capture_quotes_and_ohlc_separately(self):
        from collections import deque
        source = (Path(__file__).resolve().parents[1]/"main.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        cls = next(n for n in tree.body if isinstance(n,ast.ClassDef) and n.name=="QuotexOTCLiveFeed")
        nodes = [n for n in cls.body if isinstance(n,ast.FunctionDef) and n.name in {"_parse_quotes_payload","_parse_history_payload"}]
        quotes, history = [], []
        ns={"spi_record_quote_tick":lambda *v:quotes.append(v),
            "spi_record_m1_history":lambda *v:history.append(v),
            "now_iso":lambda:"2026-12-03T00:00:00Z", "time_module":SimpleNamespace(monotonic=lambda:BASE),
            "logger":SimpleNamespace(info=lambda *v:None)}
        exec(compile(ast.Module(body=nodes,type_ignores=[]),"feed-test","exec"),ns)
        feed = SimpleNamespace(lock=threading.Lock(), prices={SYMBOL:deque(maxlen=3000)},
            candles={SYMBOL:{}}, last_tick={}, _quote_generation_by_symbol={},
            history_hydration_received_at={},history_hydration_requested=set(),
            _ensure_symbol_locked=lambda s:None,_apply_tick_to_candle_locked=lambda *v:None)
        ns["_parse_history_payload"](feed,{"asset":SYMBOL,"data":[{"time":BASE-60,"open":1,"close":1.1,"high":1.2,"low":.9}]})
        self.assertEqual(len(history),1)
        self.assertEqual(quotes,[])
        ns["_parse_quotes_payload"](feed,[[SYMBOL,BASE,1.1,0]])
        ns["_parse_quotes_payload"](feed,[[SYMBOL,BASE,1.1,0]])
        self.assertEqual(quotes,[(SYMBOL,float(BASE),1.1)])

    def test_source_has_scheduler_admin_auth_and_no_execution_dispatch(self):
        source = (Path(__file__).resolve().parents[1]/"main.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        self.assertIn('name="single_pair_intelligence"',source)
        self.assertIn('CommandHandler("spi", single_pair_intelligence_command)',source)
        factory = next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="create_embedded_copy_api")
        handlers = [n for n in factory.body if isinstance(n,ast.AsyncFunctionDef) and n.name.startswith("single_pair_intelligence")]
        self.assertEqual(len(handlers),2)
        self.assertIn("_copy_server_check_secret",ast.unparse(handlers[0]))
        self.assertIn("_mobile_require_admin",ast.unparse(handlers[1]))
        for name in ("runtime.py","engine.py","lab.py"):
            text=(Path(__file__).resolve().parents[1]/"single_pair_intelligence"/name).read_text(encoding="utf-8")
            self.assertNotIn("_copy_dispatch",text)
            self.assertNotIn("_octopus_",text)


if __name__ == "__main__":
    unittest.main()
