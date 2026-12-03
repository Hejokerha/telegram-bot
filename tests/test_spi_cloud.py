"""Durability/lease tests against an in-memory Firebase contract (no network)."""
import copy
import asyncio
import ast
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from unittest.mock import AsyncMock
from types import SimpleNamespace

from single_pair_intelligence.cloud import CloudJournal
from single_pair_intelligence.engine import Engine
from single_pair_intelligence import PAIR, SYMBOL
from single_pair_intelligence import runtime


class Ref:
    def __init__(self, db, parts=(), limit=None):
        self.db,self.parts,self.limit=db,parts,limit
    def child(self,key):
        return Ref(self.db,self.parts+(str(key),))
    def order_by_key(self):
        return self
    def limit_to_last(self,n):
        return Ref(self.db,self.parts,n)
    def get(self):
        with self.db.lock:
            value=self.db.data
            for p in self.parts:
                if not isinstance(value,dict):
                    return None
                value=value.get(p)
            value=copy.deepcopy(value)
            if self.limit and isinstance(value,dict):
                value={k:value[k] for k in sorted(value)[-self.limit:]}
            return value
    def set(self,value):
        with self.db.lock:
            obj=self.db.data
            for p in self.parts[:-1]:
                obj=obj.setdefault(p,{})
            if value is None:
                obj.pop(self.parts[-1],None)
            else:
                obj[self.parts[-1]]=copy.deepcopy(value)
    def update(self,values):
        if self.db.fail_updates:
            raise OSError("synthetic storage outage")
        for k,v in values.items():
            target=self
            for p in k.split("/"):
                target=target.child(p)
            target.set(v)
    def transaction(self,fn):
        with self.db.lock:
            value=fn(self.get())
            self.set(value)
            return copy.deepcopy(value)


class FakeDB:
    def __init__(self):
        self.data={"octopus":{"untouched":True},"other_channel":{"enabled":True}}
        self.lock=threading.RLock()
        self.fail_updates=False
    def reference(self,path):
        if path != CloudJournal.ROOT:
            raise AssertionError("SPI escaped its namespace")
        return Ref(self,(path,))


class CloudTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.engines=[]
        self.db=FakeDB()
        self.now=int(time.time()//60)*60
        self.a=self.make_engine("a")
        self.j=CloudJournal(self.db,self.a)
        self.assertTrue(self.j.acquire(self.now))
        self.j.restore()
        self.a.journal=self.j
    def make_engine(self,name):
        e=Engine(Path(self.tmp.name)/(name+".sqlite3"))
        self.engines.append(e)
        return e
    def tearDown(self):
        for e in self.engines:
            e.db.close()
        self.tmp.cleanup()
    def payload(self):
        return {"pair":PAIR,"platform_symbol":SYMBOL,"mode":"paper","entry":self.now+180,
                "expiry":self.now+240,"direction":"CALL","payout":90,"channel_id":-1005646475146}
    def test_lease_blocks_second_worker_then_allows_expired_takeover(self):
        other=CloudJournal(self.db,self.make_engine("other"))
        self.assertFalse(other.acquire(self.now+10))
        self.assertTrue(other.acquire(self.now+91))
        self.assertFalse(self.j.acquire(self.now+92))
    def test_checkpoint_survives_ephemeral_filesystem_and_preserves_other_roots(self):
        self.a.set("channel_id",-1005646475146)
        self.a.set("lab_epoch",7)
        self.a.ingest(SYMBOL,[],[{"bucket_ts":self.now-120,"open":1,"close":1.1,"high":1.2,"low":.9,"source":"history/load"}],self.now)
        self.j.checkpoint(self.now,True)
        restored=self.make_engine("new_filesystem")
        other=CloudJournal(self.db,restored)
        self.assertTrue(other.acquire(self.now+91))
        other.restore()
        self.assertEqual(restored.get("channel_id"),-1005646475146)
        self.assertEqual(restored.get("lab_epoch"),7)
        self.assertEqual(restored.status()["candles"],1)
        self.assertEqual(self.db.data["octopus"],{"untouched":True})
        self.assertEqual(self.db.data["other_channel"],{"enabled":True})
    def test_signal_is_durable_before_send_and_not_repeated_after_restart(self):
        p=self.payload()
        self.assertTrue(self.a.reserve(p,self.now))
        row=self.db.data[CloudJournal.ROOT]["signals"][str(p["entry"])]
        self.assertEqual(row["status"],"sending")
        other=CloudJournal(self.db,self.make_engine("restart"))
        other.acquire(self.now+91)
        other.restore()
        self.assertEqual(other.engine.status()["delivery_unknown"],1)
        self.assertFalse(other.engine.reserve(p,self.now+92))
    def test_delivered_result_claim_and_ack_are_durable(self):
        p=self.payload()
        self.a.reserve(p,self.now)
        self.a.delivered(p["entry"],123,self.now+2)
        with self.a.lock,self.a.db:
            self.a.db.execute("UPDATE signals SET result='win',net=.9 WHERE entry=?",(p["entry"],))
        self.a._sync_signal(p["entry"])
        self.assertEqual(len(self.a.result_outbox()),1)
        self.assertEqual(self.db.data[CloudJournal.ROOT]["signals"][str(p["entry"])]["result_delivery"],"sending")
        self.assertEqual(self.a.result_outbox(),[])
        self.a.result_delivered(p["entry"],True)
        self.assertEqual(self.db.data[CloudJournal.ROOT]["signals"][str(p["entry"])]["result_delivery"],"sent")
    def test_storage_failure_does_not_advance_archive_cursor(self):
        self.db.fail_updates=True
        with self.assertRaises(OSError):
            self.j.checkpoint(self.now,True)
        self.assertEqual(self.j.cursor,0)
    def test_activation_notice_claim_is_single_use(self):
        self.assertTrue(self.j.claim_notice(-1005646475146))
        self.assertFalse(self.j.claim_notice(-1005646475146))


class DeploymentLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_metadata_refresh_uses_existing_sender_without_consuming_history_budget(self):
        source=(Path(__file__).resolve().parents[1]/"main.py").read_text(encoding="utf-8")
        cls=next(n for n in ast.parse(source).body if isinstance(n,ast.ClassDef) and n.name=="QuotexOTCLiveFeed")
        node=next(n for n in cls.body if isinstance(n,ast.AsyncFunctionDef) and n.name=="_history_hydration_worker")
        fake_asyncio=SimpleNamespace(CancelledError=asyncio.CancelledError,sleep=AsyncMock(side_effect=asyncio.CancelledError))
        ns={"asyncio":fake_asyncio,"time_module":SimpleNamespace(monotonic=lambda:120),
            "logger":SimpleNamespace(warning=lambda *a:None)}
        exec(compile(ast.Module(body=[node],type_ignores=[]),"metadata-test","exec"),ns)
        feed=SimpleNamespace(connected=True,lock=threading.Lock(),_spi_metadata_refresh_requested=True,
            history_hydration_requested=set(),history_hydration_attempts={},history_hydration_sent=0,
            history_payload_seen=0,history_hydration_requested_at={},_send_event_async=AsyncMock())
        with self.assertRaises(asyncio.CancelledError):
            await ns["_history_hydration_worker"](feed,"offline-ws")
        feed._send_event_async.assert_awaited_once_with("offline-ws","instruments/list",[])
        self.assertEqual(feed.history_hydration_sent,0)

    async def test_independent_worker_uses_sender_client_without_polling(self):
        seen=[]
        class Sender:
            def __init__(self,token):
                seen.append(("token_configured",bool(token)))
            async def __aenter__(self):
                seen.append(("initialized",True))
                return self
            async def __aexit__(self,*args):
                seen.append(("closed",True))
        with patch.object(runtime,"job",AsyncMock(side_effect=asyncio.CancelledError)) as job:
            with self.assertRaises(asyncio.CancelledError):
                await runtime.run_worker({"BOT_TOKEN":"offline-fixture"},bot_factory=Sender)
            self.assertEqual(job.await_count,1)
        self.assertEqual(seen,[("token_configured",True),("initialized",True),("closed",True)])

    async def test_job_restores_verifies_channel_announces_once_and_stays_paper_only(self):
        with tempfile.TemporaryDirectory() as folder:
            e=Engine(Path(folder)/"spi.sqlite3")
            database=FakeDB()
            now=int(time.time()//60)*60+5
            bot=SimpleNamespace(
                get_chat=AsyncMock(return_value=SimpleNamespace(id=-1005646475146,type="channel")),
                get_me=AsyncMock(return_value=SimpleNamespace(id=123)),
                get_chat_member=AsyncMock(return_value=SimpleNamespace(status="administrator",can_post_messages=True)),
                send_message=AsyncMock(return_value=SimpleNamespace(message_id=888)))
            feed=SimpleNamespace(lock=threading.Lock(),connected=True,
                instruments={SYMBOL:{"name":PAIR,"is_otc":True,"payout":90,
                                     "updated_at":datetime.fromtimestamp(now,timezone.utc).isoformat()}},
                last_tick={SYMBOL:{"time":now,"source":"quotes/stream"}},
                add_symbol=lambda *a:None, request_m1_history=lambda *a,**k:None)
            try:
                with patch.object(runtime,"engine",return_value=e), patch.object(runtime.time,"time",return_value=now), \
                     patch.multiple(runtime,_journal=None,_job_lock=None,_lab_task=None,_verified_channel=None,
                                    _channel_checked_at=0,_storage_retry_at=0):
                    context=SimpleNamespace(bot=bot)
                    await runtime.job(context,{"db":database,"quotex_otc_feed":feed})
                    if runtime._lab_task:
                        await runtime._lab_task
                    await runtime.job(context,{"db":database,"quotex_otc_feed":feed})
                    if runtime._lab_task:
                        await runtime._lab_task
                    self.assertEqual(e.get("channel_id"),-1005646475146)
                    self.assertEqual(e.get("activation_notice")["status"],"sent")
                    self.assertEqual(bot.send_message.await_count,1)
                    self.assertEqual(e.status()["recent"],[])
                    self.assertFalse(e.status()["execution_enabled"])
                    self.assertEqual(database.data[CloudJournal.ROOT]["kv"]["channel_id"],-1005646475146)
            finally:
                e.db.close()


if __name__ == "__main__":
    unittest.main()
