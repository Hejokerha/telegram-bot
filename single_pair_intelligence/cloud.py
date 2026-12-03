"""Durable Firebase journal in a private SPI namespace; no credentials or other roots."""
import hashlib
import json
import time
import uuid

from .lab import VERSION


class CloudJournal:
    ROOT = "single_pair_intelligence_v1"

    def __init__(self, firebase_db, engine):
        self.root = firebase_db.reference(self.ROOT)
        self.engine = engine
        self.owner = uuid.uuid4().hex
        self.lease_until = 0
        self.lease_checked = 0
        self.ready = False
        self.restored = False
        self.cursor = 0
        self.last_checkpoint = 0

    def acquire(self, now):
        if self.ready and now-self.lease_checked < 25 and self.lease_until > now+15:
            return True
        def renew(old):
            old = old if isinstance(old,dict) else {}
            if old.get("owner") != self.owner and old.get("until",0) > now:
                return old
            return {"owner":self.owner,"until":now+90}
        result = self.root.child("lease").transaction(renew)
        self.lease_checked = now
        self.ready = result.get("owner") == self.owner
        self.lease_until = result.get("until",0) if self.ready else 0
        return self.ready

    def restore(self):
        if self.restored:
            return
        meta = self.root.child("meta").get() or {}
        if meta.get("schema",1) != 1:
            raise ValueError("unsupported_spi_cloud_schema")
        tables = {
            "candles":("ts","o","h","l","c","source"),
            "forecasts":("id","entry","strategy","regime","direction","payout","result","net","origin"),
            "signals":("entry","payload","status","message_id","result","net","result_delivery"),
        }
        with self.engine.lock, self.engine.db:
            for table, columns in tables.items():
                query=self.root.child(table)
                if table == "candles":
                    query=query.order_by_key().limit_to_last(60000)
                data=query.get() or {}
                if not isinstance(data,dict):
                    raise ValueError("invalid_spi_cloud_table")
                for row in data.values():
                    if not isinstance(row,dict):
                        continue
                    values=[row.get(c) for c in columns]
                    self.engine.db.execute(f"INSERT OR REPLACE INTO {table} VALUES ({','.join('?' for _ in columns)})",values)
            for key, value in (self.root.child("kv").get() or {}).items():
                self.engine.db.execute("INSERT OR REPLACE INTO kv VALUES (?,?)",(key,json.dumps(value,allow_nan=False)))
            for table, cols in (("ticks",2),("market",3)):
                rows=self.root.child("recent_"+table).get() or []
                if isinstance(rows,list):
                    self.engine.db.executemany(f"INSERT OR IGNORE INTO {table} VALUES ({','.join('?' for _ in range(cols))})",
                                              [r for r in rows if isinstance(r,list) and len(r)==cols])
            self.engine.db.execute("UPDATE signals SET status='delivery_unknown' WHERE status='sending'")
            self.engine.db.execute("UPDATE signals SET result_delivery='unknown' WHERE result_delivery='sending'")
        self.cursor=float(meta.get("checkpoint_at",0))
        self.restored=True

    def checkpoint(self, now, force=False):
        if not self.ready or not self.restored or self.lease_until <= now+10:
            raise RuntimeError("spi_cloud_lease_unavailable")
        if not force and now-self.last_checkpoint < 60:
            return
        updates={"meta/schema":1,"meta/checkpoint_at":now,"meta/version":VERSION}
        with self.engine.lock:
            for r in self.engine.db.execute("SELECT * FROM candles WHERE ts>=? ORDER BY ts",(max(0,self.cursor-300),)):
                updates["candles/"+str(r["ts"])]=dict(r)
            for r in self.engine.db.execute("SELECT * FROM forecasts WHERE entry>=?",(max(0,self.cursor-300),)):
                key=hashlib.sha256(r["id"].encode()).hexdigest()
                updates["forecasts/"+key]=dict(r)
            for r in self.engine.db.execute("SELECT * FROM kv"):
                if r["key"] != "storage":
                    updates["kv/"+r["key"]]=json.loads(r["value"])
            updates["recent_ticks"]=[list(r) for r in self.engine.db.execute(
                "SELECT ts,price FROM ticks WHERE ts>? AND (CAST(ts AS INTEGER)%60<=3 OR CAST(ts AS INTEGER)%60>=57) ORDER BY ts",
                (now-240,))]
            updates["recent_market"]=[list(r) for r in self.engine.db.execute("SELECT * FROM market WHERE ts>?",(now-240,))]
        self.root.update(updates)
        self.cursor=now
        self.last_checkpoint=now
        self.engine.set("storage",{"backend":"firebase", "namespace":self.ROOT,"ready":True,"checkpoint_at":now})

    def claim_signal(self, payload):
        if not self.ready or self.lease_until <= time.time()+15:
            return False
        claim=uuid.uuid4().hex
        value={"entry":payload["entry"],"payload":json.dumps(payload),"status":"sending","claim":claim}
        result=self.root.child("signals").child(str(payload["entry"])).transaction(lambda old: old if old else value)
        return result.get("claim") == claim

    def save_signal(self, row):
        # Narrow transition update preserves a prior durable send/result claim.
        self.root.child("signals").child(str(row["entry"])).update(dict(row))

    def claim_result(self, row):
        claim=uuid.uuid4().hex
        def reserve(old):
            if not old or old.get("result_delivery"):
                return old
            return dict(old,result_delivery="sending",result_claim=claim)
        result=self.root.child("signals").child(str(row["entry"])).transaction(reserve)
        return bool(result and result.get("result_claim")==claim)

    def claim_notice(self, channel):
        claim=uuid.uuid4().hex
        key=str(abs(int(channel)))
        value={"claim":claim,"claimed_at":time.time(),"channel":channel}
        r=self.root.child("activation_notices").child(key).transaction(lambda old: old if old else value)
        return r.get("claim")==claim
