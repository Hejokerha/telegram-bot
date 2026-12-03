"""Isolated SQLite archive, causal shadow learning, paper lifecycle and outbox."""
import json
import math
from pathlib import Path
import sqlite3
import threading
import time
from statistics import NormalDist
from datetime import datetime

from . import PAIR, SYMBOL, MIN_PAYOUT
from .lab import VERSION, candidates, laboratory, metrics, outcome


def stamp(value):
    if isinstance(value, str) and not value.replace('.', '', 1).isdigit():
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    value = float(value or 0)
    return value / 1000 if value > 1e12 else value


class Engine:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.lock = threading.RLock()
        self.db = sqlite3.connect(str(path), check_same_thread=False, timeout=10)
        self.db.row_factory = sqlite3.Row
        self.db.executescript('''
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS candles (
                ts INTEGER PRIMARY KEY, o REAL, h REAL, l REAL, c REAL, source TEXT);
            CREATE TABLE IF NOT EXISTS ticks (ts REAL PRIMARY KEY, price REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS market (ts REAL PRIMARY KEY, payout REAL, ready INTEGER);
            CREATE TABLE IF NOT EXISTS forecasts (
                id TEXT PRIMARY KEY, entry INTEGER, strategy TEXT, regime TEXT,
                direction TEXT, payout REAL, result TEXT, net REAL, origin TEXT);
            CREATE INDEX IF NOT EXISTS forecasts_cohort ON forecasts(strategy, regime, entry);
            CREATE TABLE IF NOT EXISTS signals (
                entry INTEGER PRIMARY KEY, payload TEXT NOT NULL, status TEXT NOT NULL,
                message_id INTEGER, result TEXT, net REAL, result_delivery TEXT);
        ''')
        # Never retry an ambiguous send on restart (Telegram has no idempotency key).
        self.db.execute("UPDATE signals SET status='delivery_unknown' WHERE status='sending'")
        self.db.execute("UPDATE signals SET result_delivery='unknown' WHERE result_delivery='sending'")
        self.db.commit()
        self.last_lab_bars = 0
        self.last_ingest = {}
        self.journal = None

    def get(self, key, default=None):
        with self.lock:
            row = self.db.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
            return json.loads(row[0]) if row else default

    def set(self, key, value):
        with self.lock, self.db:
            self.db.execute("INSERT OR REPLACE INTO kv VALUES (?,?)", (key, json.dumps(value, allow_nan=False)))

    def ingest(self, symbol, rows, candles, now):
        if symbol != SYMBOL:
            raise ValueError("SPI accepts only verified USD/BRL OTC (BRLUSD_otc)")
        valid, live = [], []
        for row in candles:
            try:
                ts = stamp(row.get("bucket_ts", row.get("time", 0)))
                o, h, l, c = (float(row[k]) for k in ("open", "high", "low", "close"))
                if ts != int(ts // 60)*60 or ts <= 0 or ts + 60 > now - 2:
                    continue
                if not all(math.isfinite(v) and v > 0 for v in (o, h, l, c)) or not l <= min(o,c) <= max(o,c) <= h:
                    continue
                source = str(row.get("source", "live_ticks"))
                if source not in {"history/load", "extension_m1_history"}:
                    # A partial minute after reconnect must never become a full OHLC bar.
                    continue  # Rebuild live bars only from SPI's quotes/stream archive below.
                valid.append((int(ts), o, h, l, c, source))
            except (TypeError, ValueError, KeyError, OverflowError):
                continue
        # The adapter supplies only quotes/stream rows, never history-derived ticks.
        for row in rows:
            try:
                ts, price = stamp(row[0]), float(row[1])
                if now - 240 <= ts <= now + 1 and math.isfinite(price) and price > 0:
                    live.append((ts, price))
            except (TypeError, ValueError, IndexError, OverflowError):
                continue
        with self.lock, self.db:
            # Freeze the first validated bar. Corrections cannot rewrite past model evidence.
            self.db.executemany("INSERT OR IGNORE INTO candles VALUES (?,?,?,?,?,?)", valid)
            self.db.executemany("INSERT OR IGNORE INTO ticks VALUES (?,?)", live)
            self.db.execute("DELETE FROM ticks WHERE ts < ?", (now - 86400,))
            self.db.execute("DELETE FROM market WHERE ts < ?", (now - 86400,))
            for bucket in range(int(now//60)*60-240, int((now-2)//60)*60, 60):
                ticks = self.db.execute("SELECT ts,price FROM ticks WHERE ts>=? AND ts<? ORDER BY ts",
                                        (bucket,bucket+60)).fetchall()
                if (len(ticks) >= 12 and ticks[0][0] <= bucket+2 and ticks[-1][0] >= bucket+57
                        and max(b[0]-a[0] for a,b in zip(ticks,ticks[1:])) <= 5):
                    prices = [t[1] for t in ticks]
                    self.db.execute("INSERT OR IGNORE INTO candles VALUES (?,?,?,?,?,?)",
                                    (bucket,prices[0],max(prices),min(prices),prices[-1],"quotes/stream"))
            self.last_ingest = {"at": now, "valid_bars_seen": len(valid), "live_ticks_seen": len(live)}

    def market_sample(self, now, payout, ready):
        with self.lock, self.db:
            self.db.execute("INSERT OR IGNORE INTO market VALUES (?,?,?)", (now,payout,int(ready)))

    def entry_payout(self, entry):
        row = self.db.execute("SELECT payout,ready FROM market WHERE ts>=? AND ts<=? ORDER BY ts LIMIT 1",
                              (entry,entry+3)).fetchone()
        return row[0] if row and row[1] and MIN_PAYOUT <= row[0] <= 100 else None

    def bars(self, before=None, limit=60000):
        with self.lock:
            rows = self.db.execute("SELECT * FROM candles WHERE ts < ? ORDER BY ts DESC LIMIT ?",
                                   (before or time.time(), limit)).fetchall()
        return [dict(r) for r in reversed(rows)]

    def run_lab(self, now):
        bars = self.bars(now - 60)
        if len(bars) < 100 or now - self.get("lab_at", 0) < 3600:
            return self.get("lab", {})
        epoch = self.get("lab_epoch", 0)
        report = laboratory(bars, epoch)
        report["evaluated_at"] = now
        proofs = self.get("cohort_proofs", {})
        for c in report["cohorts"]:
            key = c["strategy"]+":"+c["regime"]
            if c["historical_gate"] and proofs.get(key, {}).get("version") != VERSION:
                # Freeze historical evidence BEFORE collecting independent forward proof.
                proofs[key] = {"cutoff": now, "version": VERSION, "alpha": report["alpha"],
                               "historical_lower": c["holdout"]["wilson_lower"]}
        self.set("cohort_proofs", proofs)
        self.set("lab", report)
        self.set("lab_at", now)
        self.set("lab_epoch", epoch + 1)
        return report

    def boundary_prices(self, entry):
        # Earliest live quote after entry, last live quote before expiry; max 2s tolerance.
        with self.lock:
            a = self.db.execute("SELECT ts,price FROM ticks WHERE ts>=? AND ts<=? ORDER BY ts LIMIT 1",
                                (entry, entry+2)).fetchone()
            b = self.db.execute("SELECT ts,price FROM ticks WHERE ts>=? AND ts<? ORDER BY ts DESC LIMIT 1",
                                (entry+58, entry+60)).fetchone()
        return (a[1], b[1]) if a and b else None

    def resolve(self, now):
        changed_signals = []
        with self.lock, self.db:
            pending = self.db.execute("SELECT * FROM forecasts WHERE result IS NULL AND entry+62<=?", (now,)).fetchall()
            for r in pending:
                prices = self.boundary_prices(r["entry"])
                payout = self.entry_payout(r["entry"])
                if not prices and now < r["entry"]+240:
                    continue
                result = outcome(r["direction"], *prices) if prices and payout is not None else "unresolved"
                net = payout/100 if result == "win" else -1 if result == "loss" else 0
                self.db.execute("UPDATE forecasts SET result=?,net=?,payout=? WHERE id=?", (result, net, payout, r["id"]))
            signals = self.db.execute("SELECT * FROM signals WHERE result IS NULL AND entry+62<=?", (now,)).fetchall()
            for r in signals:
                p = json.loads(r["payload"])
                prices = self.boundary_prices(r["entry"])
                payout = self.entry_payout(r["entry"])
                if not prices and now < r["entry"]+240:
                    continue
                # Ambiguous or late sends must not be advertised as valid published wins.
                result = outcome(p["direction"], *prices) if prices and payout is not None and r["status"] == "sent" else "unresolved"
                net = payout/100 if result == "win" else -1 if result == "loss" else 0
                p["entry_payout"] = payout
                p["entry_price"], p["expiry_price"] = prices if prices else (None, None)
                self.db.execute("UPDATE signals SET result=?,net=?,payload=? WHERE entry=?",
                                (result, net, json.dumps(p), r["entry"]))
                changed_signals.append(r["entry"])
        if self.journal:
            for entry in changed_signals:
                self._sync_signal(entry)

    def _sync_signal(self, entry):
        if self.journal:
            with self.lock:
                row=dict(self.db.execute("SELECT * FROM signals WHERE entry=?",(entry,)).fetchone())
            self.journal.save_signal(row)

    def forward_metrics(self, strategy, regime, before, z=2.576, since=0):
        with self.lock:
            rows = self.db.execute("SELECT entry AS ts,result,net FROM forecasts WHERE strategy=? AND regime=? "
                                   "AND entry<? AND entry>? AND origin=? AND result IS NOT NULL ORDER BY entry",
                                   (strategy, regime, before, since, "forward_shadow:"+VERSION)).fetchall()
        valid=[dict(r) for r in rows if r["result"] in {"win","loss","tie"}]
        m=metrics(valid,z)
        m["unresolved"]=len(rows)-len(valid)
        m["coverage"]=len(valid)/len(rows) if rows else 0
        return m

    def decide(self, now, instrument, fresh):
        current = int(now//60)*60
        # Last CLOSED bar is available now; signal for the following minute,
        # leaving 50+ seconds of publication lead. Same delay as historical lab.
        if not 2 <= now-current <= 10:
            return None
        payout = float(instrument.get("payout", 0) or 0)
        if not fresh or not math.isfinite(payout) or not MIN_PAYOUT <= payout <= 100:
            return None
        bars = self.bars(current, 40)
        if not bars or bars[-1]["ts"] != current-60:
            return None
        entry = current+60
        options = candidates(bars)
        with self.lock, self.db:
            for c in options:
                uid = f"{VERSION}:{entry}:{c['strategy']}:{c['regime']}"
                self.db.execute("INSERT OR IGNORE INTO forecasts VALUES (?,?,?,?,?,?,?,?,?)",
                    (uid, entry, c["strategy"], c["regime"], c["direction"], payout, None, None, "forward_shadow:"+VERSION))
        report = self.get("lab", {})
        if report.get("version") != VERSION or now-report.get("evaluated_at", 0) > 7200:
            return None
        qualified = []
        proofs = self.get("cohort_proofs", {})
        for c in options:
            historical = next((h for h in report.get("cohorts", []) if h["strategy"] == c["strategy"]
                               and h["regime"] == c["regime"] and h["historical_gate"]), None)
            if not historical:
                continue
            proof = proofs.get(c["strategy"]+":"+c["regime"], {})
            if proof.get("version") != VERSION:
                continue
            since = proof["cutoff"]+120
            f = self.forward_metrics(c["strategy"], c["regime"], current, report["z"], since)
            # Spend alpha over sequential forward looks too, not only hourly refits.
            forward_alpha = proof["alpha"] * 6 / (math.pi**2 * (f["n"]+1)**2)
            forward_z = NormalDist().inv_cdf(1-max(1e-15, forward_alpha))
            f = self.forward_metrics(c["strategy"], c["regime"], current, forward_z, since)
            if (f["n"] < 100 or f["effective_n"] < 80 or f["span_days"] < 7
                    or f["coverage"] < .95
                    or f["positive_day_fraction"] < .6
                    or f["wilson_lower"] <= 1/1.85+.02 or f["current_loss_streak"] >= 4):
                continue
            score = min(proof["historical_lower"], f["wilson_lower"])
            qualified.append(dict(c, entry=entry, expiry=entry+60, payout=payout, score=score,
                                  forward=f, pair=PAIR, platform_symbol=SYMBOL, mode="paper", created_at=now))
        return max(qualified, key=lambda c: c["score"]) if qualified else None

    def reserve(self, payload, now):
        if payload.get("platform_symbol") != SYMBOL or payload.get("pair") != PAIR or payload.get("mode") != "paper":
            raise ValueError("SPI identity/mode violation")
        entry = payload["entry"]
        if (entry % 60 or payload["expiry"] != entry+60 or entry-now < 15
                or not MIN_PAYOUT <= payload["payout"] <= 100 or payload["direction"] not in {"CALL", "PUT"}):
            return False
        with self.lock, self.db:
            # At most one signal per target M1 candle, including ambiguous sends.
            if self.db.execute("SELECT 1 FROM signals WHERE entry=?",(entry,)).fetchone():
                return False
            if self.journal and not self.journal.claim_signal(payload):
                return False
            return self.db.execute("INSERT OR IGNORE INTO signals(entry,payload,status) VALUES (?,?,'sending')",
                                   (entry, json.dumps(payload, allow_nan=False))).rowcount == 1

    def delivered(self, entry, message_id, now):
        with self.lock, self.db:
            status = "sent" if now <= entry-15 and message_id is not None else "late_delivery" if message_id else "delivery_unknown"
            self.db.execute("UPDATE signals SET status=?,message_id=? WHERE entry=?", (status,message_id,entry))
        self._sync_signal(entry)

    def result_outbox(self):
        claimed=[]
        with self.lock, self.db:
            rows = self.db.execute("SELECT * FROM signals WHERE status='sent' AND result IS NOT NULL "
                                   "AND result_delivery IS NULL ORDER BY entry LIMIT 5").fetchall()
            for r in rows:
                if self.journal and not self.journal.claim_result(r):
                    self.db.execute("UPDATE signals SET result_delivery='unknown' WHERE entry=?",(r["entry"],))
                    continue
                self.db.execute("UPDATE signals SET result_delivery='sending' WHERE entry=?", (r["entry"],))
                claimed.append(dict(r))
        return claimed

    def result_delivered(self, entry, success):
        with self.lock, self.db:
            self.db.execute("UPDATE signals SET result_delivery=? WHERE entry=?", ("sent" if success else "unknown", entry))
        self._sync_signal(entry)

    def status(self):
        with self.lock:
            n, first, last = self.db.execute("SELECT count(*),min(ts),max(ts) FROM candles").fetchone()
            gaps = self.db.execute("SELECT sum(gap) FROM (SELECT CASE WHEN ts-lag(ts) OVER (ORDER BY ts)>60 "
                                   "THEN (ts-lag(ts) OVER (ORDER BY ts))/60-1 ELSE 0 END gap FROM candles)").fetchone()[0] or 0
            signals = [dict(r) for r in self.db.execute("SELECT entry AS ts,result,net,status FROM signals ORDER BY entry")]
            shadow = self.db.execute("SELECT count(*) FROM forecasts").fetchone()[0]
            recent = [dict(r) for r in self.db.execute("SELECT * FROM signals ORDER BY entry DESC LIMIT 10")]
        report = self.get("lab", {})
        proofs = self.get("cohort_proofs", {})
        forward = {k: self.forward_metrics(*k.split(":"), time.time(), since=p["cutoff"]+120)
                   for k,p in proofs.items() if p.get("version") == VERSION}
        return {"pair": PAIR, "symbol": SYMBOL, "timeframe": "M1", "min_payout": MIN_PAYOUT,
                "execution_enabled": False, "enabled": self.get("enabled", True),
                "channel_id": self.get("channel_id"), "candles": n, "first_bar": first, "last_bar": last,
                "missing_minutes": gaps, "ingest": self.last_ingest, "shadow_forecasts": shadow,
                "published": metrics([r for r in signals if r["status"] == "sent" and r["result"] in {"win","loss","tie"}]),
                "unresolved": sum(r["result"] == "unresolved" for r in signals),
                "delivery_unknown": sum(r["status"] == "delivery_unknown" for r in signals),
                "recent": recent, "lab": report,
                "frozen_historical_proofs": proofs, "independent_forward": forward,
                "live": self.get("live", {}), "storage":self.get("storage",{}),
                "activation_notice":self.get("activation_notice"), "last_error": self.get("last_error")}
