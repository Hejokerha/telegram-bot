"""Adapter to the existing feed and Telegram scheduler; isolated from copy/Octopus."""
import asyncio
from collections import deque
from datetime import datetime, timezone, timedelta
import json
import logging
import math
import os
from pathlib import Path
import re
import threading
import time

from . import PAIR, SYMBOL
from .engine import Engine, stamp

log = logging.getLogger(__name__)
_ticks = deque(maxlen=30000)
_ticks_lock = threading.Lock()
_history = {}
_engine = None
_engine_lock = threading.Lock()
_job_lock = None
_history_at = 0
_lab_task = None
_journal = None
_verified_channel = None
_channel_checked_at = 0
_storage_retry_at = 0
TZ = timezone(timedelta(hours=3))


def record_quote_tick(symbol, ts, price):
    """O(1), no I/O; called ONLY after quotes/stream acceptance, not history."""
    if symbol == SYMBOL:
        with _ticks_lock:
            _ticks.append((ts, price))


def record_history(symbol, bars, now):
    """Capture official OHLC only when already closed at the moment of receipt."""
    if symbol != SYMBOL:
        return
    with _ticks_lock:
        for row in bars:
            try:
                ts = stamp(row.get("bucket_ts", 0))
                if 0 < ts and ts+60 <= now-2:
                    _history.setdefault(int(ts), dict(row))
            except (TypeError,ValueError):
                continue
        if len(_history) > 60000:
            for ts in sorted(_history)[:-60000]:
                _history.pop(ts, None)


def engine():
    global _engine
    with _engine_lock:
        if _engine is None:
            path = os.getenv("SPI_DB_PATH") or str(Path(__file__).resolve().parent.parent / "spi_data" / "intelligence.sqlite3")
            _engine = Engine(path)
        return _engine


def snapshot(namespace, now):
    feed = namespace["quotex_otc_feed"]
    global _history_at
    if now - _history_at > 60:
        feed.add_symbol(SYMBOL)
        feed.request_m1_history(SYMBOL, min_candles=180)
        _history_at = now
    with feed.lock:
        instrument = dict(feed.instruments.get(SYMBOL) or {})
        instruments_count=len(feed.instruments)
        brl_instruments={str(s):{"name":info.get("name"),"payout":info.get("payout"),"is_otc":info.get("is_otc")}
                         for s,info in feed.instruments.items()
                         if "BRL" in (str(s)+str(info.get("name", ""))).upper()}
        tick = dict(feed.last_tick.get(SYMBOL) or {})
        connected = bool(feed.connected)
    identity = bool(instrument.get("is_otc") and
                    re.sub("[^A-Z]", "", str(instrument.get("name", "")).upper()) == "USDBRLOTC")
    try:
        payout = float(instrument.get("payout", 0))
        quote_age = now - stamp(tick.get("time", 0))
        metadata_age = now - stamp(instrument.get("updated_at", 0))
        refresh=getattr(feed,"request_spi_metadata_refresh",None)
        if metadata_age >= 60 and callable(refresh):
            refresh()
        fresh = (identity and connected and tick.get("source") == "quotes/stream"
                 and -.5 <= quote_age <= 3 and 0 <= metadata_age <= 120
                 and math.isfinite(payout) and 85 <= payout <= 100)
    except (TypeError, ValueError, OverflowError):
        fresh, payout, quote_age, metadata_age = False, 0, None, None
    with _ticks_lock:
        ticks = list(_ticks)
        bars = list(_history.values())[-1000:]
    return instrument, ticks, bars if identity else [], fresh, {
        "identity_verified": identity, "connected": connected, "payout": payout,
        "quote_age_seconds": quote_age, "metadata_age_seconds": metadata_age,
        "fresh": fresh, "checked_at": now,
        "instruments_count":instruments_count,"brl_instruments":brl_instruments,
        "history_received_at": getattr(feed, "history_hydration_received_at", {}).get(SYMBOL)}


def collect(namespace, now):
    e = engine()
    instrument, ticks, bars, fresh, health = snapshot(namespace, now)
    e.ingest(SYMBOL, ticks if health["identity_verified"] else [], bars, now)
    e.market_sample(now, health["payout"], fresh)
    e.resolve(now)
    # Persist small diagnostics at most every 15s, not a Firebase read/write loop.
    if now - e.get("live", {}).get("checked_at", 0) >= 15:
        e.set("live", health)
    return instrument, fresh


def durable_store(namespace, now):
    global _journal
    from .cloud import CloudJournal
    e=engine()
    if _journal is None:
        _journal=CloudJournal(namespace["db"],e)
    if not _journal.acquire(now):
        e.set("storage",{"backend":"firebase","namespace":CloudJournal.ROOT,"ready":False,"reason":"another_spi_worker_has_lease"})
        return False
    _journal.restore()
    e.journal=_journal
    return True


def deployment_settings():
    path=Path(__file__).with_name("deployment.json")
    return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


async def bootstrap_channel(context, namespace):
    global _channel_checked_at
    e=engine()
    desired=e.get("channel_id") or os.getenv("SPI_CHANNEL_ID") or deployment_settings().get("channel_id")
    if not desired or _verified_channel == int(desired):
        return
    if time.time()-_channel_checked_at < 60:
        return
    _channel_checked_at=time.time()
    try:
        channel=await configure_channel(context.bot,str(desired),namespace)
        await asyncio.to_thread(_journal.checkpoint,time.time(),True)
        if await asyncio.to_thread(_journal.claim_notice,channel):
            # This is an activation notice, not a prediction or a test trade.
            text=(f"Single Pair Intelligence\nتم تفعيل مختبر USD/BRL OTC على إطار M1.\n"
                  "جمع البيانات والاختبار الأمامي قيد التشغيل. الحد الأدنى للعائد 85%.\n"
                  "لن تُنشر إشارة قبل استيفاء جودة البيانات والأفضلية الإحصائية.\n"
                  "النتائج محاكاة فقط، ولا يوجد تنفيذ صفقات مالية أو مضاعفات.")
            try:
                message=await asyncio.wait_for(context.bot.send_message(chat_id=channel,text=text),timeout=10)
                e.set("activation_notice",{"status":"sent","message_id":message.message_id,"channel":channel,"at":time.time()})
            except Exception as exc:
                e.set("activation_notice",{"status":"delivery_unknown","error":type(exc).__name__,"channel":channel})
    except Exception as exc:
        e.set("last_error","channel_bootstrap:"+str(exc)[:200])
        log.warning("SPI channel validation failed (%s)",type(exc).__name__)


def signal_text(p):
    entry = datetime.fromtimestamp(p["entry"], TZ).strftime("%Y-%m-%d %H:%M:%S")
    expiry = datetime.fromtimestamp(p["expiry"], TZ).strftime("%H:%M:%S")
    strategies = {"trend_pullback":"استئناف الاتجاه بعد تصحيح", "range_rejection":"رفض حدود النطاق",
                  "breakout":"اختراق مستوى سابق", "momentum":"زخم مع الاتجاه"}
    regimes = {"trend_up":"اتجاه صاعد", "trend_down":"اتجاه هابط", "range":"نطاق عرضي", "volatile":"تذبذب مرتفع"}
    return (f"Single Pair Intelligence · اختبار محاكى\n{PAIR} · M1\n"
            f"الاتجاه: {'صعود CALL' if p['direction']=='CALL' else 'هبوط PUT'}\n"
            f"الدخول: {entry} · UTC+3\nالانتهاء: {expiry}\n"
            f"العائد عند النشر: {p['payout']:g}% · بدون مضاعفات\n"
            f"الاستراتيجية: {strategies.get(p['strategy'],p['strategy'])} · الحالة: {regimes.get(p['regime'],p['regime'])}\n"
            f"السبب: {p['reason']}\n"
            f"النتيجة تُقاس افتراضياً بتيكات المنصة، بدون تنفيذ مالي.\nSPI-{p['entry']}")


async def publish(context, e, p, now):
    channel = e.get("channel_id")
    if not channel or not e.get("enabled", True) or not p:
        return
    p = dict(p, channel_id=channel)
    if not await asyncio.to_thread(e.reserve, p, now):
        return
    message_id = None
    try:
        # Do not use the general signal bus, copy dispatcher, or retrying publisher.
        message = await asyncio.wait_for(context.bot.send_message(chat_id=channel, text=signal_text(p)), timeout=10)
        message_id = message.message_id
    except Exception as exc:
        log.warning("SPI publication uncertain (%s); no automatic retry", type(exc).__name__)
        e.set("last_error", "signal_delivery_unknown:" + type(exc).__name__)
    finally:
        await asyncio.to_thread(e.delivered, p["entry"], message_id, time.time())


async def publish_results(context, e):
    for r in await asyncio.to_thread(e.result_outbox):
        p = json.loads(r["payload"])
        label = {"win":"فوز", "loss":"خسارة", "tie":"تعادل", "unresolved":"غير محسومة"}.get(r['result'],r['result'])
        text = (f"SPI-{r['entry']} · نتيجة محاكاة\n{PAIR}\n"
                f"النتيجة: {label} · الصافي: {r['net']:+.2f} وحدة\n"
                f"سعر الدخول: {p.get('entry_price')} · سعر الانتهاء: {p.get('expiry_price')}\n"
                f"العائد المرصود عند الدخول: {p.get('entry_payout')}%\n"
                "unresolved تعني نقص بيانات أو تعذر التحقق، ولا تُحسب فوزاً أو خسارة.")
        ok = False
        try:
            await asyncio.wait_for(context.bot.send_message(chat_id=p["channel_id"], text=text,
                                                           reply_to_message_id=r["message_id"]), timeout=10)
            ok = True
        except Exception as exc:
            log.warning("SPI result delivery uncertain (%s)", type(exc).__name__)
        finally:
            await asyncio.to_thread(e.result_delivered, r["entry"], ok)


def _lab_done(task):
    try:
        task.result()
    except Exception as exc:
        log.exception("SPI laboratory failed")
        engine().set("last_error", "laboratory:" + type(exc).__name__)


async def job(context, namespace):
    global _job_lock, _lab_task, _storage_retry_at
    if os.getenv("SPI_COLLECT_ENABLED", "1").lower() in {"0", "false", "off"}:
        return
    if _job_lock is None:
        _job_lock = asyncio.Lock()
    if _job_lock.locked():
        return
    async with _job_lock:
        try:
            if time.time() < _storage_retry_at:
                return
            e = engine()
            try:
                if not await asyncio.to_thread(durable_store,namespace,time.time()):
                    return
            except Exception:
                _storage_retry_at=time.time()+15
                raise
            instrument, fresh = await asyncio.to_thread(collect, namespace, time.time())
            await bootstrap_channel(context,namespace)
            # Lab is background-only; archive/settlement never waits on fitting.
            if _lab_task is None or _lab_task.done():
                if time.time() - e.get("lab_at", 0) >= 3600:
                    _lab_task = asyncio.create_task(asyncio.to_thread(e.run_lab, time.time()))
                    _lab_task.add_done_callback(_lab_done)
            instrument,_,_,fresh,_=await asyncio.to_thread(snapshot,namespace,time.time())
            p = await asyncio.to_thread(e.decide, time.time(), instrument, fresh)
            if _verified_channel == e.get("channel_id"):
                await publish(context, e, p, time.time())
            await publish_results(context, e)
            before_checkpoint=_journal.last_checkpoint
            await asyncio.to_thread(_journal.checkpoint,time.time())
            if _journal.last_checkpoint != before_checkpoint:
                health=e.get("live",{})
                with e.lock:
                    count=e.db.execute("SELECT count(*) FROM candles").fetchone()[0]
                log.info("SPI heartbeat | pair=USD/BRL_OTC | identity=%s | fresh=%s | payout=%s | candles=%s | channel_verified=%s | durable=firebase",
                         health.get("identity_verified"),health.get("fresh"),health.get("payout"),count,_verified_channel)
                if not health.get("identity_verified"):
                    log.info("SPI instrument diagnosis | instruments=%s | BRL=%s",
                             health.get("instruments_count"),json.dumps(health.get("brl_instruments",{}),ensure_ascii=False))
        except Exception as exc:
            log.exception("SPI isolated job failed")
            try:
                engine().set("last_error", type(exc).__name__)
            except Exception:
                pass


async def run_worker(namespace, bot_factory=None):
    """Independent sender/collector. Never polls Telegram or starts another Application."""
    from types import SimpleNamespace
    if bot_factory is None:
        from telegram import Bot
        bot_factory=Bot
    while True:
        try:
            async with bot_factory(token=namespace["BOT_TOKEN"]) as bot:
                log.info("SPI independent paper worker started (no Telegram polling)")
                context=SimpleNamespace(bot=bot)
                while True:
                    started=time.monotonic()
                    await job(context,namespace)
                    await asyncio.sleep(max(.1,2-(time.monotonic()-started)))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.warning("SPI worker retry (%s)",type(exc).__name__)
            await asyncio.sleep(10)


async def configure_channel(bot, requested, namespace):
    """Resolve canonical chat IDs; never allow aliases of another configured channel."""
    global _verified_channel
    requested = str(requested).strip()
    target = await bot.get_chat(requested if requested.startswith("@") else int(requested))
    if target.type != "channel":
        raise ValueError("يجب تحديد قناة تيليجرام مستقلة")
    if target.id == int(namespace.get("ADMIN_TELEGRAM_ID", 0)):
        raise ValueError("ليست قناة مستقلة")
    for key, value in namespace.items():
        if "CHANNEL" not in key or "ID" not in key or key.startswith("SPI_") or not isinstance(value, (str,int)) or isinstance(value,bool):
            continue
        value = str(value).strip()
        if not (value.startswith("@") or value.startswith("-100")):
            continue
        # Fail closed when an existing channel alias cannot be resolved.
        other_id = (await bot.get_chat(value)).id if value.startswith("@") else int(value)
        if other_id == target.id:
            raise ValueError("هذه القناة مستخدمة حالياً؛ اختر قناة منفصلة")
    me = await bot.get_me()
    member = await bot.get_chat_member(target.id, me.id)
    if member.status not in {"administrator", "creator"} or (member.status == "administrator" and not member.can_post_messages):
        raise ValueError("أضف البوت مسؤولاً للقناة مع صلاحية النشر")
    engine().set("channel_id", target.id)
    _verified_channel=target.id
    return target.id


def summary():
    s = engine().status()
    m = s["published"]
    eligible = sum(c["historical_gate"] for c in s["lab"].get("cohorts", []))
    return (f"Single Pair Intelligence · {PAIR} · M1\n"
            f"جمع البيانات: مستمر · النشر: {'مفعّل' if s['enabled'] else 'موقوف'}\n"
            f"القناة المستقلة: {s['channel_id'] or 'لم تُربط'}\n"
            f"التنفيذ المالي: غير موجود\nالشموع المؤرشفة: {s['candles']} · الدقائق المفقودة: {s['missing_minutes']}\n"
            f"فحص التغذية: {json.dumps(s['live'], ensure_ascii=False)}\n"
            f"فرضيات أمامية: {s['shadow_forecasts']} · مجموعات اجتازت التاريخي: {eligible}\n"
            f"المنشور المحسوم: {m['n']} · فوز {m['wins']} · خسارة {m['losses']} · تعادل {m['ties']}\n"
            f"نسبة النجاح: {m['win_rate']:.1%} · الصافي المحاكى {m['net_units']:+.2f} وحدة\n"
            f"أقصى سلسلة خسارة: {m['max_loss_streak']} · غير محسوم: {s['unresolved']}\n"
            f"خطأ أخير: {s['last_error'] or 'لا يوجد'}\n"
            f"التخزين الدائم: {json.dumps(engine().get('storage',{}),ensure_ascii=False)}\n"
            "الإشارات محجوبة حتى اجتياز التاريخي والاختبار الأمامي الإحصائي.")


async def command(update, context, namespace):
    if not update.effective_user or not namespace["is_admin"](update.effective_user.id):
        return
    if not update.effective_chat or update.effective_chat.type != "private":
        return
    args = list(context.args or [])
    action = args[0].lower() if args else "status"
    try:
        e = engine()
        if action == "channel" and len(args) == 2:
            if any(r["result"] is None for r in e.status()["recent"]):
                raise ValueError("انتظر تسوية الإشارة السابقة قبل تغيير القناة")
            channel = await configure_channel(context.bot, args[1], namespace)
            text = f"تم ربط قناة SPI المستقلة: {channel}. النشر المحاكى مسموح بعد اجتياز البوابات."
        elif action in {"start", "stop"}:
            e.set("enabled", action == "start")
            text = "تم تحديث النشر. جمع البيانات ومتابعة النتائج مستمران."
        elif action == "lab":
            text = json.dumps(e.get("lab", {}), ensure_ascii=False, indent=2)
        elif action == "results":
            text = json.dumps(e.status()["recent"], ensure_ascii=False, indent=2)
        elif action == "status":
            text = await asyncio.to_thread(summary)
        else:
            text = "/spi status\n/spi channel -100…\n/spi start\n/spi stop\n/spi lab\n/spi results"
        if action in {"channel","start","stop"}:
            if not _journal or not _journal.ready:
                raise ValueError("التخزين الدائم غير جاهز؛ أعد المحاولة بعد بدء العامل")
            await asyncio.to_thread(_journal.checkpoint,time.time(),True)
        for start in range(0, len(text), 3800):
            await update.effective_message.reply_text(text[start:start+3800])
    except Exception as exc:
        await update.effective_message.reply_text("تعذر إتمام طلب SPI: " + (str(exc) if isinstance(exc,ValueError) else type(exc).__name__))
