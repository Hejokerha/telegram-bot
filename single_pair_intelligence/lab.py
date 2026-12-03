"""Causal, fixed-rule strategy laboratory; all returns are hypothetical at 85%."""
import math
from collections import defaultdict
from statistics import NormalDist, mean

STRATEGIES = ("trend_pullback", "range_rejection", "breakout", "momentum")
REGIMES = ("trend_up", "trend_down", "range", "volatile")
VERSION = "spi-v1-next-minute-lead"
LOOKBACK = 40


def contiguous(bars):
    return all(b["ts"] - a["ts"] == 60 for a, b in zip(bars, bars[1:]))


def features(bars):
    """Caller supplies only completed bars available at the decision time."""
    if len(bars) < LOOKBACK or not contiguous(bars[-LOOKBACK:]):
        return None
    w = bars[-LOOKBACK:]
    closes = [b["c"] for b in w]
    atr = mean(max(b["h"] - b["l"], abs(b["h"] - a["c"]), abs(b["l"] - a["c"]))
               for a, b in zip(w[-15:-1], w[-14:]))
    if atr <= 0:
        return None
    fast, slow = mean(closes[-5:]), mean(closes[-20:])
    path = sum(abs(b - a) for a, b in zip(closes[-20:-1], closes[-19:]))
    efficiency = abs(closes[-1] - closes[-20]) / path if path else 0
    recent_range = mean(b["h"] - b["l"] for b in w[-3:])
    if recent_range > 2 * atr:
        regime = "volatile"
    elif efficiency > .3 and abs(fast - slow) > .4 * atr:
        regime = "trend_up" if fast > slow else "trend_down"
    else:
        regime = "range"
    return {"atr": atr, "fast": fast, "slow": slow, "regime": regime,
            "resistance": max(b["h"] for b in w[-21:-1]),
            "support": min(b["l"] for b in w[-21:-1])}


def candidates(bars):
    f = features(bars)
    if not f:
        return []
    b, p = bars[-1], bars[-2]
    body, span = b["c"] - b["o"], b["h"] - b["l"]
    atr = f["atr"]
    signals = []
    def add(strategy, direction, reason):
        signals.append({"strategy": strategy, "regime": f["regime"],
                        "direction": direction, "reason": reason,
                        "feature_ts": b["ts"], "version": VERSION})
    if f["regime"] == "trend_up" and p["c"] < p["o"] and body > .2 * atr and b["c"] > p["h"]:
        add("trend_pullback", "CALL", "اتجاه صاعد؛ تصحيح تبعه إغلاق فوق قمة الشمعة السابقة")
    if f["regime"] == "trend_down" and p["c"] > p["o"] and body < -.2 * atr and b["c"] < p["l"]:
        add("trend_pullback", "PUT", "اتجاه هابط؛ تصحيح تبعه إغلاق تحت قاع الشمعة السابقة")
    if f["regime"] == "range" and span > .5 * atr:
        if b["l"] <= f["support"] and b["c"] > f["support"] and min(b["o"], b["c"]) - b["l"] > .5 * span:
            add("range_rejection", "CALL", "رفض دعم النطاق مع ظل سفلي طويل")
        if b["h"] >= f["resistance"] and b["c"] < f["resistance"] and b["h"] - max(b["o"], b["c"]) > .5 * span:
            add("range_rejection", "PUT", "رفض مقاومة النطاق مع ظل علوي طويل")
    if .5 * atr < abs(body) < 1.8 * atr and span and abs(body) / span > .65:
        if b["c"] > f["resistance"] + .1 * atr:
            add("breakout", "CALL", "إغلاق فوق مقاومة الشموع العشرين السابقة")
        if b["c"] < f["support"] - .1 * atr:
            add("breakout", "PUT", "إغلاق تحت دعم الشموع العشرين السابقة")
    if f["regime"] in {"trend_up", "trend_down"} and .25 * atr < abs(body) < atr:
        direction = "CALL" if body > 0 else "PUT"
        if (direction == "CALL") == (f["regime"] == "trend_up"):
            add("momentum", direction, "جسم شمعة متوسط متوافق مع الاتجاه المقاس")
    return signals


def outcome(direction, opened, closed):
    if closed == opened:
        return "tie"
    return "win" if (closed > opened) == (direction == "CALL") else "loss"


def metrics(rows, z=2.576):
    wins = sum(r["result"] == "win" for r in rows)
    losses = sum(r["result"] == "loss" for r in rows)
    ties = sum(r["result"] == "tie" for r in rows)
    n = wins + losses
    p = wins / n if n else 0
    binary = [int(r["result"] == "win") for r in rows if r["result"] in {"win","loss"}]
    # Adjacent regime-conditioned outcomes can cluster; never increase evidence
    # for negative autocorrelation. This is a conservative diagnostic adjustment,
    # not a claim that financial observations are independent/stationary.
    variance = sum((x-p)**2 for x in binary)
    correlations = []
    if variance:
        for lag in range(1,min(11,len(binary))):
            correlations.append(max(0,sum((a-p)*(b-p) for a,b in zip(binary[:-lag],binary[lag:]))/variance))
    effective_n = n / (1+2*sum(correlations))
    q = effective_n
    lower = ((p + z*z/(2*q) - z*math.sqrt(p*(1-p)/q + z*z/(4*q*q))) /
             (1 + z*z/q)) if q else 0
    streak = worst = 0
    for r in rows:
        if r["result"] == "loss":
            streak += 1
            worst = max(worst, streak)
        elif r["result"] == "win":
            streak = 0
    daily = defaultdict(float)
    for r in rows:
        daily[int(r["ts"]//86400)] += r.get("net",.85 if r["result"] == "win" else -1 if r["result"] == "loss" else 0)
    return {"n": n, "wins": wins, "losses": losses, "ties": ties,
            "win_rate": p, "wilson_lower": lower,
            "effective_n": effective_n, "positive_day_fraction": sum(v>0 for v in daily.values())/len(daily) if daily else 0,
            "span_days": (max(r["ts"] for r in rows)-min(r["ts"] for r in rows))/86400 if rows else 0,
            "net_units": sum(r.get("net", .85 if r["result"] == "win" else -1 if r["result"] == "loss" else 0) for r in rows),
            "days": len({int(r["ts"] // 86400) for r in rows}),
            "current_loss_streak": streak, "max_loss_streak": worst}


def laboratory(bars, epoch=0):
    """Freeze features at i, publish in i+1, enter i+2. Never use i+1 OHLC.

    Fixed 60/40 chronological development/holdout split. Strictly future targets
    in the holdout are not used for development. Alpha spending accounts for
    the fixed strategy/regime family AND repeated laboratory updates.
    """
    split = int(len(bars) * .6)
    groups = defaultdict(lambda: [[], []])
    for i in range(LOOKBACK - 1, len(bars) - 2):
        if not contiguous(bars[i-LOOKBACK+1:i+3]):
            continue
        target = bars[i+2]
        for c in candidates(bars[i-LOOKBACK+1:i+1]):
            result = outcome(c["direction"], target["o"], target["c"])
            groups[(c["strategy"], c["regime"])][int(i+2 >= split)].append(
                {"ts": target["ts"], "result": result})
    comparisons = len(STRATEGIES) * len(REGIMES) * 2
    alpha = .01 * 6 / (math.pi**2 * (epoch + 1)**2 * comparisons)
    z = NormalDist().inv_cdf(1 - alpha)
    threshold = 1 / 1.85 + .02
    cohorts = []
    for (strategy, regime), (train, holdout) in sorted(groups.items()):
        a, b = metrics(train, z), metrics(holdout, z)
        eligible = (a["n"] >= 300 and b["n"] >= 200 and a["effective_n"] >= 200 and b["effective_n"] >= 150
                    and a["span_days"] >= 7 and b["span_days"] >= 7
                    and min(a["positive_day_fraction"],b["positive_day_fraction"]) >= .6
                    and min(a["wilson_lower"], b["wilson_lower"]) > threshold)
        cohorts.append({"strategy": strategy, "regime": regime, "development": a,
                        "holdout": b, "historical_gate": eligible})
    return {"version": VERSION, "bars": len(bars), "split_index": split,
            "epoch": epoch, "z": z, "alpha": alpha, "threshold": threshold,
            "payout_assumption": 85, "historical_payout_verified": False,
            "cohorts": cohorts}
