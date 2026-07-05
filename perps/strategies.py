"""Standalone ChainVector strategies — each behind a --flag, all OFF by default.

Every strategy is a stateless assessor: given the fresh `named` snapshot it
either returns a StrategySignal (direction + stop/tp + size) or None. The
trader owns cooldowns, the entry gates (gates.evaluate_entry runs on every
signal) and execution. Positions open with fixed stop/target exits handled by
the perp manager (`_fixed_exits`), independent of the meta execution engine.

  --momentum      trend-following on the cross-venue momentum scorecard:
                  strong aggregate + broad venue agreement + low dispersion,
                  in a TREND regime. Rides with a wider TP than stop.

  --cascade-fade  fade forced-flow exhaustion: liquidation cascade risk was
                  extreme and momentum has decelerated -> enter AGAINST the
                  cascade side (the flush is spent; mean-reversion bounce).

  --squeeze       position for the funding-squeeze unwind: one side crowded
                  (extreme funding + stretched L/S + OI build) -> enter in
                  the squeeze_direction BEFORE the unwind.

  --whale         follow strong multi-window whale pressure: $100k+ prints
                  hitting one side across venues with 1m and 5m windows
                  aligned -> go with the aggressive flow.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional

from . import config as CFG


def _f(v) -> Optional[float]:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


@dataclass
class StrategySignal:
    strategy: str
    direction: str          # "LONG" | "SHORT"
    stop_pct: float         # unleveraged % stop distance
    tp_pct: float           # unleveraged % take-profit distance
    size: float             # size fraction [0..1]
    reason: str


def assess_momentum(named: Dict) -> Optional[StrategySignal]:
    if not CFG.MOMENTUM_ENABLED:
        return None
    score = _f(named.get("btc_mom_score"))
    breadth = _f(named.get("btc_mom_breadth"))
    disp = _f(named.get("btc_mom_dispersion"))
    if score is None or abs(score) < CFG.MOMENTUM_MIN_SCORE:
        return None
    # Broad agreement in the direction of the move, low venue dispersion.
    if breadth is not None:
        move_breadth = breadth if score > 0 else 1.0 - breadth
        if move_breadth < CFG.MOMENTUM_MIN_BREADTH:
            return None
    if disp is not None and disp > CFG.MOMENTUM_MAX_DISPERSION:
        return None
    # Only chase momentum when the regime supports continuation.
    regime = str(named.get("btc_regime") or "").lower()
    if regime and "trend" not in regime:
        return None
    direction = "LONG" if score > 0 else "SHORT"
    return StrategySignal("MOMENTUM", direction, CFG.MOMENTUM_STOP_PCT, CFG.MOMENTUM_TP_PCT,
                          CFG.MOMENTUM_SIZE,
                          f"scorecard {score:+.0f} breadth={breadth} disp={disp} regime={regime}")


def assess_cascade_fade(named: Dict) -> Optional[StrategySignal]:
    if not CFG.CASCADE_FADE_ENABLED:
        return None
    casc = _f(named.get("btc_cascade_score"))
    side = str(named.get("btc_cascade_side") or "").lower()
    mom = _f(named.get("btc_mom_score"))
    if casc is None or casc < CFG.CASCADE_FADE_MIN_SCORE or side not in ("long", "short"):
        return None
    # Exhaustion requirement: the flush must be decelerating (momentum no longer
    # screaming in the cascade direction) before we fade it.
    if mom is not None and abs(mom) > CFG.CASCADE_FADE_DECEL:
        return None
    # A LONG-side cascade forces sells -> price flushed DOWN -> fade = LONG the bounce.
    direction = "LONG" if side == "long" else "SHORT"
    return StrategySignal("CASCADE-FADE", direction, CFG.CASCADE_FADE_STOP_PCT,
                          CFG.CASCADE_FADE_TP_PCT, CFG.CASCADE_FADE_SIZE,
                          f"cascade {casc:.0f} on {side}s, momentum decelerated ({mom})")


def assess_squeeze(named: Dict) -> Optional[StrategySignal]:
    if not CFG.SQUEEZE_ENABLED:
        return None
    sq = _f(named.get("btc_squeeze_score"))
    direction_hint = str(named.get("btc_squeeze_direction") or "").lower()
    if sq is None or sq < CFG.SQUEEZE_MIN_SCORE or direction_hint not in ("up", "down"):
        return None
    direction = "LONG" if direction_hint == "up" else "SHORT"
    return StrategySignal("SQUEEZE", direction, CFG.SQUEEZE_STOP_PCT, CFG.SQUEEZE_TP_PCT,
                          CFG.SQUEEZE_SIZE,
                          f"squeeze {sq:.0f} vs crowded {named.get('btc_squeeze_side')} "
                          f"-> unwind {direction_hint}")


def assess_whale(named: Dict) -> Optional[StrategySignal]:
    if not CFG.WHALE_ENABLED:
        return None
    score = _f(named.get("btc_whale_score"))
    net1 = _f(named.get("btc_whale_net_1m_usd"))
    net5 = _f(named.get("btc_whale_net_5m_usd"))
    if score is None or abs(score) < CFG.WHALE_MIN_SCORE:
        return None
    # Require 1m and 5m whale windows to AGREE with the pressure direction
    # (a single burst print doesn't qualify).
    if net1 is not None and net5 is not None:
        if not (net1 * score > 0 and net5 * score > 0):
            return None
    direction = "LONG" if score > 0 else "SHORT"
    return StrategySignal("WHALE", direction, CFG.WHALE_STOP_PCT, CFG.WHALE_TP_PCT,
                          CFG.WHALE_SIZE,
                          f"whale pressure {score:+.0f} net1m={net1} net5m={net5}")


ALL_STRATEGIES = (assess_momentum, assess_cascade_fade, assess_squeeze, assess_whale)


def assess_all(named: Dict) -> Optional[StrategySignal]:
    """First enabled strategy that fires wins (they're mutually rare)."""
    for fn in ALL_STRATEGIES:
        sig = fn(named)
        if sig is not None:
            return sig
    return None
