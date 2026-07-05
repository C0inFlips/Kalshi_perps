"""Meta-layer trading framework — regime-gated ensemble of score engines.

    named -> [ScoreEngine.score() -> EngineScore] -> RegimeGate weights
          -> MetaDecisionLayer (gated blend) -> EV gate -> Kelly size
          -> MetaDecision(action, p_win, size_fraction)

Each engine emits the SAME contract: score in [-1,+1] (+ = up/long) and
confidence in [0,1]. Missing/weak inputs -> low confidence or None (never a
forced call). The regime gate WEIGHTS engines per regime (mixture-of-experts).

Ported from the proven build; engines now read ChainVector-derived keys
(cv_signals.py). New ChainVector-native engines: ProbEngine (probability
ensemble), MomentumEngine (futures momentum scorecard), WhaleEngine and
SqueezeEngine. Hard vetoes live in gates.py and run AFTER decide().
Standalone smoke test: `python -m perps.meta_layer`.
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Dict, List, Optional


# ============================================================ contract
@dataclass
class EngineScore:
    name: str
    score: float                      # [-1,+1], + = UP / long lean
    confidence: float                 # [0,1]
    detail: Dict = field(default_factory=dict)


class ScoreEngine(ABC):
    name: str = "engine"

    @abstractmethod
    def score(self, named: Dict) -> Optional[EngineScore]:
        """Return an EngineScore, or None if this engine has no usable read right now."""
        raise NotImplementedError


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def _fnum(v) -> Optional[float]:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


# ============================================================ engines
class DSTEngine(ScoreEngine):
    """Dempster-Shafer fusion of the four chop-stable mean-reversion signals
    (EMA spread, VWAP distance, 1h change, RSI-14 — all ChainVector-derived)."""
    name = "dst"

    def __init__(self, min_signals: int = 3):
        self.min_signals = min_signals

    def score(self, named: Dict) -> Optional[EngineScore]:
        try:
            from .dempster_shafer import decide
        except Exception:  # noqa: BLE001
            return None
        action, u, d, t, n, det = decide(named, enter=0.0, min_signals=self.min_signals)
        if action == "INSUFFICIENT":
            return None
        return EngineScore(self.name, score=_clamp(u - d, -1, 1),
                           confidence=_clamp(1.0 - t, 0, 1), detail={"n": n, "up": u, "down": d})


class ProbEngine(ScoreEngine):
    """ChainVector Probability Engine — six-estimator ensemble P(spot above
    current price at the meta horizon), from /api/v1/probability with
    target=spot. p=0.5 -> score 0; p=1 -> +1. This is the direct replacement
    for the old Deribit risk-neutral P(up) and carries its own EV weight."""
    name = "prob"

    def score(self, named: Dict) -> Optional[EngineScore]:
        p = _fnum(named.get("btc_prob_above"))
        if p is None:
            return None
        s = _clamp(2.0 * p - 1.0, -1, 1)
        det = {"p_above": p}
        est = named.get("btc_prob_ensemble_detail")
        if isinstance(est, dict):
            det.update({k: v for k, v in est.items() if v is not None})
        return EngineScore(self.name, score=s, confidence=_clamp(abs(s), 0, 1), detail=det)


class OptionProbEngine(ScoreEngine):
    """Options-implied P(above spot) from ChainVector /options/implied-probability
    (Deribit BTC chain, BS/BL/MC/SSVI ensemble). Optional (--options-engine)."""
    name = "optprob"

    def score(self, named: Dict) -> Optional[EngineScore]:
        p = _fnum(named.get("btc_opt_prob_above"))
        if p is None:
            return None
        s = _clamp(2.0 * p - 1.0, -1, 1)
        return EngineScore(self.name, score=s, confidence=_clamp(abs(s), 0, 1),
                           detail={"p_above": p})


class MomentumEngine(ScoreEngine):
    """ChainVector futures momentum scorecard (/api/v1/momentum, via the
    snapshot's momentum block). aggregate_score in [-100,+100] across ~11
    weighted components (EMA/MACD/RSI/OBV/OI-delta/liq-skew/basis...).
    EV WEIGHT when it agrees with the blend; the strong-against VETO is
    enforced in gates.py (MOM_VETO_SCORE)."""
    name = "momentum"

    def __init__(self, scale: float = 60.0):
        self.scale = scale               # |aggregate_score| that maps to full ±1

    def score(self, named: Dict) -> Optional[EngineScore]:
        v = _fnum(named.get("btc_mom_score"))
        if v is None:
            return None
        s = _clamp(v / self.scale, -1, 1)
        conf = _clamp(abs(s), 0, 1)
        breadth = _fnum(named.get("btc_mom_breadth"))
        if breadth is not None:
            # breadth 0.5 = split tape -> halve confidence; 0/1 = unanimous -> full
            conf *= _clamp(2.0 * abs(breadth - 0.5) + 0.5, 0.5, 1.0)
        return EngineScore(self.name, score=s, confidence=conf,
                           detail={"agg": v, "breadth": breadth})


class WhaleEngine(ScoreEngine):
    """Large-trade net aggression (snapshot whale_pressure): pressure_score
    [-100,+100] from $100k+ prints across venues. Short-horizon flow engine."""
    name = "whale"

    def __init__(self, scale: float = 70.0):
        self.scale = scale

    def score(self, named: Dict) -> Optional[EngineScore]:
        v = _fnum(named.get("btc_whale_score"))
        if v is None:
            return None
        s = _clamp(v / self.scale, -1, 1)
        return EngineScore(self.name, score=s, confidence=_clamp(abs(s), 0, 1),
                           detail={"pressure": v, "dir": named.get("btc_whale_dir"),
                                   "net_5m_usd": named.get("btc_whale_net_5m_usd")})


class SqueezeEngine(ScoreEngine):
    """Funding-squeeze setup (snapshot squeeze block): when one side is crowded
    (extreme funding + stretched L/S + OI build), the squeeze fires AGAINST the
    crowd. Score points in squeeze_direction, scaled by aggregate_score/100."""
    name = "squeeze"

    def __init__(self, min_score: float = 25.0):
        self.min_score = min_score       # ignore weak/no-setup readings

    def score(self, named: Dict) -> Optional[EngineScore]:
        v = _fnum(named.get("btc_squeeze_score"))
        direction = named.get("btc_squeeze_direction")
        if v is None or direction not in ("up", "down"):
            return None
        if v < self.min_score:
            return None
        mag = _clamp(v / 100.0, 0, 1)
        s = mag if direction == "up" else -mag
        return EngineScore(self.name, score=s, confidence=mag,
                           detail={"score": v, "direction": direction,
                                   "crowded_side": named.get("btc_squeeze_side")})


class KeyScoreEngine(ScoreEngine):
    """Generic adapter: wrap any single named signal as an engine via
    (key, center, scale, sign)."""

    def __init__(self, name: str, key: str, center: float, scale: float, sign: int = 1):
        self.name = name
        self.key = key
        self.center = center
        self.scale = scale
        self.sign = sign

    def score(self, named: Dict) -> Optional[EngineScore]:
        v = _fnum(named.get(self.key))
        if v is None:
            return None
        s = _clamp(self.sign * (v - self.center) / self.scale, -1, 1)
        return EngineScore(self.name, score=s, confidence=_clamp(abs(s), 0, 1), detail={self.key: v})


class Range24hReversionEngine(ScoreEngine):
    """24-hour range engine (longer-horizon, 2-4h hold), TREND-AWARE.

    Two modes selected by the medium-term trend (`btc_trend_pct`, % over the trailing window):

      RANGE / CHOP (|trend| < trend_thresh):
        Pure reversion — long the 24h lows (strong; backtest +29.6bp@2h / +42.5bp@4h), fade the
        highs (weaker, de-rated). This is the validated edge.

      TREND (|trend| >= trend_thresh):  *** WITH-TREND PULLBACK ***
        Don't fade the trend. Trade the pullback WITH it:
          downtrend -> SHORT the bounce (pos >= bounce_floor)
          uptrend   -> LONG  the dip   (pos <= dip_ceiling)

    Reads `btc_range_pos_24h` (0=24h low, 1=24h high) and `btc_trend_pct`."""

    name = "range24h"

    def __init__(self, long_zone: float = 0.35, short_zone: float = 0.80, short_weight: float = 0.5,
                 trend_thresh: float = 1.0, bounce_floor: float = 0.50, dip_ceiling: float = 0.50,
                 trend_weight: float = 0.7):
        self.long_zone = long_zone
        self.short_zone = short_zone
        self.short_weight = short_weight
        self.trend_thresh = trend_thresh
        self.bounce_floor = bounce_floor
        self.dip_ceiling = dip_ceiling
        self.trend_weight = trend_weight

    def score(self, named: Dict) -> Optional[EngineScore]:
        pos = _fnum(named.get("btc_range_pos_24h"))
        if pos is None:
            return None
        trend = _fnum(named.get("btc_trend_pct")) or 0.0
        mode = "range"
        if trend <= -self.trend_thresh:
            mode = "downtrend_short_bounce"
            if pos >= self.bounce_floor:
                s = -self.trend_weight * _clamp((pos - self.bounce_floor) /
                                                max(1.0 - self.bounce_floor, 1e-9), 0.0, 1.0)
            else:
                s = 0.0
        elif trend >= self.trend_thresh:
            mode = "uptrend_long_dip"
            if pos <= self.dip_ceiling:
                s = self.trend_weight * _clamp((self.dip_ceiling - pos) /
                                               max(self.dip_ceiling, 1e-9), 0.0, 1.0)
            else:
                s = 0.0
        else:
            if pos <= self.long_zone:
                s = _clamp((self.long_zone - pos) / max(self.long_zone, 1e-9), 0.0, 1.0)
            elif pos >= self.short_zone:
                s = -self.short_weight * _clamp((pos - self.short_zone) /
                                                max(1.0 - self.short_zone, 1e-9), 0.0, 1.0)
            else:
                s = 0.0
        return EngineScore(self.name, score=s, confidence=_clamp(abs(s), 0, 1),
                           detail={"btc_range_pos_24h": pos, "btc_trend_pct": trend, "mode": mode})


# ============================================================ regime gate
@dataclass
class Regime:
    label: str                        # "TREND" | "CHOP" | "MIXED"
    weights: Dict[str, float]         # per-engine multiplier
    enter_mult: float = 1.0           # scales the entry threshold


class RegimeGate:
    """Regime classification -> engine weights (mixture-of-experts).

    Primary source: ChainVector /api/v1/regime (`btc_regime` label +
    `btc_regime_confidence`, from Hurst + variance-ratio + ADX + vol-ratio).
    Fallback: raw Hurst thresholds (`btc_hurst_15m`) exactly as the proven
    build. TREND regime trusts momentum/with-trend engines; CHOP trusts the
    mean-reversion stack."""

    def __init__(self, hurst_trend: float = 0.55, hurst_chop: float = 0.45,
                 min_cv_confidence: float = 0.35,
                 mean_rev_engines=("dst", "prob", "optprob", "range24h", "squeeze"),
                 trend_engines=("momentum", "whale", "range24h")):
        self.hurst_trend = hurst_trend
        self.hurst_chop = hurst_chop
        self.min_cv_confidence = min_cv_confidence
        self.mr = set(mean_rev_engines)
        self.tr = set(trend_engines)

    def classify(self, named: Dict, engine_names: List[str]) -> Regime:
        label = None
        cv_label = str(named.get("btc_regime") or "").lower()
        cv_conf = _fnum(named.get("btc_regime_confidence")) or 0.0
        if cv_label and cv_conf >= self.min_cv_confidence:
            if "trend" in cv_label:
                label = "TREND"
            elif cv_label in ("chop", "mean_revert", "mean-revert", "ranging", "range"):
                label = "CHOP"
            elif cv_label:
                label = "MIXED"
        if label is None:
            h = _fnum(named.get("btc_hurst_15m"))
            h = 0.5 if h is None else h
            if h >= self.hurst_trend:
                label = "TREND"
            elif h <= self.hurst_chop:
                label = "CHOP"
            else:
                label = "MIXED"
        w = {}
        for nm in engine_names:
            if label == "CHOP":
                w[nm] = 1.3 if nm in self.mr else (0.7 if nm in self.tr else 1.0)
            elif label == "TREND":
                w[nm] = 1.0 if nm in self.tr else 0.7
            else:
                w[nm] = 0.9
        enter_mult = {"CHOP": 1.0, "MIXED": 1.4, "TREND": 1.5}.get(label, 1.0)
        return Regime(label=label, weights=w, enter_mult=enter_mult)


# ============================================================ meta decision + sizing
@dataclass
class MetaDecision:
    action: str                       # "LONG" | "SHORT" | "FLAT"
    score: float                      # blended directional score [-1,1]
    p_win: float                      # probability the chosen side is right
    confidence: float
    ev: float                         # expected value (incl. fee), in win/loss units
    size_fraction: float              # fractional-Kelly size [0..max]
    regime: str
    engines: Dict[str, float] = field(default_factory=dict)
    detail: Dict = field(default_factory=dict)


class MetaDecisionLayer:
    def __init__(self, engines: List[ScoreEngine], gate: Optional[RegimeGate] = None,
                 enter_score: float = 0.20, min_confidence: float = 0.25, min_engines: int = 2,
                 avg_win: float = 1.0, avg_loss: float = 1.0, fee: float = 0.10,
                 kelly_fraction: float = 0.5, max_size: float = 1.0,
                 trend_veto: bool = False, trend_key: str = "btc_trend_pct",
                 trend_down_pct: float = -1.0, trend_up_pct: float = 1.0):
        self.engines = engines
        self.gate = gate or RegimeGate()
        self.enter_score = enter_score
        self.min_confidence = min_confidence
        self.min_engines = min_engines
        self.avg_win = avg_win
        self.avg_loss = avg_loss
        self.fee = fee
        self.kelly_fraction = kelly_fraction
        self.max_size = max_size
        # DIRECTIONAL TREND VETO: never fade INTO a strong medium-term trend.
        self.trend_veto = trend_veto
        self.trend_key = trend_key
        self.trend_down_pct = trend_down_pct   # trend <= this -> downtrend -> block LONGs
        self.trend_up_pct = trend_up_pct       # trend >= this -> uptrend  -> block SHORTs

    def decide(self, named: Dict) -> MetaDecision:
        scores = [(e, e.score(named)) for e in self.engines]
        live = [(e.name, s) for e, s in scores if s is not None]
        if len(live) < self.min_engines:
            return MetaDecision("FLAT", 0.0, 0.5, 0.0, 0.0, 0.0, "NA",
                                detail={"reason": f"only {len(live)} engines"})
        regime = self.gate.classify(named, [n for n, _ in live])
        num = den = wsum = 0.0
        eng_scores = {}
        for nm, s in live:
            w = regime.weights.get(nm, 1.0)
            ev_w = w * s.confidence
            num += ev_w * s.score
            den += ev_w
            wsum += w
            eng_scores[nm] = round(s.score, 3)
        blended = num / den if den > 1e-9 else 0.0
        confidence = _clamp(den / max(wsum, 1e-9), 0.0, 1.0)
        p_dir = 0.5 + 0.5 * _clamp(abs(blended), 0, 1) * confidence
        action = "FLAT"
        eff_enter = self.enter_score * regime.enter_mult
        if abs(blended) >= eff_enter and confidence >= self.min_confidence:
            action = "LONG" if blended > 0 else "SHORT"
        # EV gate (fee aware)
        ev = p_dir * self.avg_win - (1.0 - p_dir) * self.avg_loss - self.fee
        size = 0.0
        if action != "FLAT" and ev > 0:
            b = self.avg_win / max(self.avg_loss, 1e-9)
            kelly = (b * p_dir - (1.0 - p_dir)) / b
            size = _clamp(kelly * self.kelly_fraction, 0.0, self.max_size)
            if size <= 0:
                action = "FLAT"
        else:
            action = "FLAT"
        # DIRECTIONAL TREND VETO (last gate)
        detail = {}
        if self.trend_veto and action != "FLAT":
            tr = _fnum(named.get(self.trend_key))
            if tr is not None:
                eng_scores["trend"] = round(tr, 3)
                if action == "LONG" and tr <= self.trend_down_pct:
                    detail["trend_veto"] = f"LONG blocked: downtrend {tr:+.2f}%"
                    action = "FLAT"; size = 0.0
                elif action == "SHORT" and tr >= self.trend_up_pct:
                    detail["trend_veto"] = f"SHORT blocked: uptrend {tr:+.2f}%"
                    action = "FLAT"; size = 0.0
        return MetaDecision(action, round(blended, 3), round(p_dir, 3), round(confidence, 3),
                            round(ev, 3), round(size, 3), regime.label, engines=eng_scores,
                            detail=detail)


def default_engines(options_engine: bool = False,
                    whale_engine: bool = True,
                    squeeze_engine: bool = True) -> List[ScoreEngine]:
    """The default --meta engine set (all ChainVector-fed)."""
    engines: List[ScoreEngine] = [
        DSTEngine(),
        ProbEngine(),
        MomentumEngine(),
        Range24hReversionEngine(),
    ]
    if whale_engine:
        engines.append(WhaleEngine())
    if squeeze_engine:
        engines.append(SqueezeEngine())
    if options_engine:
        engines.append(OptionProbEngine())
    return engines


if __name__ == "__main__":
    meta = MetaDecisionLayer(default_engines(), avg_win=1.5, avg_loss=1.0, fee=0.1)
    up_state = {"btc_vwap_dist_pct": -1.0, "btc_change_1h": -0.6, "btc_range_pos_24h": 0.1,
                "btc_rsi_14": 22, "btc_prob_above": 0.61, "btc_mom_score": 35.0,
                "btc_hurst_15m": 0.40}
    print("flushed/oversold ->", meta.decide(up_state))
    dn_state = {"btc_vwap_dist_pct": 1.2, "btc_change_1h": 0.7, "btc_range_pos_24h": 0.95,
                "btc_rsi_14": 78, "btc_prob_above": 0.38, "btc_mom_score": -42.0,
                "btc_hurst_15m": 0.40}
    print("stretched/overbought ->", meta.decide(dn_state))
