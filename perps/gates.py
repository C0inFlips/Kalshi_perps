"""Entry gates — ChainVector vetoes and EV boosts applied to every candidate entry.

Runs AFTER the meta layer says LONG/SHORT (or after a standalone strategy
fires) and BEFORE the order goes out. Each gate is independently
env-configurable (see config.py) and fails OPEN: a missing signal never
blocks a trade, it just contributes nothing.

Gate inventory (all inputs from cv_signals.CVSignalFeed.snapshot()):

  VETOES (block the entry):
    momentum      — futures momentum scorecard strongly AGAINST the trade
                    (|aggregate| >= MOM_VETO_SCORE with breadth confirmation)
    cascade       — liquidation-cascade risk high and the cascade side would
                    dump INTO our direction (long into long-cascade etc.)
    risk_index    — ChainVector composite risk index at extreme stress
    squeeze       — crowded-side unwind points against the trade
    stability     — nearest Kalshi BTC prediction market is churning and
                    repricing fast AGAINST our direction
    prob_floor    — probability-ensemble P(our side) below hard floor

  BOOST (scale size up):
    momentum      — scorecard agrees (|aggregate| >= MOM_BOOST_SCORE)
                    -> size *= MOM_BOOST_MULT
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from . import config as CFG


def _f(v) -> Optional[float]:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


@dataclass
class GateResult:
    allowed: bool
    size_mult: float = 1.0
    vetoes: List[str] = field(default_factory=list)
    boosts: List[str] = field(default_factory=list)
    recorded: Dict = field(default_factory=dict)   # observational context for the trade log


def evaluate_entry(direction: str, named: Dict) -> GateResult:
    """direction: 'long' | 'short'. Returns the combined gate verdict."""
    d = direction.lower()
    sign = 1 if d == "long" else -1
    res = GateResult(allowed=True)

    # ── momentum scorecard: veto strongly-against / boost agreeing ────
    mom = _f(named.get("btc_mom_score"))
    breadth = _f(named.get("btc_mom_breadth"))
    if mom is not None:
        against = mom * sign < 0
        if CFG.MOM_VETO_ENABLED and against and abs(mom) >= CFG.MOM_VETO_SCORE:
            breadth_confirms = True
            if breadth is not None:
                # breadth is fraction of venues bullish; for a bearish tape the
                # confirming breadth is (1 - breadth).
                move_breadth = breadth if mom > 0 else 1.0 - breadth
                breadth_confirms = move_breadth >= CFG.MOM_VETO_BREADTH
            if breadth_confirms:
                res.vetoes.append(
                    f"momentum {mom:+.0f} strongly against {d} (breadth={breadth})")
        if CFG.MOM_BOOST_ENABLED and not against and abs(mom) >= CFG.MOM_BOOST_SCORE:
            res.size_mult *= CFG.MOM_BOOST_MULT
            res.boosts.append(f"momentum {mom:+.0f} agrees -> x{CFG.MOM_BOOST_MULT:.2f}")

    # ── liquidation cascade risk ──────────────────────────────────────
    casc = _f(named.get("btc_cascade_score"))
    casc_side = str(named.get("btc_cascade_side") or "").lower()
    if CFG.CASCADE_VETO_ENABLED and casc is not None and casc >= CFG.CASCADE_VETO_SCORE:
        # A long-side cascade forces sells (price down) -> don't be long into it.
        if (d == "long" and casc_side == "long") or (d == "short" and casc_side == "short"):
            res.vetoes.append(f"cascade risk {casc:.0f} on {casc_side} side")

    # ── composite risk index (market stress kill switch) ──────────────
    risk = _f(named.get("btc_risk_index"))
    if CFG.RISK_VETO_ENABLED and risk is not None and risk >= CFG.RISK_VETO_INDEX:
        res.vetoes.append(f"risk index {risk:.0f} >= {CFG.RISK_VETO_INDEX:.0f} "
                          f"({named.get('btc_risk_label')})")

    # ── funding squeeze: don't fight the unwind ───────────────────────
    sq = _f(named.get("btc_squeeze_score"))
    sq_dir = str(named.get("btc_squeeze_direction") or "").lower()
    if (CFG.SQUEEZE_VETO_ENABLED and sq is not None and sq >= CFG.SQUEEZE_VETO_SCORE
            and sq_dir in ("up", "down")):
        if (d == "long" and sq_dir == "down") or (d == "short" and sq_dir == "up"):
            res.vetoes.append(f"squeeze {sq:.0f} points {sq_dir}, against {d}")

    # ── Kalshi prediction bid-price stability ─────────────────────────
    stab = _f(named.get("btc_pred_stability"))
    pmom = _f(named.get("btc_pred_momentum"))
    if CFG.STABILITY_VETO_ENABLED and stab is not None and stab <= CFG.STABILITY_VETO_MAX:
        # Churning book. Veto only if it's also repricing AGAINST us
        # (pred momentum > 0 = YES/up repricing higher).
        if pmom is not None and pmom * sign < 0 and abs(pmom) >= CFG.STABILITY_VETO_MOM:
            res.vetoes.append(
                f"pred market unstable (stab={stab:.0f}) repricing against ({pmom:+.0f})")

    # ── probability ensemble hard floor ───────────────────────────────
    p_above = _f(named.get("btc_prob_above"))
    if CFG.PROB_FLOOR_ENABLED and p_above is not None:
        p_side = p_above if d == "long" else 1.0 - p_above
        if p_side < CFG.PROB_FLOOR:
            res.vetoes.append(f"P({d})={p_side:.2f} < floor {CFG.PROB_FLOOR:.2f}")

    # ── recorded context (observational; logged with the trade) ───────
    for k in ("btc_pred_edge", "btc_pred_market_prob", "btc_pred_model_prob",
              "btc_pred_stability", "btc_pred_momentum", "btc_prob_above",
              "btc_mom_score", "btc_cascade_score", "btc_risk_index",
              "btc_squeeze_score", "btc_ls_global", "btc_ls_top_position",
              "btc_liq_magnet_up_pct", "btc_liq_magnet_down_pct",
              "btc_vol_percentile", "btc_funding_oi_weighted"):
        if named.get(k) is not None:
            res.recorded[k] = named[k]

    res.allowed = not res.vetoes
    return res
