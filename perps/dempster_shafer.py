"""Dempster-Shafer evidence fusion for a LONG/SHORT decision.

Frame of discernment Θ = {UP, DOWN}. Focal elements: {UP}, {DOWN}, Θ (uncertainty).
Each signal is an INDEPENDENT source that assigns mass to {UP}/{DOWN}/Θ based on:
  - its direction sign (ic_sign): +1 = bullish-when-high, -1 = bearish-when-high
    (mean-reverting),
  - how far the current value sits from its neutral center (scaled), and
  - a reliability weight (~ |historical IC|, the max mass it can commit; the
    rest -> Θ).
All sources are fused with Dempster's rule; the decision uses belief(UP) vs
belief(DOWN).

Signal set: the four CHOP-stable mean-reverting signals from the proven build's
split-half regime scans (everything else flipped sign out-of-sample). Sources
are now ChainVector-derived (see cv_signals.py) but semantically identical:
  btc_ema_spread_pct  — 5m EMA9/21 spread %   (was Coinbase bars)
  btc_vwap_dist_pct   — 24h VWAP distance %   (was Coinbase bars)
  btc_change_1h       — 1h price change %     (was CoinGecko)
  btc_rsi_14          — 5m RSI-14             (was Coinbase bars)
"""
from __future__ import annotations

from typing import Dict, List, Optional, Tuple


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


# (key, center, scale, ic_sign, max_weight)
# Weights = conservative min(|IC_h1|, |IC_h2|) within the chop regime.
DEFAULT_SIGNALS: List[Tuple[str, float, float, int, float]] = [
    ("btc_ema_spread_pct",  0.0,  0.15, -1, 0.15),   # chop IC -0.15/-0.31 (stable)
    ("btc_vwap_dist_pct",   0.0,  0.80, -1, 0.10),   # chop IC -0.19/-0.09 (stable)
    ("btc_change_1h",       0.0,  0.60, -1, 0.07),   # chop IC -0.05/-0.17 (stable)
    ("btc_rsi_14",         50.0, 22.00, -1, 0.07),   # chop IC -0.06/-0.06 (stable)
]


def signal_mass(value: float, center: float, scale: float, ic_sign: int,
                w: float) -> Tuple[float, float, float]:
    """Return (m_up, m_down, m_theta) for one source."""
    lean = ic_sign * _clamp((value - center) / scale, -1.0, 1.0)
    up = w * max(lean, 0.0)
    dn = w * max(-lean, 0.0)
    return up, dn, 1.0 - up - dn


def combine(a: Tuple[float, float, float],
            b: Tuple[float, float, float]) -> Tuple[float, float, float]:
    """Dempster's rule of combination on the binary frame {UP, DOWN} + Θ."""
    au, ad, at = a
    bu, bd, bt = b
    k = au * bd + ad * bu                 # conflict
    K = 1.0 / (1.0 - k) if k < 0.999999 else 1.0
    u = K * (au * bu + au * bt + at * bu)
    d = K * (ad * bd + ad * bt + at * bd)
    t = K * (at * bt)
    return (u, d, t)


def fuse(named: Dict, signals: Optional[List] = None) -> Tuple[Tuple[float, float, float], int, list]:
    """Fuse all available signals. Returns ((up,down,theta), n_used, details)."""
    sigs = signals if signals is not None else DEFAULT_SIGNALS
    m = (0.0, 0.0, 1.0)                    # vacuous belief (all uncertainty)
    used = 0
    details = []
    for key, center, scale, sgn, w in sigs:
        v = named.get(key)
        if v is None:
            continue
        try:
            v = float(v)
        except (TypeError, ValueError):
            continue
        sm = signal_mass(v, center, scale, sgn, w)
        if sm[0] == 0.0 and sm[1] == 0.0:
            continue                       # no directional evidence from this source
        m = combine(m, sm)
        used += 1
        details.append((key, round(sm[0] - sm[1], 3)))
    return m, used, details


def decide(named: Dict, enter: float = 0.15, min_signals: int = 3,
           signals: Optional[List] = None):
    """Return (action, up, down, theta, n_used, details). action in NONE/LONG/SHORT.
    LONG when belief(UP)-belief(DOWN) >= enter; SHORT for the mirror."""
    (u, d, t), n, details = fuse(named, signals)
    if n < min_signals:
        return ("INSUFFICIENT", u, d, t, n, details)
    diff = u - d
    if diff >= enter:
        return ("LONG", u, d, t, n, details)
    if -diff >= enter:
        return ("SHORT", u, d, t, n, details)
    return ("NONE", u, d, t, n, details)
