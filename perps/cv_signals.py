"""ChainVector signal feed — background poller that maintains the `named` dict.

Replaces the legacy Databento/Coinglass/CoinGecko/Deribit/Coinbase stack with
ChainVector as the sole derived-signals provider. One scheduler thread runs
each task at its own cadence (budgeted ~24 req/min on the Developer tier).

Produced keys (all prefixed btc_ for continuity with the proven signal names):

  From /signals/snapshot (every ~6s):
    btc_spot, btc_sigma_1m_bps,
    btc_mom_score, btc_mom_breadth, btc_mom_dispersion,
    btc_book_imb_d5 / d10 / d20, btc_microprice_tilt_bps,
    btc_whale_score, btc_whale_dir, btc_whale_net_1m_usd, btc_whale_net_5m_usd,
    btc_cascade_score, btc_cascade_side, btc_oi_change_1h_pct,
    btc_funding_oi_weighted, btc_total_oi_usd,
    btc_squeeze_score, btc_squeeze_side, btc_squeeze_direction

  From /regime (30s):
    btc_regime, btc_regime_direction, btc_regime_confidence,
    btc_hurst_15m, btc_variance_ratio, btc_vol_ratio

  From /probability (30s, target=spot, horizon=META_PROB_HORIZON):
    btc_prob_above, btc_prob_ensemble_detail (dict of the six estimators)

  From /volatility (60s):
    btc_vol_gk_ann, btc_vol_yz_ann, btc_vol_percentile,
    btc_expected_move_pct, btc_rsi_14 (fallback), btc_ema20/50/200

  From /indicators 5m EMA9/21 + RSI14 (60s) — the DST engine inputs:
    btc_ema_spread_pct, btc_rsi_14

  From /candles 1m (60s), computed client-side:
    btc_change_1h, btc_range_pos_24h, btc_trend_pct, btc_vwap_dist_pct

  From /risk-index (60s):
    btc_risk_index, btc_risk_label

  From /positioning (60s):
    btc_ls_global, btc_ls_top_position

  From /liquidations/heatmap (300s):
    btc_liq_magnet_up_pct, btc_liq_magnet_down_pct

  From /predictions/edge + /predictions/stability (Kalshi BTC markets; the
  edge scan doubles as market discovery — it lists only OPEN markets with
  minutes_to_close):
    btc_pred_market_id, btc_pred_minutes_to_close, btc_pred_strike,
    btc_pred_stability, btc_pred_momentum, btc_pred_consistency,
    btc_pred_avg_spread, btc_pred_edge, btc_pred_buy_edge, btc_pred_sell_edge,
    btc_pred_market_prob, btc_pred_model_prob

  From /options/implied-probability (optional, --options-engine):
    btc_opt_prob_above, btc_opt_expected_move_pct, btc_opt_skew_25d

Every block carries a freshness timestamp; blocks older than CV_STALE_SEC are
dropped from snapshots so a dead feed reads as MISSING (low confidence), never
as a stale opinion.
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Dict, Optional

from . import config as CFG
from .chainvector import client as cv

logger = logging.getLogger(__name__)


def _f(v) -> Optional[float]:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


class CVSignalFeed:
    """Scheduler thread: polls each ChainVector endpoint at its cadence and
    merges results into a signal dict guarded by a lock."""

    def __init__(self, options_engine: bool = False):
        self._lock = threading.Lock()
        self._blocks: Dict[str, tuple] = {}   # block name -> (ts, {key: value})
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._options_engine = bool(options_engine)
        self._pred_market: Optional[dict] = None   # nearest open Kalshi BTC market
        # task -> (interval, fn); next_run tracked separately
        self._tasks = [
            ("snapshot", CFG.CV_SNAPSHOT_SEC, self._poll_snapshot),
            ("regime", CFG.CV_REGIME_SEC, self._poll_regime),
            ("probability", CFG.CV_PROB_SEC, self._poll_probability),
            ("stability", CFG.CV_STABILITY_SEC, self._poll_stability),
            ("volatility", CFG.CV_VOL_SEC, self._poll_volatility),
            ("indicators", CFG.CV_INDICATORS_SEC, self._poll_indicators),
            ("candles", CFG.CV_CANDLES_SEC, self._poll_candles),
            ("risk", CFG.CV_RISK_SEC, self._poll_risk),
            ("positioning", CFG.CV_POSITIONING_SEC, self._poll_positioning),
            ("edge", CFG.CV_EDGE_SEC, self._poll_edge),
            ("heatmap", CFG.CV_HEATMAP_SEC, self._poll_heatmap),
        ]
        if self._options_engine:
            self._tasks.append(("optprob", CFG.CV_OPTPROB_SEC, self._poll_optprob))
        self._next_run = {name: 0.0 for name, _, _ in self._tasks}

    # ------------------------------------------------------------------
    def start(self) -> None:
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="CVSignalFeed")
        self._thread.start()
        logger.info("[CV-FEED] started (%d polling tasks)", len(self._tasks))

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=3.0)

    def _run(self) -> None:
        # Prime the edge scan first so stability has a target market.
        self._safe("edge", self._poll_edge)
        self._next_run["edge"] = time.time() + float(CFG.CV_EDGE_SEC)
        while not self._stop.is_set():
            now = time.time()
            for name, interval, fn in self._tasks:
                if now >= self._next_run[name]:
                    self._next_run[name] = now + float(interval)
                    self._safe(name, fn)
                    if self._stop.is_set():
                        return
            self._stop.wait(0.5)

    def _safe(self, name: str, fn) -> None:
        try:
            fn()
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[CV-FEED] {name} poll failed: {e}")

    def _put(self, block: str, values: dict) -> None:
        clean = {k: v for k, v in values.items() if v is not None}
        if not clean:
            return
        with self._lock:
            self._blocks[block] = (time.time(), clean)

    # ------------------------------------------------------------------
    def snapshot(self) -> dict:
        """Merged `named` dict of every FRESH signal block."""
        now = time.time()
        named: dict = {}
        with self._lock:
            for _name, (ts, vals) in self._blocks.items():
                if now - ts <= CFG.CV_STALE_SEC:
                    named.update(vals)
        return named

    def spot(self) -> Optional[float]:
        return _f(self.snapshot().get("btc_spot"))

    # ══════════════════════════════════════════════════════════════════
    # Poll tasks
    # ══════════════════════════════════════════════════════════════════
    def _poll_snapshot(self) -> None:
        d = cv.signals_snapshot()
        if not d:
            return
        out: dict = {"btc_spot": _f(d.get("spot")),
                     "btc_sigma_1m_bps": _f(d.get("sigma_1m_bps"))}
        mom = d.get("momentum") or {}
        out["btc_mom_score"] = _f(mom.get("aggregate_score"))
        out["btc_mom_breadth"] = _f(mom.get("breadth_up"))
        out["btc_mom_dispersion"] = _f(mom.get("score_dispersion"))
        book = d.get("book") or {}
        imb = book.get("imbalance") or {}
        out["btc_book_imb_d5"] = _f(imb.get("d5"))
        out["btc_book_imb_d10"] = _f(imb.get("d10"))
        out["btc_book_imb_d20"] = _f(imb.get("d20"))
        out["btc_microprice_tilt_bps"] = _f(book.get("microprice_tilt_bps"))
        wp = d.get("whale_pressure") or {}
        out["btc_whale_score"] = _f(wp.get("pressure_score"))
        out["btc_whale_dir"] = wp.get("direction")
        wins = wp.get("windows") or {}
        out["btc_whale_net_1m_usd"] = _f((wins.get("1m") or {}).get("net_usd"))
        out["btc_whale_net_5m_usd"] = _f((wins.get("5m") or {}).get("net_usd"))
        casc = d.get("cascade_risk") or {}
        out["btc_cascade_score"] = _f(casc.get("risk_score"))
        out["btc_cascade_side"] = casc.get("cascade_side")
        out["btc_oi_change_1h_pct"] = _f(casc.get("oi_change_1h_pct"))
        fund = d.get("funding") or {}
        out["btc_funding_oi_weighted"] = _f(fund.get("oi_weighted"))
        out["btc_total_oi_usd"] = _f(fund.get("total_oi_usd"))
        sq = d.get("squeeze") or {}
        out["btc_squeeze_score"] = _f(sq.get("aggregate_score"))
        out["btc_squeeze_side"] = sq.get("crowded_side")
        out["btc_squeeze_direction"] = sq.get("squeeze_direction")
        self._put("snapshot", out)

    def _poll_regime(self) -> None:
        d = cv.regime()
        if not d:
            return
        inputs = d.get("inputs") or {}
        self._put("regime", {
            "btc_regime": d.get("regime"),
            "btc_regime_direction": d.get("direction"),
            "btc_regime_confidence": _f(d.get("confidence")),
            "btc_hurst_15m": _f(inputs.get("hurst")),
            "btc_variance_ratio": _f(inputs.get("variance_ratio")),
            "btc_vol_ratio": _f(inputs.get("vol_ratio")),
        })

    def _poll_probability(self) -> None:
        spot = self.spot()
        if not spot:
            return
        d = cv.probability(target=spot, horizon=CFG.META_PROB_HORIZON)
        if not d:
            return
        self._put("probability", {
            "btc_prob_above": _f(d.get("ensemble")),
            "btc_prob_ensemble_detail": {
                k: d.get(k) for k in ("gaussian", "markov", "bs_d2",
                                      "mc_gbm", "mc_student_t", "bootstrap")
            },
        })

    def _poll_volatility(self) -> None:
        d = cv.volatility(window="24h", horizon=CFG.META_PROB_HORIZON, percentile=True)
        if not d:
            return
        vols = d.get("vol_annualized") or {}
        reg = d.get("regime") or {}
        em = d.get("expected_move") or {}
        vp = d.get("vol_percentile") or {}
        self._put("volatility", {
            "btc_vol_gk_ann": _f(vols.get("garman_klass")),
            "btc_vol_yz_ann": _f(vols.get("yang_zhang")),
            "btc_vol_percentile": _f(vp.get("percentile")),
            "btc_expected_move_pct": _f(em.get("sigma_pct")),
            "btc_ema20": _f(reg.get("ema_20")),
            "btc_ema50": _f(reg.get("ema_50")),
            "btc_ema200": _f(reg.get("ema_200")),
            # Fallbacks if /regime or /indicators are down:
            "btc_hurst_15m": _f(reg.get("hurst_exponent")),
            "btc_rsi_14": _f(reg.get("rsi_14")),
        })

    def _poll_indicators(self) -> None:
        """5m EMA9/21 spread + RSI14 — exact inputs of the DST engine
        (mirrors the proven build's Coinbase 5m EMA9/21 and RSI-14)."""
        d = cv.indicators(interval="5m", ema_lengths="9,21", length=14, limit=3)
        if not d:
            return
        latest = d.get("latest") or {}
        points = d.get("points") or []
        row = points[-1] if points else latest
        e9 = _f(row.get("ema_9"))
        e21 = _f(row.get("ema_21"))
        spread = None
        if e9 is not None and e21 is not None and e21 > 0:
            spread = (e9 - e21) / e21 * 100.0
        self._put("indicators", {
            "btc_ema_spread_pct": spread,
            "btc_rsi_14": _f(row.get("rsi")),
        })

    def _poll_candles(self) -> None:
        """1m candles (~25h) -> 1h change, 24h range position, medium-term trend
        and VWAP distance — the reversion inputs of the DST + range24h engines."""
        rows = cv.candles_1m(limit=1500)
        if not rows or len(rows) < 90:
            return
        rows = list(reversed(rows))          # newest-first -> oldest-first
        closes = [_f(r.get("close")) for r in rows]
        if closes[-1] is None or closes[-1] <= 0:
            return
        last = closes[-1]
        out: dict = {}
        # 1h change (mean-reversion input; replaces the CoinGecko 1h change)
        if len(closes) >= 61 and closes[-61]:
            out["btc_change_1h"] = (last - closes[-61]) / closes[-61] * 100.0
        # trailing-24h range position: 0 = 24h low, 1 = 24h high
        win = rows[-1440:] if len(rows) >= 1440 else rows
        hi = max(_f(r.get("high")) or 0.0 for r in win)
        lo = min(_f(r.get("low")) or 1e18 for r in win)
        if hi > lo:
            out["btc_range_pos_24h"] = max(0.0, min(1.0, (last - lo) / (hi - lo)))
        # medium-term trend: % return over META_TREND_WINDOW_H
        n = max(60, int(CFG.META_TREND_WINDOW_H * 60))
        base = closes[-n] if len(closes) >= n else closes[0]
        if base:
            out["btc_trend_pct"] = (last - base) / base * 100.0
        # 24h rolling VWAP distance
        pv = vv = 0.0
        for r in win:
            c = _f(r.get("close")) or 0.0
            v = _f(r.get("volume")) or 0.0
            pv += c * v
            vv += v
        if vv > 0:
            vwap = pv / vv
            out["btc_vwap_dist_pct"] = (last - vwap) / vwap * 100.0
        self._put("candles", out)

    def _poll_risk(self) -> None:
        d = cv.risk_index()
        if not d:
            return
        assets = d.get("assets") or []
        row = next((a for a in assets if a.get("symbol") == CFG.CV_SYMBOL),
                   assets[0] if assets else None)
        if not row:
            return
        self._put("risk", {
            "btc_risk_index": _f(row.get("index")),
            "btc_risk_label": row.get("label"),
        })

    def _poll_positioning(self) -> None:
        rows = cv.positioning()
        if not rows:
            return
        out: dict = {}
        for r in rows:
            metric = r.get("metric")
            ratio = _f(r.get("long_short_ratio"))
            if ratio is None:
                continue
            if metric == "global_account" and "btc_ls_global" not in out:
                out["btc_ls_global"] = ratio
            elif metric == "top_position" and "btc_ls_top_position" not in out:
                out["btc_ls_top_position"] = ratio
        self._put("positioning", out)

    def _poll_heatmap(self) -> None:
        d = cv.liquidation_heatmap(window="24h")
        if not d:
            return
        spot = _f(d.get("spot")) or self.spot()
        if not spot:
            return
        out: dict = {}
        up = d.get("max_short_cluster") or {}
        dn = d.get("max_long_cluster") or {}
        if _f(up.get("price")):
            out["btc_liq_magnet_up_pct"] = (float(up["price"]) - spot) / spot * 100.0
        if _f(dn.get("price")):
            out["btc_liq_magnet_down_pct"] = (float(dn["price"]) - spot) / spot * 100.0
        self._put("heatmap", out)

    # ── Prediction markets (Kalshi bid-price stability + model edge) ──
    def _poll_edge(self) -> None:
        """Model-vs-market edge scan across open Kalshi BTC markets. Doubles as
        market DISCOVERY: rows carry minutes_to_close, so the nearest-to-close
        up/down market (CV_PRED_SERIES, default the 15m series) becomes the
        stability/edge target. Recorded confirmation signal: the /probability
        ensemble vs the live YES quote."""
        rows = cv.predictions_edge(venue="kalshi")
        if not rows:
            return
        best = None
        for r in rows:
            mid = str(r.get("market_id") or "")
            ttc = _f(r.get("minutes_to_close"))
            if not mid.startswith(CFG.CV_PRED_SERIES + "-") or ttc is None or ttc < 1.0:
                continue
            if best is None or ttc < best[1]:
                best = (r, ttc)
        if best is None:
            return
        r, ttc = best
        self._pred_market = {"market_id": r.get("market_id"),
                             "strike": _f(r.get("strike"))}
        self._put("edge", {
            "btc_pred_market_id": r.get("market_id"),
            "btc_pred_minutes_to_close": ttc,
            "btc_pred_strike": _f(r.get("strike")),
            "btc_pred_edge": _f(r.get("edge")),
            "btc_pred_buy_edge": _f(r.get("buy_edge")),
            "btc_pred_sell_edge": _f(r.get("sell_edge")),
            "btc_pred_market_prob": _f(r.get("market_prob")),
            "btc_pred_model_prob": _f(r.get("model_prob")),
        })

    def _poll_stability(self) -> None:
        """Kalshi prediction bid-price stability — how confidently the crowd is
        pricing the nearest BTC market right now. stability 0..100 (100 = frozen
        quote, tight spread), momentum −100..+100 (signed repricing speed)."""
        pm = self._pred_market
        if not pm or not pm.get("market_id"):
            return
        d = cv.predictions_stability(pm["market_id"], venue="kalshi")
        if not d:
            return
        # Prefer the 1m window; fall back to 30s / 5m.
        w = d.get("1m") or d.get("30s") or d.get("5m") or {}
        if not w:
            return
        self._put("stability", {
            "btc_pred_stability": _f(w.get("stability_score")),
            "btc_pred_momentum": _f(w.get("momentum_score")),
            "btc_pred_consistency": _f(w.get("consistency")),
            "btc_pred_avg_spread": _f(w.get("avg_spread")),
        })

    def _poll_optprob(self) -> None:
        spot = self.spot()
        if not spot:
            return
        d = cv.options_implied_probability(target=spot, horizon=CFG.META_OPTPROB_HORIZON)
        if not d:
            return
        self._put("optprob", {
            "btc_opt_prob_above": _f(d.get("prob_above")),
            "btc_opt_expected_move_pct": _f(d.get("expected_move_pct")),
            "btc_opt_skew_25d": _f(d.get("skew_25d")),
        })
