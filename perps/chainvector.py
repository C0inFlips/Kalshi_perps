"""ChainVector API client — the SOLE derived-signals provider for this program.

https://chainvector.com/llms-full.txt

Design:
  * One shared, thread-safe client with per-endpoint TTL caching so pollers
    can call freely without blowing through the per-minute rate limit.
  * Fail-open: any network/API error returns None (a missing signal), never
    raises into the trading loop. A short cooldown engages on 429s.
  * Lazy API-key discovery: if the key lands in os.environ after import
    (e.g. .env loaded later), the client picks it up on first use.
"""
from __future__ import annotations

import logging
import os
import threading
import time
from typing import Any, Dict, List, Optional

import requests

from . import config as CFG

logger = logging.getLogger(__name__)


class ChainVectorClient:
    def __init__(self, api_key: Optional[str] = None):
        self.api_key = (api_key or os.environ.get("CHAINVECTOR_API_KEY", "").strip())
        self.base = CFG.CHAINVECTOR_BASE.rstrip("/")
        self._lock = threading.Lock()
        self._cache: Dict[str, tuple] = {}      # cache_key -> (ts, value)
        self._session = requests.Session()
        if self.api_key:
            self._session.headers["Authorization"] = f"Bearer {self.api_key}"
        self._cooldown_until = 0.0

    # ------------------------------------------------------------------
    @property
    def enabled(self) -> bool:
        """True when an API key is available. Re-checks os.environ lazily so a
        client constructed at import time picks up a key loaded later."""
        if not self.api_key:
            key = os.environ.get("CHAINVECTOR_API_KEY", "").strip()
            if key:
                self.api_key = key
                self._session.headers["Authorization"] = f"Bearer {key}"
        return bool(self.api_key)

    # ------------------------------------------------------------------
    def _get(self, path: str, params: Optional[Dict[str, Any]] = None,
             ttl: float = 10.0, timeout: float = 12.0) -> Optional[Any]:
        """GET {base}{path} with TTL caching. Returns the `data` payload or None."""
        if not self.enabled:
            return None
        now = time.time()
        if now < self._cooldown_until:
            return None
        key = path + "|" + "&".join(f"{k}={v}" for k, v in sorted((params or {}).items()))
        with self._lock:
            hit = self._cache.get(key)
            if hit is not None and (now - hit[0]) < ttl:
                return hit[1]
        try:
            r = self._session.get(self.base + path, params=params or {}, timeout=timeout)
            if r.status_code == 429:
                retry = float(r.headers.get("Retry-After", 5) or 5)
                self._cooldown_until = now + max(retry, 5.0)
                logger.warning(f"[CV] rate limited on {path} — cooling down {retry:.0f}s")
                return None
            body = r.json()
            if not body.get("success", r.ok):
                err = body.get("error", {})
                logger.debug(f"[CV] {path} error: {err.get('code')}: {err.get('message')}")
                return None
            data = body.get("data")
            with self._lock:
                self._cache[key] = (now, data)
            return data
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[CV] {path} failed: {e}")
            return None

    # ══════════════════════════════════════════════════════════════════
    # Composite signal endpoints
    # ══════════════════════════════════════════════════════════════════
    def signals_snapshot(self, symbol: str = None) -> Optional[dict]:
        """/signals/snapshot — spot, vol, momentum, book imbalance, whale pressure,
        cascade risk, funding composite and squeeze gauge in ONE call."""
        return self._get("/signals/snapshot",
                         {"symbol": symbol or CFG.CV_SYMBOL},
                         ttl=max(CFG.CV_SNAPSHOT_SEC - 1.0, 2.0))

    def regime(self, symbol: str = None) -> Optional[dict]:
        """/regime — trending / choppy / quiet / squeeze_setup / cascading."""
        return self._get("/regime", {"symbol": symbol or CFG.CV_SYMBOL},
                         ttl=max(CFG.CV_REGIME_SEC - 2.0, 5.0))

    def momentum(self, symbol: str = None) -> Optional[dict]:
        """/momentum — cross-venue momentum scorecard (also inside the snapshot)."""
        return self._get("/momentum", {"symbol": symbol or CFG.CV_SYMBOL}, ttl=5.0)

    def risk_index(self, symbol: str = None) -> Optional[dict]:
        """/risk-index — the 0-100 market-stress composite."""
        return self._get("/risk-index", {"symbol": symbol or CFG.CV_SYMBOL},
                         ttl=max(CFG.CV_RISK_SEC - 2.0, 10.0))

    # ══════════════════════════════════════════════════════════════════
    # Probability engines
    # ══════════════════════════════════════════════════════════════════
    def probability(self, target: float, horizon: str = None,
                    close_ts: Optional[int] = None, kind: str = "terminal") -> Optional[dict]:
        """/probability — six-estimator ensemble P(above)/P(touch)/P(range)."""
        params: Dict[str, Any] = {
            "symbol": CFG.CV_BAR_SYMBOL, "exchange": CFG.CV_BAR_EXCHANGE,
            "target": target, "kind": kind,
        }
        if close_ts is not None:
            params["close_ts"] = int(close_ts)
        else:
            params["horizon"] = horizon or CFG.META_PROB_HORIZON
        return self._get("/probability", params, ttl=max(CFG.CV_PROB_SEC - 2.0, 5.0))

    def options_implied_probability(self, target: float,
                                    horizon: str = None) -> Optional[dict]:
        """/options/implied-probability — risk-neutral P(above) from the fitted IV smile."""
        return self._get("/options/implied-probability",
                         {"underlying": CFG.CV_SYMBOL, "target": target,
                          "horizon": horizon or CFG.META_OPTPROB_HORIZON},
                         ttl=max(CFG.CV_OPTPROB_SEC - 2.0, 20.0))

    # ══════════════════════════════════════════════════════════════════
    # Bars / indicators / volatility
    # ══════════════════════════════════════════════════════════════════
    def candles_1m(self, limit: int = 1500) -> Optional[List[dict]]:
        """/candles — 1m OHLCV, newest-first (~25h at limit=1500)."""
        return self._get("/candles",
                         {"exchange": CFG.CV_BAR_EXCHANGE, "symbol": CFG.CV_BAR_SYMBOL,
                          "interval": "1m", "limit": limit},
                         ttl=max(CFG.CV_CANDLES_SEC - 5.0, 20.0))

    def indicators(self, interval: str = "5m", ema_lengths: str = "9,21",
                   length: int = 14, limit: int = 3) -> Optional[dict]:
        """/indicators — server-side RSI/EMA/MACD/ATR/Bollinger."""
        return self._get("/indicators",
                         {"exchange": CFG.CV_BAR_EXCHANGE, "symbol": CFG.CV_BAR_SYMBOL,
                          "interval": interval, "indicators": "rsi,ema,boll",
                          "length": length, "ema_lengths": ema_lengths, "limit": limit},
                         ttl=max(CFG.CV_INDICATORS_SEC - 5.0, 20.0))

    def volatility(self, window: str = "24h", horizon: Optional[str] = None,
                   percentile: bool = True) -> Optional[dict]:
        """/volatility — GK/Parkinson/YZ vol battery + Hurst + variance ratio +
        RSI + EMA stack + expected move + vol percentile."""
        params: Dict[str, Any] = {"exchange": CFG.CV_BAR_EXCHANGE,
                                  "symbol": CFG.CV_BAR_SYMBOL, "window": window}
        if horizon:
            params["horizon"] = horizon
        if percentile:
            params["percentile"] = "true"
        return self._get("/volatility", params, ttl=max(CFG.CV_VOL_SEC - 5.0, 20.0))

    # ══════════════════════════════════════════════════════════════════
    # Positioning / liquidations
    # ══════════════════════════════════════════════════════════════════
    def positioning(self) -> Optional[list]:
        """/positioning — exchange-reported global/top-trader long/short ratios."""
        return self._get("/positioning", {"symbol": CFG.CV_SYMBOL},
                         ttl=max(CFG.CV_POSITIONING_SEC - 5.0, 20.0))

    def liquidation_heatmap(self, window: str = "24h") -> Optional[dict]:
        """/liquidations/heatmap — estimated resting stop clusters (magnets)."""
        return self._get("/liquidations/heatmap",
                         {"symbol": CFG.CV_SYMBOL, "window": window},
                         ttl=max(CFG.CV_HEATMAP_SEC - 10.0, 60.0))

    def cascade_risk(self) -> Optional[dict]:
        """/liquidations/cascade-risk — 0-100 'is this turning into a cascade?'."""
        return self._get("/liquidations/cascade-risk", {"symbol": CFG.CV_SYMBOL}, ttl=15.0)

    # ══════════════════════════════════════════════════════════════════
    # Prediction markets (Kalshi bid-price stability + model edge)
    # ══════════════════════════════════════════════════════════════════
    def predictions_markets(self, series: str = None, venue: str = "kalshi",
                            limit: int = 200) -> Optional[list]:
        """/predictions/markets — market metadata (find active BTC markets)."""
        return self._get("/predictions/markets",
                         {"venue": venue, "series": series or CFG.CV_PRED_SERIES,
                          "limit": limit},
                         ttl=max(CFG.CV_MARKETS_SEC - 10.0, 60.0))

    def predictions_stability(self, market_id: str, venue: str = "kalshi",
                              window: Optional[str] = None) -> Optional[dict]:
        """/predictions/stability — quote stability (0-100) + repricing momentum
        (−100..+100) for one market."""
        params: Dict[str, Any] = {"venue": venue, "market_id": market_id}
        if window:
            params["window"] = window
        return self._get("/predictions/stability", params,
                         ttl=max(CFG.CV_STABILITY_SEC - 2.0, 10.0))

    def predictions_edge(self, venue: str = "kalshi", underlying: str = None,
                         market_id: Optional[str] = None, limit: int = 15) -> Optional[list]:
        """/predictions/edge — model ensemble vs live YES quote for every open
        market closing within 24h (or one market at full MC precision)."""
        params: Dict[str, Any] = {"venue": venue,
                                  "underlying": underlying or CFG.CV_SYMBOL,
                                  "limit": limit}
        if market_id:
            params["market_id"] = market_id
        return self._get("/predictions/edge", params,
                         ttl=max(CFG.CV_EDGE_SEC - 5.0, 30.0))

    def predictions_quotes(self, market_id: str, venue: str = "kalshi",
                           limit: int = 5) -> Optional[list]:
        """/predictions/quotes — recent top-of-book YES quotes for one market."""
        return self._get("/predictions/quotes",
                         {"venue": venue, "market_id": market_id, "limit": limit},
                         ttl=15.0)


# Shared singleton used across the program.
client = ChainVectorClient()
