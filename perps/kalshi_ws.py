"""Kalshi margin (perps) WebSocket client — real-time mark price.

Streams the `ticker` channel for the BTC perp market so the trade manager can
read a live Kalshi price WITHOUT polling the REST API (no rate-limit pressure)
and WITHOUT depending on the CME feed (works 24/7, even when CME is closed).

Connection (per https://docs.kalshi.com/margin-ws/websockets/websocket-connection):
    Demo : wss://external-api-margin-ws.demo.kalshi.co/trade-api/ws/v2/margin
    Prod : wss://external-api-margin-ws.kalshi.com/trade-api/ws/v2/margin
Authentication is required during the handshake — the same RSA-PSS scheme as
REST (sign ``timestamp_ms + "GET" + "/trade-api/ws/v2/margin"`` and pass the
KALSHI-ACCESS-* headers).

Subscribe message:
    {"id": 1, "cmd": "subscribe",
     "params": {"channels": ["ticker"], "market_ticker": "<TICKER>",
                "send_initial_snapshot": true}}

`ticker` payload (msg) provides: price (last), bid, ask, reference_price,
settlement_mark_price, liquidation_mark_price, funding_rate, ts_ms. Messages are
coalesced to at most one per market per second.
"""
from __future__ import annotations

import json
import logging
import threading
import time
from collections import deque
from typing import List, Optional, Tuple

try:
    import websocket  # websocket-client
except ImportError:  # pragma: no cover
    websocket = None  # type: ignore

from .kalshi_client import KalshiPerpsClient, parse_fp

logger = logging.getLogger(__name__)

_WS_HOSTS = {
    "demo": "wss://external-api-margin-ws.demo.kalshi.co",
    "prod": "wss://external-api-margin-ws.kalshi.com",
}
_WS_PATH = "/trade-api/ws/v2/margin"


class KalshiPerpWS:
    """Threaded WebSocket client that maintains the latest ticker snapshot."""

    def __init__(self, client: KalshiPerpsClient, ticker: str, env: str = "demo",
                 channels: Tuple[str, ...] = ("ticker", "trade")):
        self.client = client
        self.ticker = ticker
        self.env = env
        self.channels = tuple(channels)
        self.url = _WS_HOSTS.get(env, _WS_HOSTS["demo"]) + _WS_PATH

        self._lock = threading.Lock()
        self.bid: Optional[float] = None        # perp $ (4dp)
        self.ask: Optional[float] = None
        self.last: Optional[float] = None
        self.bid_sz: float = 0.0
        self.ask_sz: float = 0.0
        # Order Flow Imbalance (OFI, Cont-Kukanov-Stoikov top-of-book): tracks the NET change
        # in best bid vs ask depth (demand added/supply removed) — a dynamic flow measure,
        # distinct from the static bid/ask size ratio. Best-documented short-term predictor.
        self._ofi_prev: Tuple = (None, None, None, None)   # prev (bid, ask, bid_sz, ask_sz)
        self._ofi_buf: deque = deque()                     # (ts, ofi_increment)
        self.reference_price: Optional[float] = None
        self.settlement_mark: Optional[float] = None
        self.liquidation_mark: Optional[float] = None
        self.funding_rate: Optional[float] = None
        self._last_update_ts: float = 0.0
        # Trade-channel telemetry (diagnose CVD liveness)
        self._trades_recv: int = 0
        self._trades_dropped: int = 0
        self._trade_schema_logged: bool = False
        # Recent public trades for CVD reconstruction: (ts_sec, perp_price, size, side)
        self._trade_q: deque = deque(maxlen=2000)
        # Separate rolling buffer for CVD that is NEVER drained (drain_trades empties
        # _trade_q for the backup feed; this keeps a window for cvd() at all times).
        self._cvd_buf: deque = deque(maxlen=400)  # (size, side)

        self._ws: Optional["websocket.WebSocketApp"] = None
        self._thread: Optional[threading.Thread] = None
        self._stop = threading.Event()
        self._cmd_id = 0
        self._connected = False

    # ------------------------------------------------------------------
    def _auth_headers(self) -> list:
        ts_ms = str(int(time.time() * 1000))
        sig = self.client._sign(ts_ms, "GET", _WS_PATH)
        return [
            f"KALSHI-ACCESS-KEY: {self.client.key_id}",
            f"KALSHI-ACCESS-SIGNATURE: {sig}",
            f"KALSHI-ACCESS-TIMESTAMP: {ts_ms}",
        ]

    # ------------------------------------------------------------------
    def start(self) -> bool:
        if websocket is None:
            logger.error("[KALSHI-WS] websocket-client not installed — cannot start WS")
            return False
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, daemon=True, name="KalshiWS")
        self._thread.start()
        logger.info(f"[KALSHI-WS] starting -> {self.url} ({self.ticker})")
        return True

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                self._ws = websocket.WebSocketApp(
                    self.url,
                    header=self._auth_headers(),
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                )
                # ping every 10s keeps the connection alive
                self._ws.run_forever(ping_interval=10, ping_timeout=5)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI-WS] run_forever error: {e}")
            self._connected = False
            if self._stop.is_set():
                break
            time.sleep(3.0)  # reconnect backoff
            logger.info("[KALSHI-WS] reconnecting...")

    # ------------------------------------------------------------------
    def _on_open(self, ws) -> None:
        self._connected = True
        self._cmd_id += 1
        sub = {
            "id": self._cmd_id,
            "cmd": "subscribe",
            "params": {
                "channels": list(self.channels),
                "market_ticker": self.ticker,
                "send_initial_snapshot": True,
            },
        }
        ws.send(json.dumps(sub))
        logger.info(f"[KALSHI-WS] connected — subscribed {self.channels} for {self.ticker}")

    def _on_message(self, ws, message: str) -> None:
        try:
            data = json.loads(message)
        except (ValueError, TypeError):
            return
        mtype = data.get("type")
        if mtype == "ticker":
            self._handle_ticker(data.get("msg", {}))
        elif mtype == "trade":
            self._handle_trade(data.get("msg", {}))
        elif mtype == "error":
            logger.warning(f"[KALSHI-WS] error msg: {data.get('msg')}")
        elif mtype == "subscribed":
            logger.info(f"[KALSHI-WS] subscription confirmed: {data.get('msg')}")

    def _handle_ticker(self, msg: dict) -> None:
        if not msg:
            return

        def _nested(key: str) -> Optional[float]:
            obj = msg.get(key)
            if isinstance(obj, dict) and obj.get("price") is not None:
                return parse_fp(obj.get("price"))
            return None

        with self._lock:
            b = parse_fp(msg.get("bid"))
            a = parse_fp(msg.get("ask"))
            p = parse_fp(msg.get("price"))
            if b > 0:
                self.bid = b
            if a > 0:
                self.ask = a
            if p > 0:
                self.last = p
            bsz = parse_fp(msg.get("bid_size_fp"))
            asz = parse_fp(msg.get("ask_size_fp"))
            if bsz > 0:
                self.bid_sz = bsz
            if asz > 0:
                self.ask_sz = asz
            # ---- OFI increment (top-of-book): +demand added / -supply added ----
            if self.bid and self.ask and self.bid_sz > 0 and self.ask_sz > 0:
                pb, pa, pqb, pqa = self._ofi_prev
                if pb is not None and pa is not None:
                    if self.bid > pb:
                        e_b = self.bid_sz
                    elif self.bid == pb:
                        e_b = self.bid_sz - pqb
                    else:
                        e_b = -pqb
                    if self.ask < pa:
                        e_a = self.ask_sz
                    elif self.ask == pa:
                        e_a = self.ask_sz - pqa
                    else:
                        e_a = -pqa
                    now_o = time.time()
                    self._ofi_buf.append((now_o, float(e_b - e_a)))
                    cut = now_o - 300.0
                    while self._ofi_buf and self._ofi_buf[0][0] < cut:
                        self._ofi_buf.popleft()
                self._ofi_prev = (self.bid, self.ask, self.bid_sz, self.ask_sz)
            rp = _nested("reference_price")
            if rp is not None:
                self.reference_price = rp
            sm = _nested("settlement_mark_price")
            if sm is not None:
                self.settlement_mark = sm
            lm = _nested("liquidation_mark_price")
            if lm is not None:
                self.liquidation_mark = lm
            fr = msg.get("funding_rate")
            if isinstance(fr, dict) and fr.get("rate") is not None:
                try:
                    self.funding_rate = float(fr["rate"])
                except (TypeError, ValueError):
                    pass
            self._last_update_ts = time.time()

    def _handle_trade(self, msg: dict) -> None:
        """Buffer a public trade for CVD reconstruction.

        Robust to both documented margin trade schemas:
          - margin-ws/public-trades: {price, count, taker_side, ts_ms}
          - newer/standard:          {yes_price_dollars, no_price_dollars,
                                       count_fp, taker_book_side/taker_outcome_side}
        side: +1 buyer-aggressor, -1 seller-aggressor.
        """
        if not msg:
            return
        self._trades_recv += 1
        # One-shot raw dump so we can confirm the live schema on the next run.
        if not self._trade_schema_logged:
            self._trade_schema_logged = True
            logger.info(f"[KALSHI-WS] first raw TRADE msg keys={sorted(msg.keys())} sample={msg}")
        # price: try every documented field name / scale
        price = parse_fp(msg.get("price"))
        if price <= 0:
            price = parse_fp(msg.get("yes_price_dollars") or msg.get("yes_price")
                             or msg.get("price_dollars"))
        # size: contracts (fixed-point string)
        size = parse_fp(msg.get("count") or msg.get("count_fp")
                        or msg.get("size") or msg.get("trade_size_fp"))
        if price <= 0 or size <= 0:
            self._trades_dropped += 1
            return
        book_side = str(msg.get("taker_book_side") or msg.get("taker_outcome_side")
                        or msg.get("taker_side") or "").lower()
        if book_side in ("bid", "yes", "buy"):
            side = 1
        elif book_side in ("ask", "no", "sell"):
            side = -1
        else:
            side = 0
        ts = msg.get("ts_ms")
        ts_sec = (float(ts) / 1000.0) if ts else time.time()
        with self._lock:
            self._trade_q.append((ts_sec, price, size, side))
            self._cvd_buf.append((size, side))

    def cvd(self, n: int = 50) -> Optional[float]:
        """Signed cumulative volume delta over the last n trades (+buy, -sell),
        from a buffer that is NOT consumed by drain_trades(). None if no trades."""
        with self._lock:
            if not self._cvd_buf:
                return None
            items = list(self._cvd_buf)[-int(n):]
        return float(sum(sz * sd for sz, sd in items))

    def ofi(self, window_sec: float = 30.0) -> Optional[float]:
        """Order Flow Imbalance over the last window_sec seconds. >0 = net buy pressure
        (demand added / supply pulled), <0 = net sell pressure. None if no book updates."""
        with self._lock:
            if not self._ofi_buf:
                return None
            cutoff = time.time() - float(window_sec)
            vals = [incr for ts, incr in self._ofi_buf if ts >= cutoff]
        if not vals:
            return None
        return float(sum(vals))

    def drain_trades(self) -> List[Tuple[float, float, float, int]]:
        """Pop and return all buffered trades: (ts_sec, perp_price, size, side)."""
        with self._lock:
            items = list(self._trade_q)
            self._trade_q.clear()
        return items

    def _on_error(self, ws, error) -> None:
        logger.warning(f"[KALSHI-WS] socket error: {error}")

    def _on_close(self, ws, status_code, msg) -> None:
        self._connected = False
        logger.info(f"[KALSHI-WS] closed (status={status_code} msg={msg})")

    # ------------------------------------------------------------------
    # Accessors
    # ------------------------------------------------------------------
    def is_fresh(self, max_age_sec: float = 5.0) -> bool:
        return (self._last_update_ts > 0
                and (time.time() - self._last_update_ts) <= max_age_sec)

    def mid_perp(self) -> Optional[float]:
        """Best mark in perp-dollar space: mid(bid,ask) -> last -> settlement."""
        with self._lock:
            if self.bid and self.ask and self.ask >= self.bid:
                return 0.5 * (self.bid + self.ask)
            if self.last:
                return self.last
            if self.settlement_mark:
                return self.settlement_mark
            return None

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "bid": self.bid, "ask": self.ask, "last": self.last,
                "reference_price": self.reference_price,
                "settlement_mark": self.settlement_mark,
                "liquidation_mark": self.liquidation_mark,
                "funding_rate": self.funding_rate,
                "age_sec": (time.time() - self._last_update_ts) if self._last_update_ts else None,
            }

    def stop(self) -> None:
        self._stop.set()
        try:
            if self._ws is not None:
                self._ws.close()
        except Exception:  # noqa: BLE001
            pass
        if self._thread is not None:
            self._thread.join(timeout=2.0)
