"""Kalshi perps trade manager — order placement, stops, take-profit, liquidation.

Ported UNCHANGED (execution-wise) from the proven build; the legacy maker-ladder
path (unused by the META flow) was removed for clarity. It owns exactly ONE open
perp position at a time and is responsible for:

  * Sizing       — convert a target dollar NOTIONAL into a contract count.
  * Entry        — place a marketable order (live) or simulate a fill (dry-run).
  * Stop loss    — a software stop at ``entry ∓ stop_dollars`` (BTC price move),
                   tighter than the liquidation price so we cut losses early.
  * Take profit  — a software target at ``entry ± target_dollars``.
  * Liquidation  — derived from the market's margin/leverage; we guarantee the
                   software stop fires well before it.
  * Exit         — reduce-only close (live) or simulated close (dry-run), with
                   realized-PnL accounting and CSV trade logging.

Price spaces
------------
The signal stack works in **BTC price dollars** (~$60,000). The Kalshi perp
quotes in **perp dollars** = ``contract_size * BTC_price`` (~$6.00 for a
0.0001-BTC contract). We monitor stops/targets in BTC space and convert to perp
space only when placing orders and computing PnL.

    perp_price  = contract_size * btc_price
    btc_price   = perp_price / contract_size
    account_PnL = sign * (exit_perp - entry_perp) * count   # perp $/contract

Threading: ``open_position`` runs on the decision thread while ``update`` runs
on the monitor thread, so all mutation of ``self.position`` is guarded by
``self._lock``.
"""
from __future__ import annotations

import csv
import datetime as _dt
import logging
import threading
import time
import uuid
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Dict, Optional

from . import config as KC
from .kalshi_client import KalshiPerpsClient, KalshiError, fp_count, fp_dollars, parse_fp

logger = logging.getLogger(__name__)


@dataclass
class PerpPosition:
    direction: str                  # "LONG" | "SHORT"
    count: int                      # contracts (integer unless fractional market)
    contract_size: float            # BTC per contract
    entry_btc: float                # BTC price at entry (monitor space)
    entry_perp: float               # perp fill price (PnL space)
    stop_btc: float
    target_btc: float
    liq_btc: float
    notional: float                 # dollar notional at entry
    margin: float                   # margin committed (collateral)
    leverage: float
    open_ts: float
    reason: str
    order_id: Optional[str] = None
    entry_fee: float = 0.0
    metrics: Dict[str, Any] = field(default_factory=dict)
    last_btc: float = 0.0           # last observed price (for unrealized PnL)
    peak_fav: float = 0.0           # max favorable BTC-$ move so far (for trailing)
    trail_active: bool = False      # trailing profit-lock armed?
    trail_activate: float = 0.0     # per-position trailing activation (BTC-$)
    trail_giveback: float = 0.0     # per-position trailing give-back (BTC-$)
    breakeven_armed: bool = False   # break-even profit-lock engaged (stop moved to entry)


class KalshiPerpManager:
    """Owns one open perp position and its full lifecycle."""

    def __init__(
        self,
        client: Optional[KalshiPerpsClient],
        ticker: str,
        mode: str = "dry",          # "dry" | "live"
        notional_dollars: float = KC.KALSHI_NOTIONAL_DOLLARS,
        target_leverage: float = KC.KALSHI_TARGET_LEVERAGE,
        fee_rate: float = KC.KALSHI_FEE_RATE,
        log_dir: str = KC.KALSHI_LOG_DIR,
    ):
        self.client = client
        self.ticker = ticker
        self.mode = mode
        self.notional_dollars = float(notional_dollars)
        self.target_leverage = float(target_leverage)
        self.fee_rate = float(fee_rate)

        self._lock = threading.RLock()
        self.position: Optional[PerpPosition] = None
        self._last_reconcile_ts: float = 0.0   # throttle for external-position reconciliation

        # Market spec cache
        self.contract_size: float = KC.KALSHI_CONTRACT_SIZE_DEFAULT
        self.price_tick: float = KC.KALSHI_PRICE_TICK
        self.fractional: bool = False
        self._market_cached = False

        # Live Kalshi mark-price cache (drives stop/target monitoring)
        self._mark_cache: Optional[float] = None      # BTC-equivalent
        self._mark_cache_ts: float = 0.0
        self._mark_ttl: float = float(KC.KALSHI_MARK_TTL_SEC)
        # Optional real-time WebSocket mark feed (set by the trader). Preferred
        # over REST polling when fresh.
        self.ws = None
        self._ws_stale_sec: float = float(KC.KALSHI_WS_STALE_SEC)

        # Risk params (margin/liquidation)
        self.liq_ratio_threshold: float = 1.0
        self.maint_margin_rate: float = 0.20      # fallback ~1/5x
        self.initial_margin_mult: float = 1.3

        # Price-velocity buffer for the FAST-REVERSAL detector: (ts, btc_price).
        self._vel_buf = deque(maxlen=400)

        # Realized accounting
        self.realized_total: float = 0.0
        self.fees_total: float = 0.0
        self.trade_count: int = 0
        self.wins: int = 0
        self.losses: int = 0
        self.last_realized_pnl: float = 0.0
        self.last_exit_type: str = ""

        # CSV outputs
        self._log_dir = Path(log_dir)
        self._log_dir.mkdir(parents=True, exist_ok=True)
        self._trades_csv = self._log_dir / KC.KALSHI_TRADES_CSV

        # Try to load real market spec + risk params up front (public endpoints).
        if self.client is not None:
            try:
                self.refresh_market_spec()
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI-MGR] market spec fetch failed: {e} — using defaults")
            try:
                self.refresh_risk_params()
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI-MGR] risk param fetch failed: {e} — using defaults")

    # ------------------------------------------------------------------
    # Market / risk spec
    # ------------------------------------------------------------------
    def refresh_market_spec(self) -> None:
        resp = self.client.get_market(self.ticker)
        m = resp.get("market", resp) if isinstance(resp, dict) else {}
        cs = parse_fp(m.get("contract_size"))
        if cs > 0:
            self.contract_size = cs
        self.fractional = bool(m.get("fractional_trading_enabled", False))
        lev = m.get("leverage_estimate")
        if lev:
            # maintenance margin rate ~= 1 / max_leverage
            try:
                self.maint_margin_rate = 1.0 / float(lev)
            except (TypeError, ZeroDivisionError):
                pass
        self._market_cached = True
        logger.info(f"[KALSHI-MGR] market {self.ticker}: contract_size={self.contract_size} "
                    f"fractional={self.fractional} lev_est={lev} "
                    f"maint_rate={self.maint_margin_rate:.4f}")

    def refresh_risk_params(self) -> None:
        resp = self.client.get_risk_parameters()
        if not isinstance(resp, dict):
            return
        self.liq_ratio_threshold = float(resp.get("liquidation_margin_ratio_threshold",
                                                   self.liq_ratio_threshold))
        imm = resp.get("initial_margin_multiplier", {})
        if isinstance(imm, dict) and self.ticker in imm:
            self.initial_margin_mult = float(imm[self.ticker])
        logger.info(f"[KALSHI-MGR] risk: liq_threshold={self.liq_ratio_threshold} "
                    f"init_margin_mult={self.initial_margin_mult}")

    # ------------------------------------------------------------------
    # Conversions
    # ------------------------------------------------------------------
    def btc_to_perp(self, btc_price: float) -> float:
        return self.contract_size * btc_price

    def perp_to_btc(self, perp_price: float) -> float:
        return perp_price / self.contract_size if self.contract_size else 0.0

    def get_mark_btc(self) -> Optional[float]:
        """Return the live Kalshi mark price as a BTC-equivalent.

        Uses the mid of best bid/ask (falls back to last trade price). Cached
        for ``_mark_ttl`` seconds so the tight monitor loop doesn't hammer REST.
        This is the price we actually trade/liquidate on, so it drives
        stop/target while a position is open. Returns None if the market
        can't be fetched.
        """
        # Prefer the real-time WebSocket mark when fresh (no REST rate limits).
        if self.ws is not None:
            try:
                if self.ws.is_fresh(self._ws_stale_sec):
                    mid = self.ws.mid_perp()
                    if mid and mid > 0:
                        return self.perp_to_btc(mid)
            except Exception:  # noqa: BLE001
                pass
        now = time.time()
        if self._mark_cache is not None and (now - self._mark_cache_ts) < self._mark_ttl:
            return self._mark_cache
        if self.client is None:
            return None
        try:
            resp = self.client.get_market(self.ticker)
            m = resp.get("market", resp) if isinstance(resp, dict) else {}
            bid = parse_fp(m.get("bid"))
            ask = parse_fp(m.get("ask"))
            if bid > 0 and ask > 0:
                mid_perp = 0.5 * (bid + ask)
            else:
                mid_perp = parse_fp(m.get("price"))
            if mid_perp <= 0:
                return self._mark_cache
            btc = self.perp_to_btc(mid_perp)
            self._mark_cache = btc
            self._mark_cache_ts = now
            return btc
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[KALSHI-MGR] mark fetch failed: {e}")
            return self._mark_cache

    def _round_perp_price(self, perp_price: float) -> float:
        tick = self.price_tick or 0.0001
        return round(round(perp_price / tick) * tick, 6)

    # ------------------------------------------------------------------
    # Liquidation math (grounded in /margin/risk_parameters)
    # ------------------------------------------------------------------
    def _liquidation_distance_btc(self, entry_btc: float, leverage: float) -> float:
        """Adverse BTC-price move (dollars) at which the position liquidates.

        With an isolated position opened at the minimum (initial) margin, the
        buffer between initial and maintenance margin is what absorbs losses:

            initial_margin   = notional * maint_rate * initial_mult
            maintenance_margin = notional * maint_rate
            liquidation_loss = notional * maint_rate * (initial_mult - 1)
            liq_move_btc     = entry_btc * maint_rate * (initial_mult - 1)

        If the trader posts MORE than the minimum margin (lower leverage), the
        buffer is larger; we add the extra collateral term so higher leverage =>
        tighter liquidation. We return the conservative (closest) estimate.
        """
        mr = max(self.maint_margin_rate, 1e-6)
        base_buffer_frac = mr * max(self.initial_margin_mult - 1.0, 0.0)
        extra_frac = max(1.0 / max(leverage, 1e-6) - mr, 0.0)
        liq_frac = base_buffer_frac + extra_frac
        return entry_btc * liq_frac

    # ------------------------------------------------------------------
    # Sizing
    # ------------------------------------------------------------------
    def _compute_count(self, btc_price: float, size_mult: float = 1.0) -> int:
        perp_price = self.btc_to_perp(btc_price)
        if perp_price <= 0:
            return 0
        raw = (self.notional_dollars * max(0.0, float(size_mult))) / perp_price
        if self.fractional:
            cnt = round(raw, 2)
            return max(cnt, 0.01)  # fractional min
        cnt = int(round(raw))
        return max(cnt, KC.KALSHI_MIN_CONTRACTS)

    # ------------------------------------------------------------------
    # Live order helpers
    # ------------------------------------------------------------------
    def _live_marketable_order(self, side: str, count: int, ref_btc: float,
                               reduce_only: bool, extra_cross_dollars: float = 0.0) -> Dict[str, Any]:
        """Place a marketable IOC limit order that crosses the spread enough to
        fill while remaining inside the price band. Returns the create response.

        side: "bid" (buy) | "ask" (sell)
        extra_cross_dollars: widen the cross beyond the base (used on close retries to guarantee a
        fill in a fast/wide market).
        """
        cross_perp = self.btc_to_perp(KC.KALSHI_MARKETABLE_CROSS_DOLLARS + max(0.0, extra_cross_dollars))
        ref_perp = self.btc_to_perp(ref_btc)
        bid = ask = 0.0
        try:
            ob = self.client.get_orderbook(self.ticker, depth=1)
            book = ob.get("orderbook", {}) if isinstance(ob, dict) else {}
            bids = book.get("bids") or []
            asks = book.get("asks") or []
            if bids:
                bid = parse_fp(bids[0][0])
            if asks:
                ask = parse_fp(asks[0][0])
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI-MGR] orderbook fetch failed: {e} — using ref price")
        if side == "bid":   # buying — price up to (ask + cross)
            base = ask if ask > 0 else ref_perp
            limit_price = self._round_perp_price(base + cross_perp)
        else:               # selling — price down to (bid - cross)
            base = bid if bid > 0 else ref_perp
            limit_price = self._round_perp_price(max(base - cross_perp, self.price_tick))
        coid = uuid.uuid4().hex
        logger.info(f"[KALSHI-LIVE] {side} {count} {self.ticker} @ limit {limit_price:.4f} "
                    f"(IOC, reduce_only={reduce_only})")
        return self.client.create_order(
            ticker=self.ticker,
            side=side,
            count=fp_count(count),
            price=fp_dollars(limit_price, 4),
            client_order_id=coid,
            time_in_force=KC.KALSHI_TIME_IN_FORCE,
            self_trade_prevention_type="taker_at_cross",
            reduce_only=reduce_only,
        )

    # ------------------------------------------------------------------
    # ADOPT an already-open Kalshi position on startup (reconciliation)
    # ------------------------------------------------------------------
    def adopt_existing_position(self, stop_dollars: float, target_dollars: float) -> bool:
        """If the account already holds a position in this market (e.g. after a
        restart), adopt it into the manager and resume stop/target/liquidation
        monitoring. Stop/target are anchored to the Kalshi entry price using the
        supplied distances. Returns True if a position was adopted."""
        with self._lock:
            if self.position is not None:
                return False
            if self.client is None:
                return False
            try:
                resp = self.client.get_positions(ticker=self.ticker)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI-ADOPT] get_positions failed: {e}")
                return False
            positions = resp.get("positions", []) if isinstance(resp, dict) else []
            pos = None
            for p in positions:
                if p.get("market_ticker") == self.ticker:
                    pos = p
                    break
            if not pos:
                return False
            count_signed = parse_fp(pos.get("position"))
            if abs(count_signed) < (0.01 if self.fractional else 1):
                return False  # flat / dust
            direction = "LONG" if count_signed > 0 else "SHORT"
            count = abs(count_signed) if self.fractional else int(round(abs(count_signed)))
            entry_perp = parse_fp(pos.get("entry_price"))
            if entry_perp <= 0:
                mb = self.get_mark_btc()
                entry_perp = self.btc_to_perp(mb) if mb else 0.0
            if entry_perp <= 0:
                logger.warning("[KALSHI-ADOPT] could not determine entry price — skipping adopt")
                return False

            entry_btc = self.perp_to_btc(entry_perp)
            notional = count * entry_perp
            leverage = min(self.target_leverage, 1.0 / max(self.maint_margin_rate, 1e-6))
            margin = notional / max(leverage, 1e-6)
            liq_dist = self._liquidation_distance_btc(entry_btc, leverage)
            if direction == "LONG":
                stop_btc = entry_btc - stop_dollars
                target_btc = entry_btc + target_dollars
                liq_btc = entry_btc - liq_dist
            else:
                stop_btc = entry_btc + stop_dollars
                target_btc = entry_btc - target_dollars
                liq_btc = entry_btc + liq_dist

            self.position = PerpPosition(
                direction=direction, count=count, contract_size=self.contract_size,
                entry_btc=entry_btc, entry_perp=entry_perp,
                stop_btc=stop_btc, target_btc=target_btc, liq_btc=liq_btc,
                notional=notional, margin=margin, leverage=leverage,
                open_ts=time.time(), reason="META ADOPTED on startup", order_id=None,
                entry_fee=parse_fp(pos.get("fees")),
                metrics={"_fixed_exits": True, "_meta": True}, last_btc=entry_btc,
            )
            unreal = parse_fp(pos.get("unrealized_pnl"))
            logger.warning("=" * 64)
            logger.warning(f"[KALSHI-ADOPT] adopted existing {direction} {count} x {self.ticker} "
                           f"@ entry BTC {entry_btc:.2f} (perp {entry_perp:.4f})  unrealized=${unreal:+.2f}")
            logger.warning(f"  resuming monitoring -> STOP BTC {stop_btc:.2f}  TARGET BTC {target_btc:.2f}  "
                           f"LIQ BTC {liq_btc:.2f}  (stop ${stop_dollars:.0f}/target ${target_dollars:.0f})")
            logger.warning("=" * 64)
            try:
                self._write_trade_row("ADOPT", self.position, exit_btc=None, pnl=None, exit_type=None)
            except Exception:  # noqa: BLE001
                pass
            return True

    # ------------------------------------------------------------------
    # OPEN
    # ------------------------------------------------------------------
    def open_position(self, direction: str, ref_btc_price: float,
                      stop_dollars: float, target_dollars: float,
                      reason: str = "", metrics: Optional[Dict[str, Any]] = None,
                      size_mult: float = 1.0) -> bool:
        """Open a LONG/SHORT perp position. Returns True on success.
        size_mult scales the target notional for this entry (confidence-based sizing)."""
        with self._lock:
            if self.position is not None:
                logger.info("[KALSHI-MGR] open ignored — already in position")
                return False
            if ref_btc_price <= 0:
                logger.warning("[KALSHI-MGR] open ignored — bad ref price")
                return False

            # Execution reference = the live KALSHI mark. Kalshi is what we
            # actually trade and get liquidated on. Fall back to the caller's
            # reference price if the mark can't be fetched.
            mark_btc = self.get_mark_btc()
            exec_btc = mark_btc if (mark_btc and mark_btc > 0) else float(ref_btc_price)

            count = self._compute_count(exec_btc, size_mult=size_mult)
            if count <= 0:
                logger.warning("[KALSHI-MGR] open ignored — computed count <= 0")
                return False

            # --- Leverage / liquidation safety (vs the Kalshi exec price) ---
            notional = count * self.btc_to_perp(exec_btc)
            leverage = min(self.target_leverage, 1.0 / max(self.maint_margin_rate, 1e-6))
            margin = notional / max(leverage, 1e-6)
            liq_dist = self._liquidation_distance_btc(exec_btc, leverage)
            # Ensure the stop is comfortably tighter than liquidation.
            safety = KC.KALSHI_STOP_TO_LIQ_SAFETY
            if liq_dist > 0 and stop_dollars * safety > liq_dist:
                # Reduce leverage so liquidation sits beyond stop*safety.
                need = stop_dollars * safety
                target_frac = need / exec_btc
                base_buffer = self.maint_margin_rate * max(self.initial_margin_mult - 1.0, 0.0)
                extra_needed = max(target_frac - base_buffer, 0.0)
                inv_lev = extra_needed + self.maint_margin_rate
                new_lev = 1.0 / inv_lev if inv_lev > 0 else 1.0
                if new_lev < leverage:
                    logger.warning(f"[KALSHI-MGR] reducing leverage {leverage:.2f}x -> {new_lev:.2f}x "
                                   f"so stop (${stop_dollars:.0f}) stays {safety:.0f}x inside "
                                   f"liquidation (was liq=${liq_dist:.0f})")
                    leverage = max(new_lev, 1.0)
                    margin = notional / max(leverage, 1e-6)
                    liq_dist = self._liquidation_distance_btc(exec_btc, leverage)

            # --- Entry fill ---
            entry_perp = self.btc_to_perp(exec_btc)
            order_id: Optional[str] = None
            entry_fee = 0.0
            if self.mode == "live":
                if self.client is None:
                    logger.error("[KALSHI-MGR] live mode but no client — aborting open")
                    return False
                side = "bid" if direction == "LONG" else "ask"
                try:
                    resp = self._live_marketable_order(side, count, exec_btc,
                                                       reduce_only=False)
                except KalshiError as e:
                    logger.error(f"[KALSHI-LIVE] entry order REJECTED: {e}")
                    return False
                fill_count = parse_fp(resp.get("fill_count"))
                avg_px = parse_fp(resp.get("average_fill_price"))
                order_id = resp.get("order_id")
                if fill_count <= 0 or avg_px <= 0:
                    logger.error(f"[KALSHI-LIVE] entry not filled (fill_count={fill_count}); "
                                 f"resp={resp}")
                    # Best-effort: cancel any resting remainder
                    if order_id:
                        try:
                            self.client.cancel_order(order_id)
                        except Exception:  # noqa: BLE001
                            pass
                    return False
                count = int(fill_count) if not self.fractional else fill_count
                entry_perp = avg_px
                entry_fee = parse_fp(resp.get("average_fee_paid")) * count
                notional = count * entry_perp

            # IMPORTANT: anchor stop/target/liquidation to the actual KALSHI
            # entry price (entry_perp). The monitor thread compares against the
            # live Kalshi MARK (get_mark_btc), so entry, stops, monitoring and
            # P&L are ALL in the same (Kalshi) price frame — fully self-consistent.
            entry_btc = self.perp_to_btc(entry_perp)
            if self.mode != "live":
                # dry-run: simulated fill at the Kalshi mark (+ fee model)
                entry_fee = self.fee_rate * notional
            liq_dist = self._liquidation_distance_btc(entry_btc, leverage)
            if abs(entry_btc - float(ref_btc_price)) > 1.0:
                logger.warning(f"[KALSHI-MGR] entry/feed divergence: Kalshi entry BTC {entry_btc:.2f} "
                               f"vs signal ref {float(ref_btc_price):.2f} "
                               f"(Δ${entry_btc - float(ref_btc_price):+.2f}). "
                               f"Stops/P&L use the Kalshi price.")

            # --- Stop / target / liquidation prices (Kalshi BTC-equiv space) ---
            if direction == "LONG":
                stop_btc = entry_btc - stop_dollars
                target_btc = entry_btc + target_dollars
                liq_btc = entry_btc - liq_dist
            else:
                stop_btc = entry_btc + stop_dollars
                target_btc = entry_btc - target_dollars
                liq_btc = entry_btc + liq_dist

            tr_act = float(KC.KALSHI_TRAILING_ACTIVATE_DOLLARS)
            tr_gb = float(KC.KALSHI_TRAILING_GIVEBACK_DOLLARS)
            pos = PerpPosition(
                direction=direction, count=count, contract_size=self.contract_size,
                entry_btc=entry_btc, entry_perp=entry_perp,
                stop_btc=stop_btc, target_btc=target_btc, liq_btc=liq_btc,
                notional=notional, margin=margin, leverage=leverage,
                open_ts=time.time(), reason=reason, order_id=order_id,
                entry_fee=entry_fee, metrics=dict(metrics or {}), last_btc=entry_btc,
                trail_activate=tr_act, trail_giveback=tr_gb,
            )
            self.position = pos
            self._vel_buf.clear()   # fresh velocity window for the new position
            self.fees_total += entry_fee

            acct_risk = stop_dollars * self.contract_size * count
            acct_target = target_dollars * self.contract_size * count
            logger.warning("=" * 64)
            logger.warning(f"[KALSHI-OPEN {self.mode.upper()}] {direction} {count} x {self.ticker} "
                           f"@ BTC {entry_btc:.2f} (perp {entry_perp:.4f})")
            logger.warning(f"  notional=${notional:.2f}  leverage={leverage:.2f}x  margin=${margin:.2f}")
            logger.warning(f"  STOP   BTC {stop_btc:.2f}  (${stop_dollars:.0f} move -> risk ${acct_risk:.2f})")
            logger.warning(f"  TARGET BTC {target_btc:.2f}  (${target_dollars:.0f} move -> gain ${acct_target:.2f})")
            logger.warning(f"  LIQ    BTC {liq_btc:.2f}  (${liq_dist:.0f} move) — stop is "
                           f"{(liq_dist / max(stop_dollars, 1e-9)):.1f}x inside liquidation")
            logger.warning(f"  reason: {reason[:160]}")
            logger.warning("=" * 64)
            self._write_trade_row("OPEN", pos, exit_btc=None, pnl=None, exit_type=None)
            return True

    def cancel_resting_orders(self, reason: str = "cleanup") -> int:
        """Cancel ALL resting orders for this ticker on the exchange — orphan cleanup
        for anything a crash/restart could leave dangling. Live only. Returns count."""
        if self.client is None or self.mode != "live":
            return 0
        try:
            resp = self.client.get_orders(ticker=self.ticker, status="resting")
            orders = resp.get("orders", []) if isinstance(resp, dict) else []
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI-MGR] get_orders(resting) failed: {e}")
            return 0
        n = 0
        for o in orders:
            oid = o.get("order_id") or o.get("id")
            if not oid:
                continue
            try:
                self.client.cancel_order(oid)
                n += 1
            except Exception as e:  # noqa: BLE001
                logger.debug(f"[KALSHI-MGR] cancel resting {oid} failed: {e}")
        if n:
            logger.warning(f"[KALSHI-MGR] cancelled {n} stale resting order(s) on "
                           f"{self.ticker} ({reason}).")
        return n

    # ------------------------------------------------------------------
    # UPDATE (stop/target/liquidation check) — monitor thread
    # ------------------------------------------------------------------
    def reconcile_position(self, cur_btc_price: float) -> bool:
        """Detect an EXTERNAL close (e.g. manual close on the Kalshi UI) and clear the
        manager's stale internal position so trading resumes. Throttled REST query.
        Returns True if a stale position was cleared.

        DRY MODE: positions are SIMULATED — the real account is always flat, so
        reconciling would instantly close every dry position. Live only."""
        if self.mode != "live" or self.client is None:
            return False
        with self._lock:
            if self.position is None:
                return False
            now = time.time()
            if now - self._last_reconcile_ts < float(KC.KALSHI_RECONCILE_SEC):
                return False
            self._last_reconcile_ts = now
        try:
            resp = self.client.get_positions(ticker=self.ticker)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI-RECONCILE] get_positions failed: {e}")
            return False
        positions = resp.get("positions", []) if isinstance(resp, dict) else []
        acct = next((p for p in positions if p.get("market_ticker") == self.ticker), None)
        count_signed = parse_fp(acct.get("position")) if acct else 0.0
        flat = abs(count_signed) < (0.01 if self.fractional else 1)
        if not flat:
            return False
        with self._lock:
            pos = self.position
            if pos is None:
                return False
            logger.warning(f"[KALSHI-RECONCILE] account is FLAT but manager held {pos.direction} "
                           f"{pos.count} — position was closed EXTERNALLY (manual/other). "
                           f"Clearing internal state so trading resumes.")
            try:
                self._write_trade_row("CLOSE", pos, exit_btc=cur_btc_price,
                                      pnl=None, exit_type="EXTERNAL")
            except Exception:  # noqa: BLE001
                pass
            self.last_exit_type = "EXTERNAL"
            self.position = None
        return True

    def update(self, cur_btc_price: float) -> Optional[str]:
        """Check stop/target/liquidation against the current BTC price.

        Returns the exit_type string if the position was closed this call,
        else None. Closing is performed inline.
        """
        if cur_btc_price <= 0:
            return None
        with self._lock:
            pos = self.position
            if pos is None:
                return None
            # PHANTOM-TICK GUARD: a single-update jump larger than KALSHI_MAX_TICK_JUMP_PCT is
            # almost certainly a bad tick. Don't trigger stop/target on it; skip this update.
            ref = pos.last_btc if pos.last_btc > 0 else pos.entry_btc
            max_jump = float(KC.KALSHI_MAX_TICK_JUMP_PCT) / 100.0
            if ref > 0 and max_jump > 0 and abs(cur_btc_price - ref) / ref > max_jump:
                logger.warning(f"[KALSHI-MGR] IGNORING phantom price {cur_btc_price:.0f} "
                               f"(ref {ref:.0f}, {abs(cur_btc_price - ref) / ref * 100:.2f}% > "
                               f"{max_jump * 100:.1f}% single-update jump) — not checking stops on it")
                return None
            pos.last_btc = cur_btc_price
            sign = 1.0 if pos.direction == "LONG" else -1.0
            fav = sign * (cur_btc_price - pos.entry_btc)   # favorable BTC-$ move
            if fav > pos.peak_fav:
                pos.peak_fav = fav

            # Positions tagged _fixed_exits (META / strategies with engine-owned exits)
            # skip the fast-reversal/breakeven/trailing/max-loss overlays; the hard
            # stop + liquidation floors below ALWAYS apply as the catastrophic backstop.
            _fixed = bool(pos.metrics.get("_fixed_exits"))

            # FAST-REVERSAL DETECTOR (price velocity): if price moves ADVERSE by
            # >= DROP dollars within WINDOW seconds, close NOW — before the hard stop.
            if KC.KALSHI_FAST_REVERSAL_ENABLED and not _fixed:
                now_ts = time.time()
                self._vel_buf.append((now_ts, cur_btc_price))
                win = float(KC.KALSHI_FAST_REVERSAL_WINDOW_SEC)
                drop = float(KC.KALSHI_FAST_REVERSAL_DROP_DOLLARS)
                ref_px = None
                for ts_i, px_i in self._vel_buf:
                    if now_ts - ts_i <= win:
                        ref_px = px_i
                        break
                if ref_px is not None and drop > 0:
                    adverse = sign * (ref_px - cur_btc_price)  # >0 = moved against us
                    if adverse >= drop:
                        logger.warning(f"[KALSHI-FAST-REVERSAL] {pos.direction} closing early — "
                                       f"price moved ${adverse:.0f} against us in <={win:.0f}s "
                                       f"(ref {ref_px:.0f} -> {cur_btc_price:.0f})")
                        if self._close_locked(cur_btc_price, "FAST_REVERSAL") is None \
                                and self.position is not None:
                            return None
                        return "FAST_REVERSAL"

            # BREAK-EVEN PROFIT-LOCK: once the trade has shown enough favorable
            # excursion, ratchet the hard stop to (entry + offset) so a reversal
            # exits at ~scratch instead of the full -STOP.
            if (KC.KALSHI_BREAKEVEN_ENABLED and not _fixed
                    and not pos.breakeven_armed and pos.entry_btc > 0 and pos.leverage > 0):
                arm_pct = float(KC.KALSHI_BREAKEVEN_ARM_PCT)
                peak_pct = (pos.peak_fav / pos.entry_btc) * pos.leverage * 100.0
                if arm_pct > 0 and peak_pct >= arm_pct:
                    lock_pct = float(KC.KALSHI_BREAKEVEN_LOCK_PCT)
                    be_off = (lock_pct / 100.0) * pos.entry_btc / max(pos.leverage, 1e-6)
                    if pos.direction == "LONG":
                        new_stop = pos.entry_btc + be_off
                        if new_stop > pos.stop_btc:
                            pos.stop_btc = new_stop
                    else:
                        new_stop = pos.entry_btc - be_off
                        if new_stop < pos.stop_btc:
                            pos.stop_btc = new_stop
                    pos.breakeven_armed = True
                    logger.warning(f"[KALSHI-BREAKEVEN] armed: peak +{peak_pct:.2f}% "
                                   f"-> stop locked at BTC {pos.stop_btc:.2f} "
                                   f"(entry {pos.entry_btc:.2f}, +{lock_pct:.2f}% locked)")

            exit_type: Optional[str] = None

            # Liquidation + hard stop ALWAYS apply (price-level floors).
            if pos.direction == "LONG":
                if cur_btc_price <= pos.liq_btc:
                    exit_type = "LIQUIDATION"
                elif cur_btc_price <= pos.stop_btc:
                    exit_type = "BREAKEVEN" if pos.breakeven_armed else "STOP"
            else:
                if cur_btc_price >= pos.liq_btc:
                    exit_type = "LIQUIDATION"
                elif cur_btc_price >= pos.stop_btc:
                    exit_type = "BREAKEVEN" if pos.breakeven_armed else "STOP"

            # HARD TAKE-PROFIT (leveraged PnL %): lock the win before it round-trips.
            if (exit_type is None and not _fixed
                    and KC.KALSHI_TAKE_PROFIT_ENABLED
                    and pos.entry_btc > 0 and pos.leverage > 0):
                tp_pct = float(KC.KALSHI_TAKE_PROFIT_PCT)
                pnl_pct = (fav / pos.entry_btc) * pos.leverage * 100.0
                if tp_pct > 0 and pnl_pct >= tp_pct:
                    exit_type = "TAKE_PROFIT"
                    logger.warning(f"[KALSHI-TAKE-PROFIT] {pos.direction} hit +{pnl_pct:.2f}% "
                                   f"(>= {tp_pct:.2f}% target) — locking the win")

            # FAST MAX-LOSS CUT (leveraged %): cut a losing trade quickly instead of
            # riding to the wide hard stop.
            if (exit_type is None and not _fixed
                    and KC.KALSHI_MAX_LOSS_ENABLED
                    and pos.entry_btc > 0 and pos.leverage > 0):
                ml_pct = float(KC.KALSHI_MAX_LOSS_PCT)
                pnl_pct = (fav / pos.entry_btc) * pos.leverage * 100.0
                if ml_pct > 0 and pnl_pct <= -ml_pct:
                    exit_type = "MAX_LOSS"
                    logger.warning(f"[KALSHI-MAX-LOSS] {pos.direction} cut at {pnl_pct:.2f}% "
                                   f"(<= -{ml_pct:.2f}% fast-cut) — cutting the loss fast")

            if exit_type is None and not _fixed:
                if KC.KALSHI_TRAILING_ENABLED:
                    # Profit-retention: arm at +ACTIVATE, exit on GIVEBACK from peak.
                    activate = pos.trail_activate or float(KC.KALSHI_TRAILING_ACTIVATE_DOLLARS)
                    giveback = pos.trail_giveback or float(KC.KALSHI_TRAILING_GIVEBACK_DOLLARS)
                    if fav >= activate:
                        pos.trail_active = True
                    if pos.trail_active and fav <= (pos.peak_fav - giveback):
                        exit_type = "TRAIL"
                else:
                    # Fixed take-profit (default behavior).
                    if pos.direction == "LONG" and cur_btc_price >= pos.target_btc:
                        exit_type = "TARGET"
                    elif pos.direction == "SHORT" and cur_btc_price <= pos.target_btc:
                        exit_type = "TARGET"

            if exit_type is None:
                return None
            if self._close_locked(cur_btc_price, exit_type) is None and self.position is not None:
                return None        # close incomplete — still in position, retry next cycle
            return exit_type

    # ------------------------------------------------------------------
    # CLOSE
    # ------------------------------------------------------------------
    def close_position(self, cur_btc_price: float, exit_type: str = "MANUAL") -> Optional[float]:
        """Close the open position (used for engine-driven exits). Returns
        realized PnL or None if nothing was open / close incomplete."""
        with self._lock:
            if self.position is None:
                return None
            return self._close_locked(cur_btc_price, exit_type)

    def _close_locked(self, cur_btc_price: float, exit_type: str) -> Optional[float]:
        pos = self.position
        assert pos is not None
        exit_perp = self.btc_to_perp(cur_btc_price)
        exit_fee = 0.0
        if self.mode == "live" and self.client is not None:
            side = "ask" if pos.direction == "LONG" else "bid"
            total = int(pos.count)
            remaining = total
            filled_qty = 0.0
            fill_px_sum = 0.0
            attempts = max(1, int(KC.KALSHI_CLOSE_MAX_ATTEMPTS))
            step = float(KC.KALSHI_CLOSE_CROSS_STEP_DOLLARS)
            sleep_s = float(KC.KALSHI_CLOSE_RETRY_SLEEP_SEC)
            # RETRY UNTIL FLAT: a single reduce-only IOC can miss in a fast/wide market.
            # Re-send the remaining size with a progressively wider cross until filled.
            # reduce_only guarantees we never flip past flat.
            for attempt in range(attempts):
                if remaining <= 0:
                    break
                try:
                    resp = self._live_marketable_order(
                        side, remaining, cur_btc_price, reduce_only=True,
                        extra_cross_dollars=step * attempt)
                    avg_px = parse_fp(resp.get("average_fill_price"))
                    fc = parse_fp(resp.get("fill_count"))
                    if fc > 0 and avg_px > 0:
                        filled_qty += fc
                        fill_px_sum += avg_px * fc
                        exit_fee += parse_fp(resp.get("average_fee_paid")) * fc
                        remaining = total - int(round(filled_qty))
                except KalshiError as e:
                    logger.error(f"[KALSHI-LIVE] close REJECTED (attempt {attempt + 1}/{attempts}): {e}")
                if remaining > 0 and attempt < attempts - 1:
                    logger.warning(f"[KALSHI-LIVE] close attempt {attempt + 1}/{attempts}: "
                                   f"filled {filled_qty:.0f}/{total}, {remaining} left — widening cross")
                    time.sleep(sleep_s)
            if filled_qty > 0:
                exit_perp = fill_px_sum / filled_qty
            if remaining > 0:
                # Could NOT get flat after all attempts. Do NOT book a phantom close — keep the
                # residual position open so the monitor keeps retrying and reconcile stays truthful.
                logger.error(f"[KALSHI-LIVE] CLOSE INCOMPLETE: {filled_qty:.0f}/{total} filled, "
                             f"{remaining} STILL OPEN after {attempts} attempts ({exit_type}) — "
                             f"position remains; will retry next cycle")
                if filled_qty > 0:
                    pos.count = remaining     # shrink to the residual genuinely still open
                return None                   # signal to callers: NOT closed
        else:
            exit_fee = self.fee_rate * (pos.count * exit_perp)

        sign = 1.0 if pos.direction == "LONG" else -1.0
        gross = sign * (exit_perp - pos.entry_perp) * pos.count
        pnl = gross - pos.entry_fee - exit_fee
        hold = time.time() - pos.open_ts

        self.realized_total += pnl
        self.fees_total += exit_fee
        self.trade_count += 1
        if pnl > 0:
            self.wins += 1
        elif pnl < 0:
            self.losses += 1
        self.last_realized_pnl = pnl
        self.last_exit_type = exit_type

        logger.warning("=" * 64)
        logger.warning(f"[KALSHI-CLOSE {self.mode.upper()}] {pos.direction} {pos.count} x {self.ticker} "
                       f"{exit_type} @ BTC {cur_btc_price:.2f} (perp {exit_perp:.4f})")
        logger.warning(f"  entry BTC {pos.entry_btc:.2f} -> exit BTC {cur_btc_price:.2f}  "
                       f"PnL ${pnl:+.2f} (gross ${gross:+.2f}, fees ${pos.entry_fee + exit_fee:.2f})")
        logger.warning(f"  hold {hold / 60:.1f} min | session: trades={self.trade_count} "
                       f"W/L={self.wins}/{self.losses} total=${self.realized_total:+.2f}")
        logger.warning("=" * 64)
        self._write_trade_row("CLOSE", pos, exit_btc=cur_btc_price, pnl=pnl,
                              exit_type=exit_type, exit_perp=exit_perp, hold=hold,
                              exit_fee=exit_fee)
        self.position = None
        return pnl

    # ------------------------------------------------------------------
    # Position read (consumed by the trader)
    # ------------------------------------------------------------------
    def read_position(self) -> Dict[str, Any]:
        with self._lock:
            pos = self.position
            if pos is None:
                return {
                    "direction": "FLAT",
                    "last_realized_pnl": self.last_realized_pnl,
                    "last_exit_type": self.last_exit_type,
                }
            sign = 1.0 if pos.direction == "LONG" else -1.0
            unreal_perp = self.btc_to_perp(pos.last_btc) - pos.entry_perp
            unrealized = sign * unreal_perp * pos.count
            return {
                "direction": pos.direction,
                "entry": pos.entry_btc,
                "entry_price": pos.entry_btc,
                "stop": pos.stop_btc,
                "target": pos.target_btc,
                "qty": pos.count,
                "pnl": unrealized,
                "last_realized_pnl": self.last_realized_pnl,
                "last_exit_type": self.last_exit_type,
            }

    # ------------------------------------------------------------------
    # CSV ledger
    # ------------------------------------------------------------------
    def _write_trade_row(self, event: str, pos: PerpPosition, exit_btc: Optional[float],
                         pnl: Optional[float], exit_type: Optional[str],
                         exit_perp: Optional[float] = None, hold: Optional[float] = None,
                         exit_fee: float = 0.0) -> None:
        row = {
            "datetime_utc": _dt.datetime.now(_dt.timezone.utc).isoformat(timespec="seconds"),
            "datetime_local": _dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "mode": self.mode,
            "event": event,
            "ticker": self.ticker,
            "direction": pos.direction,
            "count": pos.count,
            "contract_size": pos.contract_size,
            "notional": round(pos.notional, 2),
            "leverage": round(pos.leverage, 2),
            "margin": round(pos.margin, 2),
            "entry_btc": round(pos.entry_btc, 2),
            "entry_perp": round(pos.entry_perp, 6),
            "stop_btc": round(pos.stop_btc, 2),
            "target_btc": round(pos.target_btc, 2),
            "liq_btc": round(pos.liq_btc, 2),
            "exit_btc": round(exit_btc, 2) if exit_btc is not None else "",
            "exit_perp": round(exit_perp, 6) if exit_perp is not None else "",
            "exit_type": exit_type or "",
            "pnl": round(pnl, 2) if pnl is not None else "",
            "entry_fee": round(pos.entry_fee, 4),
            "exit_fee": round(exit_fee, 4),
            "hold_min": round(hold / 60.0, 2) if hold is not None else "",
            "order_id": pos.order_id or "",
            "reason": (pos.reason or "")[:200],
        }
        is_new = not self._trades_csv.exists()
        try:
            with open(self._trades_csv, "a", newline="", encoding="utf-8") as f:
                w = csv.DictWriter(f, fieldnames=list(row.keys()))
                if is_new:
                    w.writeheader()
                w.writerow(row)
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI-MGR] trade-log write failed: {e}")

    # ------------------------------------------------------------------
    # Session summary
    # ------------------------------------------------------------------
    def summary(self) -> str:
        wr = (self.wins / self.trade_count * 100.0) if self.trade_count else 0.0
        return (f"trades={self.trade_count} W/L={self.wins}/{self.losses} "
                f"win_rate={wr:.0f}% net=${self.realized_total:+.2f} "
                f"fees=${self.fees_total:.2f}")
