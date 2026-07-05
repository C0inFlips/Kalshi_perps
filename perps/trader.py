"""PerpsTrader — orchestrates ChainVector signals -> meta layer -> Kalshi execution.

Faithful port of the proven --meta runtime, minus the legacy CME/Databento/
Coinglass stack. Data flow:

    CVSignalFeed (ChainVector poller)  ->  named dict (btc_* keys)
    KalshiPerpWS                       ->  live mark + venue OFI/CVD (recorded)
    MetaDecisionLayer.decide(named)    ->  MetaDecision
    gates.evaluate_entry(...)          ->  vetoes / size boost
    ExecutionEngine.step(...)          ->  ENTER / EXIT / REENTER / HOLD
    KalshiPerpManager                  ->  real (or simulated) Kalshi orders

Threads:
    CVSignalFeed        ChainVector polling scheduler
    KalshiPerpWS        real-time mark/trades WebSocket
    DecisionLoop        meta decision + standalone strategies (DECISION_INTERVAL_SEC)
    KalshiMonitor       tight stop/target/liquidation + in-position meta exits
"""
from __future__ import annotations

import csv
import logging
import os
import threading
import time
from typing import Optional

from . import config as CFG
from .cv_signals import CVSignalFeed
from .execution_engine import (EntryComponent, ExecutionEngine, ExitComponent,
                               Position as XPos, ReEntryComponent)
from .gates import evaluate_entry
from .kalshi_client import KalshiPerpsClient
from .kalshi_perp_manager import KalshiPerpManager
from .kalshi_ws import KalshiPerpWS
from .meta_layer import MetaDecisionLayer, RegimeGate, default_engines
from .strategies import assess_all

logger = logging.getLogger(__name__)


class PerpsTrader:
    def __init__(self, mode: str = "live", env: str = "prod",
                 ticker: Optional[str] = None,
                 notional_dollars: Optional[float] = None,
                 leverage: Optional[float] = None,
                 options_engine: bool = False):
        self.mode = mode                    # "dry" | "live"
        self.env = env                      # "demo" | "prod"
        self.ticker = ticker or CFG.KALSHI_TICKER
        self.keep_on_exit = False
        self._stop = threading.Event()
        self._trader_start_ts = time.time()

        # ── Kalshi execution (ported intact) ──────────────────────────
        self.kalshi_client: Optional[KalshiPerpsClient] = None
        try:
            self.kalshi_client = KalshiPerpsClient.from_files(
                CFG.KALSHI_APIKEY_FILE, CFG.KALSHI_PEMKEY_FILE, env=env,
                subaccount=CFG.KALSHI_SUBACCOUNT)
        except Exception as e:  # noqa: BLE001
            logger.error(f"[KALSHI] client init failed: {e}")
            if mode == "live":
                raise

        self.perp_manager = KalshiPerpManager(
            client=self.kalshi_client,
            ticker=self.ticker,
            mode=mode,
            notional_dollars=(notional_dollars if notional_dollars is not None
                              else CFG.KALSHI_NOTIONAL_DOLLARS),
            target_leverage=(leverage if leverage is not None
                             else CFG.KALSHI_TARGET_LEVERAGE),
            fee_rate=CFG.KALSHI_FEE_RATE)

        self.kalshi_ws: Optional[KalshiPerpWS] = None
        if CFG.KALSHI_USE_WS and self.kalshi_client is not None:
            try:
                self.kalshi_ws = KalshiPerpWS(self.kalshi_client, self.ticker, env=env)
                self.perp_manager.ws = self.kalshi_ws
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI] WS init failed: {e} — will use REST polling")

        # ── ChainVector — sole derived-signals provider ────────────────
        self.cv_feed = CVSignalFeed(options_engine=options_engine)

        # ── Meta layer + execution engine (ported intact) ──────────────
        self._meta = MetaDecisionLayer(
            default_engines(options_engine=options_engine,
                            whale_engine=CFG.META_WHALE_ENGINE_ENABLED,
                            squeeze_engine=True),
            RegimeGate(),
            enter_score=CFG.META_ENTER_SCORE,
            min_confidence=CFG.META_MIN_CONF,
            min_engines=CFG.META_MIN_ENGINES,
            avg_win=CFG.META_AVG_WIN,
            avg_loss=CFG.META_AVG_LOSS,
            fee=CFG.META_FEE,
            kelly_fraction=CFG.META_KELLY_FRAC,
            max_size=CFG.META_MAX_SIZE,
            trend_veto=CFG.META_TREND_VETO_ENABLED,
            trend_key="btc_trend_pct",
            trend_down_pct=CFG.META_TREND_DOWN_PCT,
            trend_up_pct=CFG.META_TREND_UP_PCT)
        self._meta_exec = ExecutionEngine(
            EntryComponent(min_p_win=CFG.META_ENTRY_PWIN,
                           min_confidence=CFG.META_MIN_CONF),
            ExitComponent(stop_pct=CFG.META_STOP_PCT,
                          tp_pct=CFG.META_TP_PCT,
                          flip_margin=CFG.META_FLIP_MARGIN),
            ReEntryComponent(trend_cooldown=CFG.META_RE_TREND_CD,
                             chop_cooldown=CFG.META_RE_CHOP_CD,
                             pullback_bp=CFG.META_RE_PULLBACK_BP,
                             allow_chop_reentry=CFG.META_RE_ALLOW_CHOP))
        logger.info("[META] meta-layer + execution engine initialized "
                    "(DST+prob+momentum+range24h engines, regime gate, EV+Kelly, "
                    "entry/exit/re-entry)")

        self._last_meta_log_ts = 0.0
        self._meta_track: Optional[dict] = None   # per-position MAE/MFE + entry context
        self._last_strat_entry_ts = 0.0           # standalone-strategy cooldown
        self._decision_thread: Optional[threading.Thread] = None
        self._monitor_thread: Optional[threading.Thread] = None

    # ══════════════════════════════════════════════════════════════════
    # Lifecycle
    # ══════════════════════════════════════════════════════════════════
    def start(self) -> None:
        self.cv_feed.start()
        if self.kalshi_ws is not None:
            try:
                self.kalshi_ws.start()
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI] WS start failed: {e} — REST polling fallback active")
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop, daemon=True, name="KalshiMonitor")
        self._monitor_thread.start()
        self._decision_thread = threading.Thread(
            target=self._decision_loop, daemon=True, name="DecisionLoop")
        self._decision_thread.start()

        if self.mode == "live" and self.kalshi_client is not None:
            try:
                en = self.kalshi_client.is_enabled()
                logger.info(f"[KALSHI] enabled check: {en}")
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI] enabled check failed: {e}")
            # ORPHAN-ORDER CLEANUP before adopting: a dangling limit from a previous
            # run could fill later with no stop/monitoring.
            try:
                self.perp_manager.cancel_resting_orders("startup")
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI] startup resting-order cleanup failed: {e}")
            # RECONCILIATION: adopt any position the account already holds (e.g.
            # after a restart) so it's monitored instead of orphaned.
            try:
                stop_d = None
                mark = self.perp_manager.get_mark_btc()
                if mark:
                    stop_d = mark * CFG.META_SAFETY_STOP_PCT / 100.0
                if stop_d and self.perp_manager.adopt_existing_position(
                        stop_d, stop_d * 2.5):
                    logger.warning("[KALSHI] resuming management of an existing position "
                                   "(adopted on startup)")
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI] position reconciliation failed: {e}")

    def stop(self) -> None:
        self._stop.set()
        try:
            self.perp_manager.cancel_resting_orders("shutdown")
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI] shutdown resting-order cleanup failed: {e}")
        try:
            pos = self.perp_manager.read_position()
            if pos.get("direction") in ("LONG", "SHORT"):
                if self.keep_on_exit:
                    logger.warning("[KALSHI] keep-on-exit: LEAVING open position for next "
                                   "start to adopt (NOT flattening). Restart promptly — no "
                                   "software stop is active while the program is down.")
                else:
                    cur = (self.perp_manager.get_mark_btc()
                           or pos.get("entry", 0.0))
                    logger.warning("[KALSHI] flattening open position on shutdown")
                    self.perp_manager.close_position(cur, "SHUTDOWN")
        except Exception as e:  # noqa: BLE001
            logger.warning(f"[KALSHI] shutdown flatten failed: {e}")
        if self.kalshi_ws is not None:
            try:
                self.kalshi_ws.stop()
            except Exception:  # noqa: BLE001
                pass
        self.cv_feed.stop()
        logger.warning("=" * 70)
        logger.warning(f"[KALSHI SESSION SUMMARY] {self.perp_manager.summary()}")
        logger.warning("=" * 70)

    # ══════════════════════════════════════════════════════════════════
    # Signal snapshot
    # ══════════════════════════════════════════════════════════════════
    def _build_named(self) -> dict:
        """ChainVector snapshot + real-time Kalshi venue flow (recorded)."""
        named = self.cv_feed.snapshot()
        ws = self.kalshi_ws
        if ws is not None:
            try:
                ofi = ws.ofi(10.0)
                if ofi is not None:
                    named["btc_kalshi_ofi_10s"] = ofi
                cvd = ws.cvd(50)
                if cvd is not None:
                    named["btc_kalshi_cvd_50"] = cvd
            except Exception:  # noqa: BLE001
                pass
        return named

    def _blocked_hour(self) -> bool:
        if not CFG.BLOCKED_UTC_HOURS:
            return False
        return time.gmtime().tm_hour in CFG.BLOCKED_UTC_HOURS

    # ══════════════════════════════════════════════════════════════════
    # Decision loop — meta layer + standalone strategies
    # ══════════════════════════════════════════════════════════════════
    def _decision_loop(self) -> None:
        interval = CFG.DECISION_INTERVAL_SEC
        while not self._stop.is_set():
            self._stop.wait(interval)
            if self._stop.is_set():
                return
            try:
                named = self._build_named()
                cur = self.perp_manager.get_mark_btc() or named.get("btc_spot")
                if not cur or cur <= 0:
                    continue
                if CFG.META_ENABLED:
                    self._assess_meta(named, float(cur))
                if self.perp_manager.position is None:
                    self._assess_strategies(named, float(cur))
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[DECISION] loop error: {e}")

    # ══════════════════════════════════════════════════════════════════
    # Tight stop / take-profit / liquidation monitor (ported intact)
    # ══════════════════════════════════════════════════════════════════
    def _monitor_loop(self) -> None:
        interval = CFG.KALSHI_MONITOR_INTERVAL_SEC
        while not self._stop.is_set():
            time.sleep(interval)
            try:
                if self.perp_manager.position is None:
                    continue
                # Stop/target monitored against the LIVE KALSHI mark (what we
                # actually trade/liquidate on). No mark this cycle -> SKIP; never
                # fall back to another feed (basis offset + phantom ticks caused
                # false stops in the legacy build).
                cur = self.perp_manager.get_mark_btc()
                if cur is None or cur <= 0:
                    continue
                # META positions: the execution engine owns TP/stop/belief-flip
                # exits — drive it every monitor cycle while in position.
                pos = self.perp_manager.position
                if pos is not None and "META" in (pos.reason or ""):
                    try:
                        self._assess_meta(self._build_named(), cur)
                    except Exception as e:  # noqa: BLE001
                        logger.warning(f"[META-MONITOR] exit check error: {e}")
                    if self.perp_manager.position is None:
                        continue
                # Reconcile against the real account — if closed externally
                # (manual close), clear stale internal state so we resume.
                if self.perp_manager.reconcile_position(cur):
                    continue
                self.perp_manager.update(cur)
            except Exception as e:  # noqa: BLE001
                logger.warning(f"[KALSHI-MONITOR] loop error: {e}")

    # ══════════════════════════════════════════════════════════════════
    # META layer (faithful port + ChainVector gates)
    # ══════════════════════════════════════════════════════════════════
    def _assess_meta(self, named: dict, cur_price: float) -> None:
        """Fuse engines -> MetaDecision -> gates -> ExecutionEngine -> perp_manager.
        The execution engine is the exit authority (the manager opens with a WIDE
        safety stop + _fixed_exits so its monitor doesn't pre-empt)."""
        now = time.time()
        if now - self._trader_start_ts < CFG.META_WARMUP_SEC:
            return
        price = self.perp_manager.get_mark_btc() or cur_price
        if not price or price <= 0:
            return
        meta = self._meta.decide(named)
        if now - self._last_meta_log_ts >= 15.0:
            self._last_meta_log_ts = now
            logger.info(f"[META] {meta.action} score={meta.score} p_win={meta.p_win} "
                        f"conf={meta.confidence} ev={meta.ev} size={meta.size_fraction} "
                        f"regime={meta.regime} {meta.engines}")
        # Mirror the manager position into the execution engine (manager = truth).
        pos = self.perp_manager.position
        self._meta_exec.position = (XPos(pos.direction, pos.entry_btc, 1.0,
                                         pos.open_ts, pos.reason)
                                    if pos is not None else None)
        act = self._meta_exec.step(meta, price, now)
        live = CFG.META_LIVE
        if pos is not None and "META" in (pos.reason or ""):
            self._meta_track_update(pos, price)
        if act.kind in ("ENTER", "REENTER"):
            if pos is not None:
                return
            if self._blocked_hour():
                return
            # WITH-TREND PULLBACK entries (range24h trend mode) are unvalidated ->
            # SHADOW by default: log what we WOULD do without trading.
            tthr = abs(CFG.META_TREND_DOWN_PCT)
            trd = named.get("btc_trend_pct")
            with_trend = False
            try:
                if trd is not None:
                    trd = float(trd)
                    with_trend = ((act.direction == "SHORT" and trd <= -tthr) or
                                  (act.direction == "LONG" and trd >= tthr))
            except (TypeError, ValueError):
                trd = None
            if with_trend and not CFG.META_TREND_TRADE_LIVE:
                self._meta_shadow_log(act, meta, price, trd, now, named)
                return
            # ── ChainVector entry gates: vetoes + momentum size boost ──
            gate = evaluate_entry(act.direction.lower(), named)
            if not gate.allowed:
                logger.warning(f"[META-GATE] {act.direction} entry VETOED: "
                               f"{'; '.join(gate.vetoes)}")
                self._gate_log(act, meta, price, now, gate)
                return
            size = max(min(act.size * gate.size_mult, 1.0), 0.05)
            if gate.boosts:
                logger.info(f"[META-GATE] size boost: {'; '.join(gate.boosts)} "
                            f"-> {size:.2f}")
            logger.warning(f"[META] {'LIVE' if live else 'SHADOW'} {act.kind} {act.direction} "
                           f"size={size:.2f} :: {act.reason[:90]}")
            if not live:
                return
            ssp = CFG.META_SAFETY_STOP_PCT
            metrics = {k: v for k, v in named.items() if k.startswith("btc_")}
            metrics["_fixed_exits"] = True      # execution engine owns exits
            metrics["_meta"] = True
            metrics.update({f"gate_{k}": v for k, v in gate.recorded.items()})
            self.perp_manager.open_position(
                act.direction, price, price * ssp / 100.0, price * 5.0 / 100.0,
                reason=f"META {act.kind} {act.direction}: {act.reason[:80]}",
                metrics=metrics, size_mult=size)
            ep = self.perp_manager.position
            if ep is not None:
                self._meta_track = {
                    "open_ts": ep.open_ts, "entry_price": ep.entry_btc,
                    "direction": ep.direction, "kind": act.kind,
                    "size": round(size, 4), "mae_pct": 0.0, "mfe_pct": 0.0,
                    "entry_engines": dict(meta.engines),
                    "entry_score": round(meta.score, 4),
                    "entry_regime": meta.regime,
                    "entry_pwin": round(meta.p_win, 4),
                    "entry_ev": round(meta.ev, 4),
                    "entry_gates": dict(gate.recorded),
                }
        elif act.kind == "EXIT":
            if pos is not None and "META" in (pos.reason or ""):
                pnl_pct = act.detail.get("pnl_pct")
                if live:
                    # Close FIRST; only log once the close confirms so the ledger
                    # can never record a phantom exit while the position stays open.
                    closed = self.perp_manager.close_position(price, f"META_{act.reason}")
                    if closed is None and self.perp_manager.position is not None:
                        logger.warning(f"[META] EXIT {act.reason} close INCOMPLETE — position "
                                       f"still open, will retry next cycle (pnl_pct={pnl_pct})")
                        return
                self._meta_log_exit(pos, price, act.reason, now, pnl_pct, meta)
                logger.warning(f"[META] {'LIVE' if live else 'SHADOW'} EXIT {act.reason} "
                               f"pnl_pct={pnl_pct}")
                self._meta_track = None

    def _meta_track_update(self, pos, price: float) -> None:
        """Maintain running MAE/MFE for the open META position."""
        try:
            entry = float(pos.entry_btc)
            if entry <= 0 or price <= 0:
                return
            sign = 1.0 if pos.direction == "LONG" else -1.0
            mv_pct = sign * (price - entry) / entry * 100.0
            t = self._meta_track
            if t is None or t.get("open_ts") != pos.open_ts:
                self._meta_track = {
                    "open_ts": pos.open_ts, "entry_price": entry,
                    "direction": pos.direction, "kind": "?", "size": 0.0,
                    "mae_pct": mv_pct, "mfe_pct": mv_pct, "entry_engines": {},
                    "entry_score": None, "entry_regime": "?",
                    "entry_pwin": None, "entry_ev": None, "entry_gates": {},
                }
            else:
                t["mae_pct"] = min(t["mae_pct"], mv_pct)
                t["mfe_pct"] = max(t["mfe_pct"], mv_pct)
        except Exception:  # noqa: BLE001
            pass

    # ── CSV audit logs (shadow / gate-veto / exits) ────────────────────
    def _csv_append(self, filename: str, header: list, row: list) -> None:
        try:
            os.makedirs(CFG.KALSHI_LOG_DIR, exist_ok=True)
            path = os.path.join(CFG.KALSHI_LOG_DIR, filename)
            new = not os.path.exists(path)
            with open(path, "a", newline="") as f:
                w = csv.writer(f)
                if new:
                    w.writerow(header)
                w.writerow(row)
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[CSV] {filename} append failed: {e}")

    def _meta_shadow_log(self, act, meta, price: float, trend, now: float,
                         named: dict) -> None:
        """Record a WITH-TREND pullback entry we WOULD have taken (not traded)."""
        logger.warning(f"[META-SHADOW] would {act.direction} (with-trend pullback) "
                       f"size={act.size:.2f} @ {price:.2f} "
                       f"trend={trend if trend is None else round(trend, 2)}% "
                       f"score={meta.score} ev={meta.ev} regime={meta.regime} {meta.engines}")
        self._csv_append("meta_shadow.csv",
                         ["ts", "direction", "price", "trend_pct", "range_pos_24h",
                          "score", "p_win", "ev", "size", "regime", "engines"],
                         [f"{now:.0f}", act.direction, f"{price:.2f}",
                          "" if trend is None else f"{trend:.3f}",
                          named.get("btc_range_pos_24h"),
                          meta.score, meta.p_win, meta.ev, round(act.size, 4),
                          meta.regime, meta.engines])

    def _gate_log(self, act, meta, price: float, now: float, gate) -> None:
        """Record a vetoed entry (forward outcomes tell us if the veto was right)."""
        self._csv_append("meta_gate_vetoes.csv",
                         ["ts", "direction", "price", "vetoes", "score", "p_win",
                          "ev", "regime", "engines", "recorded"],
                         [f"{now:.0f}", act.direction, f"{price:.2f}",
                          "; ".join(gate.vetoes), meta.score, meta.p_win, meta.ev,
                          meta.regime, meta.engines, gate.recorded])

    def _meta_log_exit(self, pos, exit_price: float, reason: str, now: float,
                       pnl_pct, meta) -> None:
        """Rich exit log + CSV: pnl, MAE/MFE, hold, entry engine votes — used to
        calibrate META_AVG_WIN/AVG_LOSS/ENTRY_PWIN."""
        try:
            t = self._meta_track or {}
            entry = float(t.get("entry_price") or pos.entry_btc)
            sign = 1.0 if pos.direction == "LONG" else -1.0
            final_mv = (sign * (exit_price - entry) / entry * 100.0) if entry > 0 else 0.0
            if pnl_pct is None:
                pnl_pct = final_mv
            mae = min(float(t.get("mae_pct", 0.0)), final_mv)
            mfe = max(float(t.get("mfe_pct", 0.0)), final_mv)
            hold_sec = max(0.0, now - float(t.get("open_ts") or now))
            eng = t.get("entry_engines", {})
            logger.warning(
                f"[META-EXIT] {pos.direction} {reason} pnl={pnl_pct:+.3f}% "
                f"MAE={mae:+.3f}% MFE={mfe:+.3f}% hold={hold_sec/60.0:.1f}min "
                f"entry={entry:.2f} exit={exit_price:.2f} "
                f"entry_score={t.get('entry_score')} regime={t.get('entry_regime')} "
                f"pwin={t.get('entry_pwin')} engines={eng}")
            self._csv_append(
                "meta_exits.csv",
                ["ts", "direction", "exit_reason", "pnl_pct", "mae_pct", "mfe_pct",
                 "hold_min", "entry_price", "exit_price", "size", "entry_score",
                 "entry_regime", "entry_pwin", "entry_ev",
                 "eng_dst", "eng_prob", "eng_momentum", "eng_range24h",
                 "engines_all", "entry_gates"],
                [f"{now:.0f}", pos.direction, reason, f"{pnl_pct:.4f}",
                 f"{mae:.4f}", f"{mfe:.4f}", f"{hold_sec/60.0:.2f}",
                 f"{entry:.2f}", f"{exit_price:.2f}", t.get("size"),
                 t.get("entry_score"), t.get("entry_regime"),
                 t.get("entry_pwin"), t.get("entry_ev"),
                 eng.get("dst"), eng.get("prob"), eng.get("momentum"),
                 eng.get("range24h"), eng, t.get("entry_gates")])
        except Exception as e:  # noqa: BLE001
            logger.debug(f"[META-EXIT] log failed: {e}")

    # ══════════════════════════════════════════════════════════════════
    # Standalone strategies (--momentum / --cascade-fade / --squeeze / --whale)
    # ══════════════════════════════════════════════════════════════════
    def _assess_strategies(self, named: dict, cur_price: float) -> None:
        now = time.time()
        if now - self._trader_start_ts < CFG.META_WARMUP_SEC:
            return
        if now - self._last_strat_entry_ts < CFG.STRAT_COOLDOWN_SEC:
            return
        if self._blocked_hour():
            return
        sig = assess_all(named)
        if sig is None:
            return
        gate = evaluate_entry(sig.direction.lower(), named)
        if not gate.allowed:
            logger.warning(f"[{sig.strategy}] {sig.direction} entry VETOED: "
                           f"{'; '.join(gate.vetoes)}")
            self._last_strat_entry_ts = now      # don't hammer a vetoed setup
            return
        price = self.perp_manager.get_mark_btc() or cur_price
        if not price or price <= 0:
            return
        size = max(min(sig.size * gate.size_mult, 1.0), 0.05)
        live = CFG.META_LIVE
        logger.warning(f"[{sig.strategy}] {'LIVE' if live else 'SHADOW'} {sig.direction} "
                       f"size={size:.2f} stop={sig.stop_pct}% tp={sig.tp_pct}% "
                       f":: {sig.reason[:90]}")
        self._last_strat_entry_ts = now
        if not live:
            return
        metrics = {k: v for k, v in named.items() if k.startswith("btc_")}
        metrics["_fixed_exits"] = True           # manager owns stop/target exits
        metrics.update({f"gate_{k}": v for k, v in gate.recorded.items()})
        self.perp_manager.open_position(
            sig.direction, price,
            price * sig.stop_pct / 100.0, price * sig.tp_pct / 100.0,
            reason=f"{sig.strategy} {sig.direction}: {sig.reason[:80]}",
            metrics=metrics, size_mult=size)
