"""Kalshi BTC perpetual-futures trader — ChainVector edition.

ChainVector (https://chainvector.com) is the SOLE derived-signals provider:
probability ensemble, momentum scorecard, regime, volatility, positioning,
liquidation cascade risk, whale pressure, funding squeeze and Kalshi
prediction-market stability/edge all come from one API. Kalshi supplies the
raw execution price (WebSocket mark) and order execution.

Canonical run (the proven --meta flow):

    python kalshi_perps_trader.py --meta --live --prod --notional 3000 --leverage 5

Modes:
    # DRY-RUN (default) — simulate fills, record trades, no real orders:
    python kalshi_perps_trader.py --meta --prod

    # LIVE — place REAL orders on production (requires perps enabled on key):
    python kalshi_perps_trader.py --meta --live --prod

Standalone ChainVector strategies (each opt-in, combinable with --meta):
    --momentum       trend-follow the cross-venue momentum scorecard
    --cascade-fade   fade liquidation-cascade exhaustion
    --squeeze        position for the funding-squeeze unwind
    --whale          follow strong multi-window whale pressure

Secrets (see .env.example — never commit real values):
    CHAINVECTOR_API_KEY   ChainVector API key (required)
    apikey.txt / key.pem  Kalshi API key id + RSA private key (file paths
                          overridable via KALSHI_APIKEY_FILE / KALSHI_PEMKEY_FILE)
"""
from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from pathlib import Path

# Load .env FIRST so every module (config included) sees the environment.
try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass


def _setup_logging(log_dir: str, level: str) -> None:
    Path(log_dir).mkdir(parents=True, exist_ok=True)
    handlers = [logging.StreamHandler(sys.stdout)]
    try:
        handlers.append(logging.FileHandler(
            str(Path(log_dir) / "kalshi_perps_trader.log"), mode="a", encoding="utf-8"))
    except OSError as e:
        print(f"[LOG] file logging unavailable ({e}) — console only")
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
        handlers=handlers,
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Kalshi BTC perps trader — ChainVector signals, meta-layer decisions")
    grp = parser.add_mutually_exclusive_group()
    grp.add_argument("--dry-run", action="store_true",
                     help="simulate fills, record trades, NO real orders (default)")
    grp.add_argument("--live", action="store_true",
                     help="place REAL orders on Kalshi (requires perps enabled)")
    parser.add_argument("--prod", action="store_true",
                        help="use Kalshi PRODUCTION (default: demo)")
    parser.add_argument("--demo", action="store_true",
                        help="use Kalshi DEMO env (default)")
    parser.add_argument("--ticker", default=None,
                        help="override market ticker (default: KXBTCPERP prod / KXBTCPERP1 demo)")
    parser.add_argument("--notional", type=float, default=None,
                        help="dollar notional per position (default 3000)")
    parser.add_argument("--leverage", type=float, default=None,
                        help="target leverage, capped by market max (default 5)")
    parser.add_argument("--meta", action="store_true",
                        help="run the META-LAYER framework (default ON when no standalone "
                             "strategy flag is given): ChainVector engines -> regime-gated "
                             "blend -> EV/Kelly -> entry/exit/re-entry")
    parser.add_argument("--no-meta", action="store_true",
                        help="disable the meta layer (run only the standalone strategy flags)")
    # ── standalone ChainVector strategies ──────────────────────────────
    parser.add_argument("--momentum", action="store_true",
                        help="STRATEGY: trend-follow the ChainVector momentum scorecard "
                             "(strong aggregate + breadth + low dispersion, TREND regime only)")
    parser.add_argument("--cascade-fade", action="store_true",
                        help="STRATEGY: fade liquidation-cascade exhaustion (cascade risk was "
                             "extreme, momentum decelerated -> enter against the flush)")
    parser.add_argument("--squeeze", action="store_true",
                        help="STRATEGY: position for the funding-squeeze unwind (crowded side "
                             "+ extreme funding -> enter in the squeeze direction)")
    parser.add_argument("--whale", action="store_true",
                        help="STRATEGY: follow strong multi-window whale pressure ($100k+ "
                             "prints aligned across 1m/5m windows)")
    # ── engines / gates ────────────────────────────────────────────────
    parser.add_argument("--options-engine", action="store_true",
                        help="add the Deribit options-implied P(above) as a meta engine "
                             "(ChainVector /options/implied-probability)")
    parser.add_argument("--prob-horizon", default=None,
                        help="probability-engine horizon, 30s-24h (default 1h)")
    parser.add_argument("--no-mom-veto", action="store_true",
                        help="disable the momentum strong-against entry veto")
    parser.add_argument("--no-vetoes", action="store_true",
                        help="disable ALL ChainVector entry vetoes (momentum/cascade/risk/"
                             "squeeze/stability/probability floor) — signals still recorded")
    parser.add_argument("--trend-trade-live", action="store_true",
                        help="trade the with-trend pullback entries LIVE (default: shadow-log "
                             "to meta_shadow.csv until validated)")
    # ── ops ────────────────────────────────────────────────────────────
    parser.add_argument("--block-hours", default=None,
                        help="comma list of UTC hours to sit out, e.g. 0,1,2,3 (default: none)")
    parser.add_argument("--cooldown", type=float, default=None,
                        help="seconds between standalone-strategy entries (default 300)")
    parser.add_argument("--keep-on-exit", action="store_true",
                        help="do NOT flatten the open position on shutdown — leave it for the "
                             "next start to ADOPT. WARNING: no software stop while down.")
    args = parser.parse_args()

    env = "prod" if args.prod else "demo"
    mode = "live" if args.live else "dry"
    os.environ["KALSHI_ENV"] = env

    import importlib
    from perps import config as CFG
    importlib.reload(CFG)   # pick up KALSHI_ENV + any .env values

    # ── apply CLI overrides onto config ────────────────────────────────
    any_strat = args.momentum or args.cascade_fade or args.squeeze or args.whale
    CFG.META_ENABLED = (args.meta or not any_strat) and not args.no_meta
    CFG.META_LIVE = True           # meta acts (simulated when mode == "dry")
    CFG.MOMENTUM_ENABLED = bool(args.momentum)
    CFG.CASCADE_FADE_ENABLED = bool(args.cascade_fade)
    CFG.SQUEEZE_ENABLED = bool(args.squeeze)
    CFG.WHALE_ENABLED = bool(args.whale)
    CFG.META_OPTPROB_ENABLED = bool(args.options_engine)
    if args.prob_horizon:
        CFG.META_PROB_HORIZON = str(args.prob_horizon)
    if args.no_mom_veto:
        CFG.MOM_VETO_ENABLED = False
    if args.no_vetoes:
        CFG.MOM_VETO_ENABLED = False
        CFG.CASCADE_VETO_ENABLED = False
        CFG.RISK_VETO_ENABLED = False
        CFG.SQUEEZE_VETO_ENABLED = False
        CFG.STABILITY_VETO_ENABLED = False
        CFG.PROB_FLOOR_ENABLED = False
    if args.trend_trade_live:
        CFG.META_TREND_TRADE_LIVE = True
    if args.cooldown is not None:
        CFG.STRAT_COOLDOWN_SEC = float(args.cooldown)
    if args.block_hours:
        try:
            CFG.BLOCKED_UTC_HOURS = tuple(sorted(
                {int(x) for x in args.block_hours.split(",") if x.strip() != ""}))
        except ValueError:
            print(f"[HOURS] could not parse --block-hours '{args.block_hours}' — ignored")

    _setup_logging(CFG.KALSHI_LOG_DIR, CFG.LOG_LEVEL)
    log = logging.getLogger(__name__)

    # ChainVector is the sole signals provider — hard requirement.
    if not os.environ.get("CHAINVECTOR_API_KEY", "").strip():
        log.error("CHAINVECTOR_API_KEY not set in env or .env — it is the sole signals "
                  "provider. Copy .env.example to .env and add your key. Aborting.")
        return 1

    if mode == "live" and env != "prod":
        log.warning("LIVE mode on DEMO env — orders go to the demo exchange. "
                    "Use --live --prod for real production trading.")

    print("=" * 70)
    print(f"[RUN] mode={mode.upper()} env={env.upper()} ticker="
          f"{args.ticker or CFG.KALSHI_TICKER} "
          f"notional=${args.notional or CFG.KALSHI_NOTIONAL_DOLLARS:.0f} "
          f"leverage={args.leverage or CFG.KALSHI_TARGET_LEVERAGE:g}x")
    if CFG.META_ENABLED:
        print("[META] engines: DST (EMA/VWAP/1h-change/RSI reversion) + probability "
              f"ensemble ({CFG.META_PROB_HORIZON}) + momentum scorecard + range24h"
              + (" + whale" if CFG.META_WHALE_ENGINE_ENABLED else "")
              + " + squeeze"
              + (" + options-implied" if CFG.META_OPTPROB_ENABLED else ""))
        print("[META] gates: momentum veto/boost, cascade, risk-index, squeeze, "
              "prediction-stability, probability floor"
              + (" (ALL VETOES OFF)" if args.no_vetoes else ""))
        print(f"[META] trend veto: block LONGs <= {CFG.META_TREND_DOWN_PCT:+.1f}% / "
              f"SHORTs >= {CFG.META_TREND_UP_PCT:+.1f}% over {CFG.META_TREND_WINDOW_H:.0f}h; "
              f"with-trend pullbacks "
              f"{'LIVE' if CFG.META_TREND_TRADE_LIVE else 'SHADOW (meta_shadow.csv)'}")
    strats = [s for s, on in (("momentum", args.momentum),
                              ("cascade-fade", args.cascade_fade),
                              ("squeeze", args.squeeze),
                              ("whale", args.whale)) if on]
    if strats:
        print(f"[STRATEGIES] standalone: {', '.join(strats)} "
              f"(cooldown {CFG.STRAT_COOLDOWN_SEC:.0f}s)")
    if CFG.BLOCKED_UTC_HOURS:
        print(f"[HOURS] blocked UTC hours: {CFG.BLOCKED_UTC_HOURS}")
    print("=" * 70)

    from perps.trader import PerpsTrader
    trader = PerpsTrader(
        mode=mode, env=env, ticker=args.ticker,
        notional_dollars=args.notional, leverage=args.leverage,
        options_engine=bool(args.options_engine))
    trader.keep_on_exit = bool(args.keep_on_exit)
    if args.keep_on_exit:
        print("[EXIT] --keep-on-exit ON — open position will be LEFT for the next start "
              "to ADOPT (no shutdown flatten). Restart promptly.")
    try:
        trader.start()
        log.info("press Ctrl+C to stop")
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        log.info("interrupt — shutting down")
    finally:
        trader.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
