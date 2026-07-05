"""Central configuration — every constant is env-overridable, no secrets in code.

Defaults reproduce the canonical run:

    python kalshi_perps_trader.py --meta --live --prod --notional 3000 --leverage 5

Secrets (never committed — see .env.example):
    CHAINVECTOR_API_KEY   ChainVector API key (sole signals provider)
    KALSHI_APIKEY_FILE    path to apikey.txt (Kalshi API key id)
    KALSHI_PEMKEY_FILE    path to key.pem   (Kalshi RSA private key)
"""
from __future__ import annotations

import os


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.environ.get(name, "") or default)
    except (TypeError, ValueError):
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(float(os.environ.get(name, "") or default))
    except (TypeError, ValueError):
        return default


def _env_bool(name: str, default: bool) -> bool:
    v = os.environ.get(name, "").strip().lower()
    if not v:
        return default
    return v not in ("0", "false", "no", "off")


# ══════════════════════════════════════════════════════════════════════
# KALSHI — environment / credentials / market
# ══════════════════════════════════════════════════════════════════════
KALSHI_ENV = os.environ.get("KALSHI_ENV", "prod").strip().lower()  # "prod" | "demo"
_DEFAULT_TICKER = {"prod": "KXBTCPERP", "demo": "KXBTCPERP1"}
KALSHI_TICKER = (os.environ.get("KALSHI_TICKER", "").strip()
                 or _DEFAULT_TICKER.get(KALSHI_ENV, "KXBTCPERP"))

# Credentials: FILE PATHS only (placeholders in the repo; user supplies real files).
KALSHI_APIKEY_FILE = os.environ.get("KALSHI_APIKEY_FILE", "apikey.txt")
KALSHI_PEMKEY_FILE = os.environ.get("KALSHI_PEMKEY_FILE", "key.pem")
KALSHI_SUBACCOUNT = _env_int("KALSHI_SUBACCOUNT", 0)

# ── Sizing (canonical run: --notional 3000 --leverage 5) ─────────────
KALSHI_NOTIONAL_DOLLARS = _env_float("KALSHI_NOTIONAL_DOLLARS", 3000.0)
KALSHI_TARGET_LEVERAGE = _env_float("KALSHI_TARGET_LEVERAGE", 5.0)
KALSHI_MIN_CONTRACTS = _env_int("KALSHI_MIN_CONTRACTS", 1)
KALSHI_CONTRACT_SIZE_DEFAULT = _env_float("KALSHI_CONTRACT_SIZE_DEFAULT", 0.0001)
KALSHI_PRICE_TICK = _env_float("KALSHI_PRICE_TICK", 0.0001)
KALSHI_FEE_RATE = _env_float("KALSHI_FEE_RATE", 0.0)   # dry-run fee model (live fees come from fills)

# ── Execution mechanics (ported unchanged from the proven build) ─────
KALSHI_MARKETABLE_CROSS_DOLLARS = _env_float("KALSHI_MARKETABLE_CROSS_DOLLARS", 50.0)
KALSHI_TIME_IN_FORCE = os.environ.get("KALSHI_TIME_IN_FORCE", "immediate_or_cancel")
KALSHI_STOP_TO_LIQ_SAFETY = _env_float("KALSHI_STOP_TO_LIQ_SAFETY", 2.0)
KALSHI_CLOSE_MAX_ATTEMPTS = _env_int("KALSHI_CLOSE_MAX_ATTEMPTS", 5)
KALSHI_CLOSE_CROSS_STEP_DOLLARS = _env_float("KALSHI_CLOSE_CROSS_STEP_DOLLARS", 40.0)
KALSHI_CLOSE_RETRY_SLEEP_SEC = _env_float("KALSHI_CLOSE_RETRY_SLEEP_SEC", 0.4)
KALSHI_RECONCILE_SEC = _env_float("KALSHI_RECONCILE_SEC", 25.0)
KALSHI_MONITOR_INTERVAL_SEC = _env_float("KALSHI_MONITOR_INTERVAL_SEC", 0.25)
KALSHI_MARK_TTL_SEC = _env_float("KALSHI_MARK_TTL_SEC", 0.75)
KALSHI_USE_WS = _env_bool("KALSHI_USE_WS", True)
KALSHI_WS_STALE_SEC = _env_float("KALSHI_WS_STALE_SEC", 6.0)
KALSHI_MAX_TICK_JUMP_PCT = _env_float("KALSHI_MAX_TICK_JUMP_PCT", 0.8)

# ── Optional exit overlays (manager-level; META positions use the
#    execution engine's exits instead and skip these via _fixed_exits) ─
KALSHI_FAST_REVERSAL_ENABLED = _env_bool("KALSHI_FAST_REVERSAL_ENABLED", False)
KALSHI_FAST_REVERSAL_WINDOW_SEC = _env_float("KALSHI_FAST_REVERSAL_WINDOW_SEC", 8.0)
KALSHI_FAST_REVERSAL_DROP_DOLLARS = _env_float("KALSHI_FAST_REVERSAL_DROP_DOLLARS", 120.0)
KALSHI_BREAKEVEN_ENABLED = _env_bool("KALSHI_BREAKEVEN_ENABLED", True)
KALSHI_BREAKEVEN_ARM_PCT = _env_float("KALSHI_BREAKEVEN_ARM_PCT", 0.30)   # leveraged % to arm
KALSHI_BREAKEVEN_LOCK_PCT = _env_float("KALSHI_BREAKEVEN_LOCK_PCT", 0.08)  # leveraged % locked
KALSHI_TAKE_PROFIT_ENABLED = _env_bool("KALSHI_TAKE_PROFIT_ENABLED", False)
KALSHI_TAKE_PROFIT_PCT = _env_float("KALSHI_TAKE_PROFIT_PCT", 0.5)
KALSHI_MAX_LOSS_ENABLED = _env_bool("KALSHI_MAX_LOSS_ENABLED", True)
KALSHI_MAX_LOSS_PCT = _env_float("KALSHI_MAX_LOSS_PCT", 1.0)               # leveraged % fast-cut
KALSHI_TRAILING_ENABLED = _env_bool("KALSHI_TRAILING_ENABLED", True)
KALSHI_TRAILING_ACTIVATE_DOLLARS = _env_float("KALSHI_TRAILING_ACTIVATE_DOLLARS", 40.0)
KALSHI_TRAILING_GIVEBACK_DOLLARS = _env_float("KALSHI_TRAILING_GIVEBACK_DOLLARS", 25.0)

# ── Logging ──────────────────────────────────────────────────────────
KALSHI_LOG_DIR = os.environ.get("KALSHI_LOG_DIR", "logs_meta")
KALSHI_TRADES_CSV = os.environ.get("KALSHI_TRADES_CSV", "kalshi_meta_trades.csv")
LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")

# ══════════════════════════════════════════════════════════════════════
# CHAINVECTOR — sole derived-signals provider
# ══════════════════════════════════════════════════════════════════════
CHAINVECTOR_BASE = os.environ.get("CHAINVECTOR_BASE", "https://chainvector.com/api/v1")
CV_SYMBOL = os.environ.get("CV_SYMBOL", "BTC")             # base asset for signal endpoints
CV_BAR_SYMBOL = os.environ.get("CV_BAR_SYMBOL", "BTC-USDT")  # bar/indicator source market
CV_BAR_EXCHANGE = os.environ.get("CV_BAR_EXCHANGE", "binance")

# Poll cadences (seconds). Budgeted for the Developer tier (60 req/min):
# fast snapshot 10/min + medium ~6/min + slow ~8/min ≈ 24 req/min steady state.
CV_SNAPSHOT_SEC = _env_float("CV_SNAPSHOT_SEC", 6.0)       # /signals/snapshot
CV_REGIME_SEC = _env_float("CV_REGIME_SEC", 30.0)          # /regime
CV_PROB_SEC = _env_float("CV_PROB_SEC", 30.0)              # /probability
CV_STABILITY_SEC = _env_float("CV_STABILITY_SEC", 30.0)    # /predictions/stability
CV_VOL_SEC = _env_float("CV_VOL_SEC", 60.0)                # /volatility
CV_INDICATORS_SEC = _env_float("CV_INDICATORS_SEC", 60.0)  # /indicators
CV_CANDLES_SEC = _env_float("CV_CANDLES_SEC", 60.0)        # /candles (1m, 24h window)
CV_RISK_SEC = _env_float("CV_RISK_SEC", 60.0)              # /risk-index
CV_POSITIONING_SEC = _env_float("CV_POSITIONING_SEC", 60.0)  # /positioning
CV_EDGE_SEC = _env_float("CV_EDGE_SEC", 90.0)              # /predictions/edge (+ market discovery)
CV_HEATMAP_SEC = _env_float("CV_HEATMAP_SEC", 300.0)       # /liquidations/heatmap
CV_OPTPROB_SEC = _env_float("CV_OPTPROB_SEC", 120.0)       # /options/implied-probability

CV_STALE_SEC = _env_float("CV_STALE_SEC", 90.0)  # signal block older than this -> treated missing
CV_PRED_SERIES = os.environ.get("CV_PRED_SERIES", "KXBTC15M")  # Kalshi BTC prediction series
                                                               # (15m up/down markets)

# ══════════════════════════════════════════════════════════════════════
# META-LAYER — decision + execution engine (canonical --meta defaults)
# ══════════════════════════════════════════════════════════════════════
META_WARMUP_SEC = _env_float("META_WARMUP_SEC", 60.0)
DECISION_INTERVAL_SEC = _env_float("DECISION_INTERVAL_SEC", 5.0)   # meta decision cadence

META_ENTER_SCORE = _env_float("META_ENTER_SCORE", 0.20)
META_MIN_CONF = _env_float("META_MIN_CONF", 0.25)
META_MIN_ENGINES = _env_int("META_MIN_ENGINES", 2)
META_AVG_WIN = _env_float("META_AVG_WIN", 1.0)     # CALIBRATE from live outcomes
META_AVG_LOSS = _env_float("META_AVG_LOSS", 1.0)   # CALIBRATE from live outcomes
META_FEE = _env_float("META_FEE", 0.10)
META_KELLY_FRAC = _env_float("META_KELLY_FRAC", 0.5)
META_MAX_SIZE = _env_float("META_MAX_SIZE", 1.0)
META_ENTRY_PWIN = _env_float("META_ENTRY_PWIN", 0.55)
META_STOP_PCT = _env_float("META_STOP_PCT", 1.0)     # execution-engine stop (unleveraged %)
META_TP_PCT = _env_float("META_TP_PCT", 0.8)         # execution-engine take-profit
META_FLIP_MARGIN = _env_float("META_FLIP_MARGIN", 0.10)
META_SAFETY_STOP_PCT = _env_float("META_SAFETY_STOP_PCT", 2.0)  # manager catastrophic backstop
META_RE_TREND_CD = _env_float("META_RE_TREND_CD", 30.0)
META_RE_CHOP_CD = _env_float("META_RE_CHOP_CD", 600.0)
META_RE_PULLBACK_BP = _env_float("META_RE_PULLBACK_BP", 12.0)
META_RE_ALLOW_CHOP = _env_bool("META_RE_ALLOW_CHOP", False)

# Directional trend veto — never fade INTO a strong medium-term trend.
META_TREND_VETO_ENABLED = _env_bool("META_TREND_VETO_ENABLED", True)
META_TREND_WINDOW_H = _env_float("META_TREND_WINDOW_H", 24.0)
META_TREND_DOWN_PCT = _env_float("META_TREND_DOWN_PCT", -1.0)
META_TREND_UP_PCT = _env_float("META_TREND_UP_PCT", 1.0)
# With-trend pullback entries (range24h trend mode) shadow-log until validated.
META_TREND_TRADE_LIVE = _env_bool("META_TREND_TRADE_LIVE", False)

# Probability engine (ChainVector /probability — six-estimator ensemble).
META_PROB_HORIZON = os.environ.get("META_PROB_HORIZON", "1h")
META_PROB_WEIGHT = _env_float("META_PROB_WEIGHT", 1.0)      # engine weight multiplier
# Options-implied probability engine (off by default; enable with --options-engine).
META_OPTPROB_ENABLED = _env_bool("META_OPTPROB_ENABLED", False)
META_OPTPROB_HORIZON = os.environ.get("META_OPTPROB_HORIZON", "4h")

# Momentum scorecard engine (ChainVector /momentum).
META_MOM_ENGINE_ENABLED = _env_bool("META_MOM_ENGINE_ENABLED", True)
META_MOM_SCALE = _env_float("META_MOM_SCALE", 60.0)         # score/scale -> [-1,1]
# Whale-pressure engine.
META_WHALE_ENGINE_ENABLED = _env_bool("META_WHALE_ENGINE_ENABLED", True)
META_WHALE_SCALE = _env_float("META_WHALE_SCALE", 80.0)

# ══════════════════════════════════════════════════════════════════════
# GATES — ChainVector vetoes / EV boost applied to EVERY entry
# ══════════════════════════════════════════════════════════════════════
# Momentum scorecard: boost size when momentum agrees, veto when strongly against.
MOM_BOOST_ENABLED = _env_bool("MOM_BOOST_ENABLED", True)
MOM_BOOST_SCORE = _env_float("MOM_BOOST_SCORE", 25.0)     # |aggregate| >= this & agreeing
MOM_BOOST_MULT = _env_float("MOM_BOOST_MULT", 1.25)       # size multiplier on agreement
MOM_VETO_ENABLED = _env_bool("MOM_VETO_ENABLED", True)
MOM_VETO_SCORE = _env_float("MOM_VETO_SCORE", 50.0)       # |aggregate| >= this & against
MOM_VETO_BREADTH = _env_float("MOM_VETO_BREADTH", 0.75)   # breadth agreement with the move

# Liquidation cascade risk: block entries INTO the cascade side's downdraft.
CASCADE_VETO_ENABLED = _env_bool("CASCADE_VETO_ENABLED", True)
CASCADE_VETO_SCORE = _env_float("CASCADE_VETO_SCORE", 60.0)

# ChainVector Risk Index: market-stress kill switch for new entries.
RISK_VETO_ENABLED = _env_bool("RISK_VETO_ENABLED", True)
RISK_VETO_INDEX = _env_float("RISK_VETO_INDEX", 80.0)     # >= extreme -> no new entries

# Funding-squeeze gauge: don't enter against a crowded unwind.
SQUEEZE_VETO_ENABLED = _env_bool("SQUEEZE_VETO_ENABLED", True)
SQUEEZE_VETO_SCORE = _env_float("SQUEEZE_VETO_SCORE", 70.0)

# Kalshi prediction-market quote stability (nearest BTC market): a churning,
# fast-repricing prediction book against our direction = crowd repricing against us.
STABILITY_VETO_ENABLED = _env_bool("STABILITY_VETO_ENABLED", True)
STABILITY_VETO_MAX = _env_float("STABILITY_VETO_MAX", 25.0)   # stability_score below this
STABILITY_VETO_MOM = _env_float("STABILITY_VETO_MOM", 40.0)   # |pred momentum| against >= this

# Probability hard floor: never enter when the ensemble puts our side below this.
PROB_FLOOR_ENABLED = _env_bool("PROB_FLOOR_ENABLED", True)
PROB_FLOOR = _env_float("PROB_FLOOR", 0.42)

# ══════════════════════════════════════════════════════════════════════
# STANDALONE STRATEGIES (each behind a --flag; all OFF by default)
# ══════════════════════════════════════════════════════════════════════
STRAT_COOLDOWN_SEC = _env_float("STRAT_COOLDOWN_SEC", 300.0)

# --momentum : trend-following breakout on the cross-venue momentum scorecard.
MOMENTUM_ENABLED = _env_bool("MOMENTUM_ENABLED", False)
MOMENTUM_MIN_SCORE = _env_float("MOMENTUM_MIN_SCORE", 45.0)
MOMENTUM_MIN_BREADTH = _env_float("MOMENTUM_MIN_BREADTH", 0.7)
MOMENTUM_MAX_DISPERSION = _env_float("MOMENTUM_MAX_DISPERSION", 25.0)
MOMENTUM_STOP_PCT = _env_float("MOMENTUM_STOP_PCT", 0.8)
MOMENTUM_TP_PCT = _env_float("MOMENTUM_TP_PCT", 1.2)
MOMENTUM_SIZE = _env_float("MOMENTUM_SIZE", 0.5)

# --cascade-fade : fade forced-flow exhaustion after a liquidation cascade.
CASCADE_FADE_ENABLED = _env_bool("CASCADE_FADE_ENABLED", False)
CASCADE_FADE_MIN_SCORE = _env_float("CASCADE_FADE_MIN_SCORE", 60.0)
CASCADE_FADE_DECEL = _env_float("CASCADE_FADE_DECEL", 20.0)   # momentum must decelerate to |x|<=this
CASCADE_FADE_STOP_PCT = _env_float("CASCADE_FADE_STOP_PCT", 0.8)
CASCADE_FADE_TP_PCT = _env_float("CASCADE_FADE_TP_PCT", 1.0)
CASCADE_FADE_SIZE = _env_float("CASCADE_FADE_SIZE", 0.4)

# --squeeze : position for the funding-squeeze unwind direction.
SQUEEZE_ENABLED = _env_bool("SQUEEZE_ENABLED", False)
SQUEEZE_MIN_SCORE = _env_float("SQUEEZE_MIN_SCORE", 60.0)
SQUEEZE_STOP_PCT = _env_float("SQUEEZE_STOP_PCT", 1.0)
SQUEEZE_TP_PCT = _env_float("SQUEEZE_TP_PCT", 1.5)
SQUEEZE_SIZE = _env_float("SQUEEZE_SIZE", 0.4)

# --whale : follow strong, multi-window-aligned whale pressure.
WHALE_ENABLED = _env_bool("WHALE_ENABLED", False)
WHALE_MIN_SCORE = _env_float("WHALE_MIN_SCORE", 60.0)
WHALE_STOP_PCT = _env_float("WHALE_STOP_PCT", 0.8)
WHALE_TP_PCT = _env_float("WHALE_TP_PCT", 1.0)
WHALE_SIZE = _env_float("WHALE_SIZE", 0.4)

# Trading-hour block (UTC hours to sit out). Empty = trade 24/7.
BLOCKED_UTC_HOURS: tuple = tuple(
    int(x) for x in os.environ.get("BLOCKED_UTC_HOURS", "").split(",") if x.strip().isdigit()
)

# META enabled flag (canonical default ON; runtime-set by the CLI).
META_ENABLED = _env_bool("META_ENABLED", True)
META_LIVE = _env_bool("META_LIVE", True)
