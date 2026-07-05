# Kalshi BTC Perps Trader — ChainVector Edition

A BTC perpetual-futures trader for [Kalshi](https://kalshi.com) (market `KXBTCPERP`) with
[ChainVector](https://chainvector.com) as the **sole derived-signals provider**. All market
intelligence — probability ensembles, momentum scorecards, regime detection, volatility,
positioning, liquidation cascade risk, whale pressure, funding squeezes and Kalshi
prediction-market stability — comes from one API. Kalshi supplies only the raw execution
price (WebSocket mark) and order execution.

Ported from a proven live build: the Kalshi execution layer (signed REST client, WebSocket
mark feed, position manager with stop/target/liquidation monitoring, position adoption and
orphan-order cleanup)

## Quick start

```bash
pip install -r requirements.txt
cp .env.example .env            # add your CHAINVECTOR_API_KEY
# put your Kalshi credentials next to the script:
#   apikey.txt  — Kalshi API key id (UUID, one line)
#   key.pem     — Kalshi RSA private key (PEM)

# dry-run first (simulated fills, real signals):
python kalshi_perps_trader.py --meta --prod

# the canonical live run:
python kalshi_perps_trader.py --meta --live --prod --notional 3000 --leverage 5
```

## Architecture

```
ChainVector API (sole signals provider)
  /signals/snapshot  /probability  /regime  /momentum  /volatility  /indicators
  /candles  /risk-index  /positioning  /liquidations/heatmap
  /predictions/{markets,stability,edge}  /options/implied-probability
        │  (CVSignalFeed: budgeted polling, freshness-stamped blocks)
        ▼
  named dict (btc_* keys)
        ▼
  MetaDecisionLayer ── ScoreEngines: DST · prob · momentum · range24h · whale · squeeze
        │               RegimeGate (ChainVector /regime, Hurst fallback)
        │               blended score -> EV gate -> fractional Kelly size
        ▼
  Entry gates (vetoes + boosts)  ←  momentum / cascade / risk-index / squeeze /
        │                            prediction-stability / probability floor
        ▼
  ExecutionEngine (entry / exit / re-entry state machine)
        ▼
  KalshiPerpManager ── signed REST orders (IOC marketable limits)
  KalshiPerpWS      ── real-time mark, funding, OFI/CVD
```

### Meta-layer engines (`--meta`, the default)

| Engine | ChainVector source | Role |
|---|---|---|
| `dst` | `/indicators` (5m EMA9/21, RSI-14), `/candles` (VWAP dist, 1h change) | Dempster–Shafer fusion of the four chop-stable mean-reversion signals |
| `prob` | `/probability` (six-estimator ensemble, target = spot) | P(above) at the meta horizon — direct EV weight |
| `momentum` | `/momentum` via `/signals/snapshot` | Futures momentum scorecard (−100..+100), breadth-scaled |
| `range24h` | `/candles` (24h range position + trend) | Long the 24h lows in chop; with-trend pullbacks in trends (shadow until validated) |
| `whale` | `/signals/snapshot` whale-pressure block | $100k+ print net aggression |
| `squeeze` | `/signals/snapshot` squeeze block | Position against the crowded side when a squeeze sets up |
| `optprob` | `/options/implied-probability` (opt-in `--options-engine`) | Deribit risk-neutral P(above) |

The **RegimeGate** weights engines per regime (mixture-of-experts): CHOP up-weights the
mean-reversion stack, TREND trusts momentum/with-trend engines. It reads ChainVector's
`/regime` classification (Hurst + variance-ratio + ADX + vol-ratio) and falls back to raw
Hurst thresholds.

### Entry gates (applied to every entry — meta and standalone)

| Gate | Signal | Behavior |
|---|---|---|
| Momentum veto/boost | `/momentum` aggregate + breadth | ≥ 50 against (breadth-confirmed) → **veto**; ≥ 25 agreeing → size × 1.25 |
| Cascade veto | `/liquidations/cascade-risk` (snapshot) | Risk ≥ 60 with the cascade side dumping into our direction → **veto** |
| Risk-index veto | `/risk-index` | Composite stress ≥ 80 → no new entries |
| Squeeze veto | snapshot squeeze block | Score ≥ 70 pointing against the trade → **veto** |
| Prediction stability veto | `/predictions/stability` (nearest Kalshi BTC market) | Churning book (stability ≤ 25) repricing against us (\|momentum\| ≥ 40) → **veto** |
| Probability floor | `/probability` ensemble | P(our side) < 0.42 → **veto** |

Vetoed entries are recorded to `logs_meta/meta_gate_vetoes.csv` with full context so the
vetoes can be validated from forward outcomes. Every entry records the prediction-market
`edge`/`stability` and other observational signals into the trade metrics.

### Standalone strategies (each behind a flag, combinable)

| Flag | Strategy |
|---|---|
| `--momentum` | Trend-follow the scorecard: \|aggregate\| ≥ 45, breadth ≥ 0.7, dispersion ≤ 25, TREND regime only. Stop 0.8% / TP 1.2% |
| `--cascade-fade` | Fade forced-flow exhaustion: cascade risk ≥ 60 and momentum decelerated → enter against the flush. Stop 0.8% / TP 1.0% |
| `--squeeze` | Enter in the squeeze unwind direction when score ≥ 60. Stop 1.0% / TP 1.5% |
| `--whale` | Follow whale pressure ≥ 60 with 1m/5m windows aligned. Stop 0.8% / TP 1.0% |

Standalone entries share the same entry gates and a 300s cooldown (`--cooldown`).

## Command-line flags

| Flag | Default | Description |
|---|---|---|
| `--dry-run` | ✔ (default) | Simulate fills, record trades, no real orders |
| `--live` | off | Place REAL orders on Kalshi (requires perps enabled on the key) |
| `--prod` | off (demo) | Use Kalshi production environment |
| `--demo` | ✔ (default) | Use Kalshi demo environment |
| `--ticker T` | `KXBTCPERP` / `KXBTCPERP1` | Override the market ticker |
| `--notional N` | 3000 | Dollar notional per position |
| `--leverage L` | 5 | Target leverage (capped by market max; auto-reduced so the stop stays inside liquidation) |
| `--meta` | ✔ (default when no strategy flag) | Meta-layer framework: engines → regime gate → EV/Kelly → entry/exit/re-entry |
| `--no-meta` | off | Disable the meta layer (run only standalone strategies) |
| `--momentum` | off | Standalone momentum-scorecard strategy |
| `--cascade-fade` | off | Standalone cascade-exhaustion fade |
| `--squeeze` | off | Standalone funding-squeeze strategy |
| `--whale` | off | Standalone whale-pressure strategy |
| `--options-engine` | off | Add the Deribit options-implied P(above) meta engine |
| `--prob-horizon H` | `1h` | Probability-engine horizon (30s–24h, e.g. `15m`, `4h`) |
| `--no-mom-veto` | off | Disable the momentum strong-against veto |
| `--no-vetoes` | off | Disable ALL entry vetoes (signals still recorded) |
| `--trend-trade-live` | off | Trade with-trend pullbacks live (default: shadow-log until validated) |
| `--block-hours H,H` | none | UTC hours to sit out, e.g. `0,1,2,3` |
| `--cooldown S` | 300 | Seconds between standalone-strategy entries |
| `--keep-on-exit` | off | Don't flatten on shutdown; next start adopts the position |

Every constant is also overridable via environment variables — see `perps/config.py`
(sizing, execution mechanics, ChainVector poll cadences, meta thresholds, gate levels,
strategy parameters).

## Execution layer (ported intact)

- **`perps/kalshi_client.py`** — signed Kalshi REST client (RSA-PSS request signing),
  markets/orders/positions/balance endpoints.
- **`perps/kalshi_ws.py`** — threaded WebSocket: real-time mark, bid/ask, funding,
  order-flow imbalance and CVD from the trade stream.
- **`perps/kalshi_perp_manager.py`** — one-position manager: sizing from notional and
  leverage, liquidation-distance safety (auto-deleverages so the stop sits ≥ 2× inside
  liquidation), IOC marketable-limit entries with escalating crosses, stop/target/
  liquidation monitoring at 4 Hz, startup position adoption, orphan-order cleanup,
  trade CSV ledger.
- **`perps/execution_engine.py`** — entry / exit (stop, TP, belief-flip) / re-entry
  state machine driven by meta decisions.

## Safety model

- Dry-run is the default; `--live` is explicit.
- The meta path opens positions with a wide 2% catastrophic safety stop at the manager
  level; the execution engine owns the real exits (1% stop, 0.8% TP, belief-flip).
- Kalshi mark is the only monitoring price — no cross-venue basis risk on stops.
- On restart, resting orders are cancelled and any live position is adopted and
  re-monitored.
- ChainVector outages fail OPEN for gates (missing signal ≠ veto) but the meta layer
  goes FLAT when fewer than 2 engines have fresh data — a dead feed stops new entries
  rather than trading blind.

## Logs

| File | Content |
|---|---|
| `logs_meta/kalshi_perps_trader.log` | Full session log |
| `logs_meta/kalshi_meta_trades.csv` | Trade ledger (entries/exits, fees, PnL) |
| `logs_meta/meta_exits.csv` | Per-trade calibration rows: PnL, MAE/MFE, hold, engine votes, gate context |
| `logs_meta/meta_shadow.csv` | With-trend pullback entries observed but not traded |
| `logs_meta/meta_gate_vetoes.csv` | Entries blocked by ChainVector vetoes, with full context |

`meta_exits.csv` is the calibration loop: use realized win/loss stats to set
`META_AVG_WIN`, `META_AVG_LOSS` and `META_ENTRY_PWIN`.

## ChainVector API budget

Steady-state polling is ~24 requests/min (Developer tier is 60/min): the fast
`/signals/snapshot` every 6s carries spot, momentum, whale, cascade, funding and squeeze
in one call; medium blocks (`/regime`, `/probability`, `/predictions/stability`) every
30s; slow blocks (volatility, indicators, candles, risk, positioning, edge) every 60–90s;
market discovery and heatmaps every 5 min. All cadences are env-tunable (`CV_*_SEC`).
