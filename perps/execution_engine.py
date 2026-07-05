"""Execution engine — SCAFFOLD (Phase 1 of META_FRAMEWORK_PLAN.md).

Separates execution into THREE distinct components, orchestrated by a state machine:

    EntryComponent   — fresh entry from a qualified MetaDecision (when flat, no recent context)
    ExitComponent    — stop / take-profit / belief-flip exits; tags WHY (profitable vs stopped)
    ReEntryComponent — after an exit, does NOT immediately re-enter. Requires the signal stack to
                       RE-QUALIFY (EV, DST/flow confidence) AND a favorable RETRACEMENT against the
                       trend, AND lets the REGIME decide aggressiveness:
                         TREND  -> aggressive re-join (short cooldown, pullback into the trend)
                         CHOP   -> very selective / stay flat (don't chase mean-reverting noise)

Core idea: the best re-entry is not "trend still down" but "trend still down AND we got a favorable
retracement AND renewed confirmation" -> trend participation, not one-shot prediction.

Consumes a `MetaDecision` (hft/meta_layer.py) + current price. Emits an `ExecAction`. NOT yet wired
to the live KalshiPerpManager — that integration is the final Phase-1 step.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional, Dict


@dataclass
class Position:
    direction: str            # "LONG" | "SHORT"
    entry_price: float
    size: float
    open_ts: float
    reason: str = ""


@dataclass
class ExecAction:
    kind: str                 # "ENTER" | "REENTER" | "EXIT" | "HOLD" | "WAIT" | "FLAT"
    direction: Optional[str] = None
    size: float = 0.0
    reason: str = ""
    detail: Dict = field(default_factory=dict)


def _sign(d: str) -> float:
    return 1.0 if d == "LONG" else -1.0


# ============================================================ ENTRY
class EntryComponent:
    """Fresh entry: a qualified MetaDecision while flat with no recent exit to re-join."""

    def __init__(self, min_ev: float = 0.0, min_p_win: float = 0.55, min_confidence: float = 0.30):
        self.min_ev = min_ev
        self.min_p_win = min_p_win
        self.min_confidence = min_confidence

    def evaluate(self, meta) -> Optional[ExecAction]:
        if meta.action not in ("LONG", "SHORT"):
            return None
        if meta.ev <= self.min_ev or meta.p_win < self.min_p_win or meta.confidence < self.min_confidence:
            return None
        if meta.size_fraction <= 0:
            return None
        return ExecAction("ENTER", meta.action, meta.size_fraction,
                          reason=f"fresh entry {meta.action} p_win={meta.p_win} ev={meta.ev} "
                                 f"regime={meta.regime}",
                          detail={"engines": meta.engines})


# ============================================================ EXIT
class ExitComponent:
    """Stop / take-profit / belief-flip exits. Tags the exit reason (drives re-entry behavior)."""

    def __init__(self, stop_pct: float = 0.6, tp_pct: float = 0.6, flip_margin: float = 0.10):
        self.stop_pct = stop_pct
        self.tp_pct = tp_pct
        self.flip_margin = flip_margin

    def evaluate(self, pos: Position, price: float, meta) -> Optional[ExecAction]:
        mv_pct = _sign(pos.direction) * (price - pos.entry_price) / pos.entry_price * 100.0
        if mv_pct <= -self.stop_pct:
            return ExecAction("EXIT", pos.direction, reason="STOP", detail={"pnl_pct": mv_pct, "profitable": False})
        if mv_pct >= self.tp_pct:
            return ExecAction("EXIT", pos.direction, reason="TAKE_PROFIT", detail={"pnl_pct": mv_pct, "profitable": True})
        # belief flip: meta now favors the opposite side beyond the margin
        opp = "SHORT" if pos.direction == "LONG" else "LONG"
        if meta.action == opp and abs(meta.score) >= self.flip_margin:
            return ExecAction("EXIT", pos.direction, reason="BELIEF_FLIP",
                              detail={"pnl_pct": mv_pct, "profitable": mv_pct > 0})
        return None


# ============================================================ RE-ENTRY
class ReEntryComponent:
    """After an exit, manage re-qualification + favorable retracement + regime-gated aggressiveness.

    State per post-exit episode: the exited direction, the exit time/price, and the running
    TREND EXTREME since exit (lowest price for a down-trend short, highest for an up-trend long).
    A 'favorable retracement' = price has moved AGAINST the trend off that extreme by >= pullback_bp
    (gives a better re-entry level), after which a renewed MetaDecision in the same direction fires.
    """

    def __init__(self, trend_cooldown: float = 30.0, chop_cooldown: float = 600.0,
                 mixed_cooldown: float = 180.0, pullback_bp: float = 12.0,
                 min_ev: float = 0.0, min_p_win: float = 0.56, min_confidence: float = 0.35,
                 allow_chop_reentry: bool = False, watch_max: float = 1800.0):
        self.trend_cooldown = trend_cooldown
        self.chop_cooldown = chop_cooldown
        self.mixed_cooldown = mixed_cooldown
        self.pullback_bp = pullback_bp
        self.min_ev = min_ev
        self.min_p_win = min_p_win
        self.min_confidence = min_confidence
        self.allow_chop_reentry = allow_chop_reentry
        self.watch_max = watch_max                # after this long with no re-entry, end the episode
        self._dir: Optional[str] = None
        self._exit_ts: float = 0.0
        self._extreme: Optional[float] = None     # trend extreme since exit (best continuation level)

    def active(self) -> bool:
        return self._dir is not None

    def expired(self, now: float) -> bool:
        return self._dir is not None and (now - self._exit_ts) >= self.watch_max

    def on_exit(self, direction: str, price: float, ts: float) -> None:
        self._dir = direction
        self._exit_ts = ts
        self._extreme = price

    def clear(self) -> None:
        self._dir = None
        self._extreme = None

    def update(self, price: float) -> None:
        """Track the trend extreme since exit (low for SHORT continuation, high for LONG)."""
        if self._dir is None or self._extreme is None:
            return
        if self._dir == "SHORT":
            self._extreme = min(self._extreme, price)
        else:
            self._extreme = max(self._extreme, price)

    def evaluate(self, meta, price: float, now: float) -> Optional[ExecAction]:
        if self._dir is None:
            return None
        # regime-gated cooldown + aggressiveness
        regime = meta.regime
        if regime == "TREND":
            cooldown = self.trend_cooldown
        elif regime == "CHOP":
            if not self.allow_chop_reentry:
                return None                       # mean-reverting: don't chase a re-join; stay flat
            cooldown = self.chop_cooldown
        else:
            cooldown = self.mixed_cooldown
        if now - self._exit_ts < cooldown:
            return None
        # must re-qualify in the SAME (continuing trend) direction
        if meta.action != self._dir:
            return None
        if meta.ev <= self.min_ev or meta.p_win < self.min_p_win or meta.confidence < self.min_confidence:
            return None
        if meta.size_fraction <= 0:
            return None
        # favorable retracement: price has pulled back AGAINST the trend off the extreme
        if self._extreme is None:
            return None
        retr_bp = _sign("LONG" if self._dir == "SHORT" else "SHORT") * 0.0  # placeholder
        # SHORT trend: extreme is the low; favorable = bounce UP off the low
        # LONG  trend: extreme is the high; favorable = dip DOWN off the high
        if self._dir == "SHORT":
            retr_bp = (price - self._extreme) / self._extreme * 1e4
        else:
            retr_bp = (self._extreme - price) / self._extreme * 1e4
        if retr_bp < self.pullback_bp:
            return None                           # no favorable retracement yet — wait
        d = self._dir
        return ExecAction("REENTER", d, meta.size_fraction,
                          reason=f"re-join {d} trend: retrace {retr_bp:.0f}bp off extreme + "
                                 f"re-confirm (p_win={meta.p_win}, regime={regime})",
                          detail={"retrace_bp": round(retr_bp, 1), "extreme": self._extreme})


# ============================================================ ORCHESTRATOR
class ExecutionEngine:
    """State machine: FLAT (with optional post-exit re-entry watch) / IN_POSITION."""

    def __init__(self, entry: Optional[EntryComponent] = None, exit_: Optional[ExitComponent] = None,
                 reentry: Optional[ReEntryComponent] = None):
        self.entry = entry or EntryComponent()
        self.exit = exit_ or ExitComponent()
        self.reentry = reentry or ReEntryComponent()
        self.position: Optional[Position] = None

    def step(self, meta, price: float, now: float) -> ExecAction:
        # IN POSITION -> only the exit component acts
        if self.position is not None:
            ex = self.exit.evaluate(self.position, price, meta)
            if ex is not None:
                d = self.position.direction
                self.position = None
                self.reentry.on_exit(d, price, now)   # arm the post-exit re-entry watch
                return ex
            return ExecAction("HOLD", self.position.direction, reason="in position")
        # FLAT. If a post-exit re-entry episode is active, ONLY the re-entry component may act
        # (don't immediately fresh-enter after an exit) until it re-qualifies or the watch expires.
        self.reentry.update(price)
        if self.reentry.active():
            re = self.reentry.evaluate(meta, price, now)
            if re is not None:
                self.position = Position(re.direction, price, re.size, now, re.reason)
                self.reentry.clear()
                return re
            if self.reentry.expired(now):
                self.reentry.clear()             # episode stale -> fresh entries allowed again
            else:
                return ExecAction("WAIT", reason="post-exit: awaiting re-qualify + favorable "
                                                  "retracement (no immediate re-entry)")
        # No active episode -> a truly fresh, qualified entry may fire.
        en = self.entry.evaluate(meta)
        if en is not None:
            self.position = Position(en.direction, price, en.size, now, en.reason)
            return en
        return ExecAction("WAIT", reason="flat — no qualified entry")


if __name__ == "__main__":
    # demo: down-trend with a profitable short, then re-join after a bounce + re-confirm
    from types import SimpleNamespace as MD
    eng = ExecutionEngine(reentry=ReEntryComponent(trend_cooldown=0.0, pullback_bp=10.0))

    def md(action, regime="TREND", p=0.62, ev=0.4, conf=0.5, score=-0.5, size=0.2):
        return MD(action=action, regime=regime, p_win=p, ev=ev, confidence=conf,
                  score=score, size_fraction=size, engines={})

    seq = [
        (100.0, md("SHORT"), "enter short"),
        (99.4,  md("SHORT"), "trend down, hold"),
        (98.8,  md("SHORT"), "TP hit -> exit profitable"),   # -1.2% favorable for short = TP
        (98.6,  md("SHORT"), "trend continues, extreme=98.6"),
        (98.9,  md("SHORT"), "bounce +30bp off low + re-confirm -> RE-ENTER"),
    ]
    t = 0.0
    for px, m, note in seq:
        a = eng.step(m, px, t); t += 1
        print(f"px={px:6.2f} {note:42s} -> {a.kind:7s} {a.reason}")
    print("\nchop regime: re-entry should be blocked ->",
          ExecutionEngine(reentry=ReEntryComponent(allow_chop_reentry=False)).reentry.evaluate(
              md("SHORT", regime="CHOP"), 99.0, 999.0))
