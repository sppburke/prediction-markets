"""Shared exact-Decimal L2 order-book, Kalshi snapshot-reset, depth-walk, FIFO maker, and markout replay."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any, Callable, Sequence

ONE = Decimal("1")
ZERO = Decimal("0")
HUNDRED = Decimal("100")


def _d(val: Decimal | str | int) -> Decimal:
    if isinstance(val, float):
        raise TypeError("Use Decimal, str, or int for exact replay prices/sizes (never float)")
    return val if isinstance(val, Decimal) else Decimal(str(val))


@dataclass(frozen=True)
class WalkResult:
    filled_qty: Decimal
    unfilled_qty: Decimal
    gross_cost_usd: Decimal
    total_fee_usd: Decimal
    fills: tuple[tuple[Decimal, Decimal], ...]

    @property
    def complete(self) -> bool:
        return self.unfilled_qty == ZERO and self.filled_qty > ZERO


class L2Book:
    """Binary YES/NO bid-ladder L2 book implementing Kalshi Eye & native WS empty/reset semantics.

    Snapshot & integrity rules:
      1. First row of a new snapshot (`is_snapshot=True` with changed `(ts_recv_ns, seq)`) clears
         BOTH YES and NO ladders and resets snapshot corruption state.
      2. Known-empty snapshot: either Kalshi Eye (`side is None`, `seq is not None`, `ts_venue_ns is None`)
         OR native `kalshi_ws.py` (`side == ""`, zero price & zero size) produces a valid empty book.
      3. Unknown reset or any invalid price/size/side in a snapshot marks the entire snapshot corrupt
         (`_snap_corrupt=True`, `valid=False`), clearing both ladders and rejecting all subsequent rows
         of that snapshot until a new clean snapshot arrives.
      4. Negative resulting depth or invalid side/price on any delta invalidates the book until the
         next valid snapshot.
      5. Crossed books (`best_yes_bid + best_no_bid >= 1`) refuse taker execution.
    """

    def __init__(self) -> None:
        self.yes_bids: dict[Decimal, Decimal] = {}
        self.no_bids: dict[Decimal, Decimal] = {}
        self.valid: bool = False
        self.last_ts_recv_ns: int = -1
        self._active_snap_key: tuple[int, int | None] | None = None
        self._snap_corrupt: bool = False

    def _invalidate(self, *, mark_snap_corrupt: bool = False) -> None:
        self.yes_bids.clear()
        self.no_bids.clear()
        self.valid = False
        if mark_snap_corrupt:
            self._snap_corrupt = True

    def apply(
        self,
        *,
        ts_recv_ns: int,
        side: str | None,
        price: Decimal | str | int | None,
        size: Decimal | str | int | None,
        is_snapshot: bool,
        seq: int | None = None,
        ts_venue_ns: int | None = None,
    ) -> None:
        self.last_ts_recv_ns = ts_recv_ns
        if is_snapshot:
            snap_key = (ts_recv_ns, seq)
            if snap_key != self._active_snap_key:
                self.yes_bids.clear()
                self.no_bids.clear()
                self._active_snap_key = snap_key
                self._snap_corrupt = False
            if self._snap_corrupt:
                self.valid = False
                return
            if side is None:
                if seq is not None and ts_venue_ns is None:
                    self.valid = True  # Verified Kalshi Eye known-empty book snapshot
                else:
                    self._invalidate(mark_snap_corrupt=True)  # Unknown reset: wait for next snapshot
                return
            side_norm = side.lower()
            p = _d(price) if price is not None else ZERO
            sz = _d(size) if size is not None else ZERO
            if side_norm == "" and p == ZERO and sz == ZERO:
                # Native kalshi_ws.py explicit empty-book snapshot marker.
                self.valid = True
                return
            if side_norm not in ("yes", "no") or not (ZERO < p < ONE) or sz < ZERO:
                self._invalidate(mark_snap_corrupt=True)
                return
            ladder = self.yes_bids if side_norm == "yes" else self.no_bids
            if sz > ZERO:
                ladder[p] = sz
            else:
                ladder.pop(p, None)
            self.valid = True
            return

        # Delta update
        self._active_snap_key = None
        self._snap_corrupt = False
        if not self.valid:
            return
        if side is None or price is None or size is None:
            self._invalidate()
            return
        side_norm = side.lower()
        if side_norm not in ("yes", "no"):
            self._invalidate()
            return
        p = _d(price)
        delta = _d(size)
        if not (ZERO < p < ONE):
            self._invalidate()
            return
        ladder = self.yes_bids if side_norm == "yes" else self.no_bids
        new_sz = ladder.get(p, ZERO) + delta
        if new_sz < ZERO:
            self._invalidate()
            return
        if new_sz == ZERO:
            ladder.pop(p, None)
        else:
            ladder[p] = new_sz

    def best_yes_bid(self) -> tuple[Decimal, Decimal] | None:
        if not self.valid or not self.yes_bids:
            return None
        p = max(self.yes_bids)
        return p, self.yes_bids[p]

    def best_no_bid(self) -> tuple[Decimal, Decimal] | None:
        if not self.valid or not self.no_bids:
            return None
        p = max(self.no_bids)
        return p, self.no_bids[p]

    def best_yes_ask(self) -> tuple[Decimal, Decimal] | None:
        nb = self.best_no_bid()
        return (ONE - nb[0], nb[1]) if nb is not None else None

    def best_no_ask(self) -> tuple[Decimal, Decimal] | None:
        yb = self.best_yes_bid()
        return (ONE - yb[0], yb[1]) if yb is not None else None

    def is_crossed(self) -> bool:
        yb = self.best_yes_bid()
        nb = self.best_no_bid()
        return yb is not None and nb is not None and (yb[0] + nb[0]) >= ONE

    def is_two_sided_uncrossed(self) -> bool:
        yb = self.best_yes_bid()
        ya = self.best_yes_ask()
        return yb is not None and ya is not None and yb[0] < ya[0]

    def yes_mid(self) -> Decimal | None:
        if not self.is_two_sided_uncrossed():
            return None
        yb = self.best_yes_bid()
        ya = self.best_yes_ask()
        assert yb is not None and ya is not None
        return (yb[0] + ya[0]) / Decimal("2")

    def ask_levels(self, buy_side: str) -> list[tuple[Decimal, Decimal]]:
        """Executable ask ladder sorted cheapest-first for BUY_YES (1 - no_bid) or BUY_NO (1 - yes_bid)."""
        if not self.valid or self.is_crossed():
            return []
        side = buy_side.lower()
        if side == "yes":
            return sorted(((ONE - p, sz) for p, sz in self.no_bids.items() if sz > ZERO), key=lambda x: x[0])
        if side == "no":
            return sorted(((ONE - p, sz) for p, sz in self.yes_bids.items() if sz > ZERO), key=lambda x: x[0])
        raise ValueError(f"Unsupported buy_side: {buy_side!r}")

    def walk_taker(
        self,
        buy_side: str,
        contracts: Decimal | int | str,
        *,
        limit_price: Decimal | str = ONE,
        fee_fn: Callable[[Decimal, Decimal], Decimal] | None = None,
        order_fee_fn: Callable[[Sequence[tuple[Decimal, Decimal]]], Decimal] | None = None,
    ) -> WalkResult:
        """Walk executable opposite-side L2 depth up to limit_price with exact Decimal fees.

        Refuses execution on invalid or crossed books. Supply `order_fee_fn` (taking `[(qty, price), ...]`,
        matching `venue_physics.kalshi_multi_fill_fee` directly) for per-order accumulated rounding, or
        `fee_fn(qty, price)` for per-level fees (never both).
        """
        if fee_fn is not None and order_fee_fn is not None:
            raise ValueError("Pass at most one of fee_fn or order_fee_fn")
        target = _d(contracts)
        lim = _d(limit_price)
        if target <= ZERO:
            raise ValueError("contracts must be positive")
        if not self.valid or self.is_crossed():
            return WalkResult(ZERO, target, ZERO, ZERO, ())
        remaining = target
        gross = ZERO
        fees = ZERO
        fills: list[tuple[Decimal, Decimal]] = []
        for ask_p, avail in self.ask_levels(buy_side):
            if ask_p > lim or remaining <= ZERO:
                break
            qty = min(remaining, avail)
            fills.append((ask_p, qty))
            gross += ask_p * qty
            if fee_fn is not None:
                fees += fee_fn(qty, ask_p)
            remaining -= qty
        if order_fee_fn is not None and fills:
            fees = order_fee_fn([(qty, ask_p) for ask_p, qty in fills])
        return WalkResult(
            filled_qty=target - remaining,
            unfilled_qty=remaining,
            gross_cost_usd=gross,
            total_fee_usd=fees,
            fills=tuple(fills),
        )


@dataclass
class MakerFillEvent:
    ts_recv_ns: int
    price: Decimal
    qty: Decimal
    in_cancel_race: bool


class FifoMakerOrder:
    """Causal FIFO queue-simulated passive maker order with effective arrival and cancel latency."""

    def __init__(
        self,
        *,
        side: str,  # "yes" or "no" bid
        price: Decimal | str,
        qty: Decimal | int | str,
        effective_entry_ns: int,
        queue_ahead: Decimal | int | str,
    ) -> None:
        side_norm = side.lower()
        if side_norm not in ("yes", "no"):
            raise ValueError(f"Unsupported maker bid side: {side!r}")
        self.side = side_norm
        self.price = _d(price)
        self.remaining = _d(qty)
        self.effective_entry_ns = effective_entry_ns
        self.queue_ahead = max(ZERO, _d(queue_ahead))
        self.cancel_request_ns: int | None = None
        self.effective_cancel_ns: int | None = None
        self.fills: list[MakerFillEvent] = []

    def request_cancel(self, request_ns: int, cancel_delay_ns: int) -> None:
        if self.cancel_request_ns is None:
            self.cancel_request_ns = request_ns
            self.effective_cancel_ns = request_ns + max(0, cancel_delay_ns)

    def on_trade(self, *, ts_recv_ns: int, trade_price: Decimal | str, trade_qty: Decimal | str, aggressor_hits_bid: bool) -> Decimal:
        """Process an aggressor print; simultaneous print at effective_cancel_ns counts against cancel."""
        if self.remaining <= ZERO or not aggressor_hits_bid:
            return ZERO
        if ts_recv_ns < self.effective_entry_ns:
            return ZERO
        if self.effective_cancel_ns is not None and ts_recv_ns > self.effective_cancel_ns:
            return ZERO
        tp = _d(trade_price)
        tq = _d(trade_qty)
        if tq <= ZERO:
            return ZERO
        if tp > self.price:
            return ZERO
        in_race = (
            self.cancel_request_ns is not None
            and self.effective_cancel_ns is not None
            and self.cancel_request_ns <= ts_recv_ns <= self.effective_cancel_ns
        )
        if tp < self.price:
            self.queue_ahead = ZERO
            fill_q = min(self.remaining, tq)
        else:
            consume_q = min(self.queue_ahead, tq)
            self.queue_ahead -= consume_q
            leftover = tq - consume_q
            fill_q = min(self.remaining, leftover)
        if fill_q > ZERO:
            self.remaining -= fill_q
            self.fills.append(MakerFillEvent(ts_recv_ns=ts_recv_ns, price=self.price, qty=fill_q, in_cancel_race=in_race))
        return fill_q


class FifoMakerSimulator:
    """Cancel-on-move FIFO maker simulator pairing a resting `FifoMakerOrder` with live L2 updates."""

    def __init__(
        self,
        order: FifoMakerOrder,
        *,
        reference_yes_mid: Decimal | str,
        adverse_move_threshold: Decimal | str = Decimal("0.01"),
        cancel_delay_ns: int = 100_000_000,
    ) -> None:
        self.order = order
        self.reference_yes_mid = _d(reference_yes_mid)
        self.adverse_move_threshold = _d(adverse_move_threshold)
        if self.adverse_move_threshold <= ZERO:
            raise ValueError("adverse_move_threshold must be strictly positive")
        self.cancel_delay_ns = max(0, int(cancel_delay_ns))

    def on_book_update(self, book: L2Book, *, ts_recv_ns: int) -> bool:
        """Trigger cancel-on-move if the YES mid moves adversely against our resting bid side."""
        if self.order.remaining <= ZERO or self.order.cancel_request_ns is not None:
            return False
        if ts_recv_ns < self.order.effective_entry_ns:
            return False
        mid = book.yes_mid()
        if mid is None:
            return False
        # Buying YES suffers when YES mid drops; buying NO suffers when YES mid rises.
        adverse_move = (self.reference_yes_mid - mid) if self.order.side == "yes" else (mid - self.reference_yes_mid)
        if adverse_move >= self.adverse_move_threshold:
            self.order.request_cancel(ts_recv_ns, self.cancel_delay_ns)
            return True
        return False

    def on_trade(self, *, ts_recv_ns: int, trade_price: Decimal | str, trade_qty: Decimal | str, aggressor_hits_bid: bool) -> Decimal:
        return self.order.on_trade(
            ts_recv_ns=ts_recv_ns,
            trade_price=trade_price,
            trade_qty=trade_qty,
            aggressor_hits_bid=aggressor_hits_bid,
        )


def compute_maker_markouts(
    fills: Sequence[MakerFillEvent],
    yes_mid_series: Sequence[tuple[int, Decimal | str]],
    *,
    side: str,
    stream_end_ns: int | None = None,
    horizons_ns: tuple[int, int, int] = (100_000_000, 1_000_000_000, 5_000_000_000),
) -> dict[str, Any]:
    """Compute causal, side-correct weighted adverse markouts (cents) at 100ms / 1s / 5s with coverage counts.

    Positive markout means adverse selection (price moved against our passive bid fill):
      - `side == "yes"`: `(fill.price - future_yes_mid) * 100`
      - `side == "no"`:  `(fill.price - (1 - future_yes_mid)) * 100`

    A horizon `h` is counted as observed for a fill ONLY when `stream_end_ns >= fill.ts_recv_ns + h`
    and a valid midpoint exists at or before `fill.ts_recv_ns + h` (strictly causal).
    """
    side_norm = side.lower()
    if side_norm not in ("yes", "no"):
        raise ValueError(f"Unsupported maker side: {side!r}")
    from bisect import bisect_right

    mids = [(int(ts), _d(m)) for ts, m in yes_mid_series]
    for i in range(1, len(mids)):
        if mids[i][0] < mids[i - 1][0]:
            raise ValueError("yes_mid_series must be sorted by non-decreasing ts_recv_ns")
    ts_list = [ts for ts, _ in mids]
    end_ns = stream_end_ns if stream_end_ns is not None else (ts_list[-1] if ts_list else -1)

    labels = ("100ms", "1s", "5s")
    out_markouts: dict[str, Decimal | None] = {}
    obs_counts: dict[str, int] = {}

    for label, h_ns in zip(labels, horizons_ns):
        weighted_sum = ZERO
        total_qty = ZERO
        n_obs = 0
        for fill in fills:
            target_ts = fill.ts_recv_ns + int(h_ns)
            if end_ns < target_ts:
                continue
            pos = bisect_right(ts_list, target_ts) - 1
            if pos < 0:
                continue
            future_yes_mid = mids[pos][1]
            future_side_mid = future_yes_mid if side_norm == "yes" else (ONE - future_yes_mid)
            adverse_cents = (fill.price - future_side_mid) * HUNDRED
            weighted_sum += adverse_cents * fill.qty
            total_qty += fill.qty
            n_obs += 1
        obs_counts[label] = n_obs
        out_markouts[label] = (weighted_sum / total_qty) if total_qty > ZERO else None

    return {
        "eligible_fills": len(fills),
        "observed_counts": obs_counts,
        "coverage_counts": {label: (obs_counts[label], len(fills)) for label in labels},
        "markout_100ms_cents": out_markouts["100ms"],
        "markout_1s_cents": out_markouts["1s"],
        "markout_5s_cents": out_markouts["5s"],
    }
