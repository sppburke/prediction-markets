"""Shared exact-Decimal L2 order-book, Kalshi snapshot-reset, depth-walk, and FIFO maker replay."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Callable

ONE = Decimal("1")
ZERO = Decimal("0")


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
    """Binary YES/NO bid-ladder L2 book implementing Kalshi Eye's verified two-type empty semantics.

    Kalshi Eye snapshot rules (verified across r01..r34):
      1. First row of a new snapshot (`is_snapshot=True` with changed `seq` or `ts_recv_ns`) clears
         BOTH YES and NO ladders before applying levels.
      2. Known-empty snapshot (`side is None` and `seq is not None` and `ts_venue is None`) produces
         a valid empty book (`valid=True`, empty ladders).
      3. Unknown/corrupt reset (`side is None` and (`seq is None` or `ts_venue is not None`))
         invalidates the book (`valid=False`) until a subsequent valid snapshot restores it.
      4. Negative resulting depth on any delta invalidates the book until the next valid snapshot.
    """

    def __init__(self) -> None:
        self.yes_bids: dict[Decimal, Decimal] = {}
        self.no_bids: dict[Decimal, Decimal] = {}
        self.valid: bool = False
        self.last_ts_recv_ns: int = -1
        self._active_snap_key: tuple[int, int | None] | None = None

    def apply(
        self,
        *,
        ts_recv_ns: int,
        side: str | None,
        price: Decimal | str | None,
        size: Decimal | str | None,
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
            if side is None:
                if seq is not None and ts_venue_ns is None:
                    self.valid = True  # Verified known-empty book snapshot
                else:
                    self.valid = False  # Unknown reset: wait for valid snapshot
                return
            p = _d(price) if price is not None else ZERO
            sz = _d(size) if size is not None else ZERO
            if not (ZERO < p < ONE) or sz < ZERO:
                self.valid = False
                return
            ladder = self.yes_bids if side.lower() == "yes" else self.no_bids
            if sz > ZERO:
                ladder[p] = sz
            else:
                ladder.pop(p, None)
            self.valid = True
            return

        # Delta update
        self._active_snap_key = None
        if not self.valid:
            return
        if side is None or price is None or size is None:
            self.valid = False
            return
        p = _d(price)
        delta = _d(size)
        if not (ZERO < p < ONE):
            self.valid = False
            return
        ladder = self.yes_bids if side.lower() == "yes" else self.no_bids
        new_sz = ladder.get(p, ZERO) + delta
        if new_sz < ZERO:
            self.yes_bids.clear()
            self.no_bids.clear()
            self.valid = False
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

    def is_two_sided_uncrossed(self) -> bool:
        yb = self.best_yes_bid()
        ya = self.best_yes_ask()
        return yb is not None and ya is not None and yb[0] < ya[0]

    def ask_levels(self, buy_side: str) -> list[tuple[Decimal, Decimal]]:
        """Executable ask ladder sorted cheapest-first for BUY_YES (1 - no_bid) or BUY_NO (1 - yes_bid)."""
        if not self.valid:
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
    ) -> WalkResult:
        """Walk executable opposite-side L2 depth up to limit_price with exact per-level Decimal fees."""
        target = _d(contracts)
        lim = _d(limit_price)
        if target <= ZERO:
            raise ValueError("contracts must be positive")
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
        self.side = side.lower()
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
        # Trade must reach or trade through our resting bid price
        if tp > self.price:
            return ZERO
        in_race = (
            self.cancel_request_ns is not None
            and self.effective_cancel_ns is not None
            and self.cancel_request_ns <= ts_recv_ns <= self.effective_cancel_ns
        )
        if tp < self.price:
            # Traded strictly through our price level -> queue ahead cleared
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
