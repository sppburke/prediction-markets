"""Receipt-ordered, single-contract replay on bounded Arrow projections."""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from dataclasses import dataclass, field, replace
from decimal import Decimal
from itertools import groupby
from types import MappingProxyType
from typing import TYPE_CHECKING, Literal

from . import replay, venue_physics
from .replay import ONE, ZERO, FifoMakerOrder, L2Book, MakerFillEvent

if TYPE_CHECKING:
    import pyarrow as pa

KALSHI = "kalshi_eye"
PMUS = "pmdata_polymarket_us"
CLOCK_COLUMNS = {
    KALSHI: ("ticker", "ts_recv", "ts_venue"),
    PMUS: ("market_slug", "local_timestamp", "timestamp"),
}
L2_COLUMNS = {
    (KALSHI, False): (*CLOCK_COLUMNS[KALSHI], "is_snapshot", "seq", "side", "price", "size"),
    (KALSHI, True): (*CLOCK_COLUMNS[KALSHI], "trade_id", "taker_side", "yes_price", "size", "is_block_trade"),
    (PMUS, False): (*CLOCK_COLUMNS[PMUS], "event_type", "state", "bid_prices", "bid_sizes",
                    "offer_prices", "offer_sizes"),
    (PMUS, True): (*CLOCK_COLUMNS[PMUS], "event_type", "state", "trade_id", "maker_side",
                   "taker_side", "price", "quantity"),
}
Side = Literal["yes", "no"]
Level = tuple[Side, Decimal, Decimal]


def bounded_batch(
    batch: pa.RecordBatch, *, dataset: str, bounds_ns: tuple[int, int],
    contracts: Collection[str], ordinal_start: int = 0,
) -> pa.RecordBatch:
    """Replace source clocks with exact UTC integers. Keep only [lo, hi) on both clocks."""
    return _project_clocks(batch, dataset=dataset, bounds_ns=bounds_ns, contracts=contracts,
                           ordinal_start=ordinal_start, before_trade_filter=False)


def _project_clocks(
    batch: pa.RecordBatch, *, dataset: str, bounds_ns: tuple[int, int],
    contracts: Collection[str], ordinal_start: int, before_trade_filter: bool,
) -> pa.RecordBatch:
    import pyarrow as pa
    import pyarrow.compute as pc

    contract, receipt, venue = CLOCK_COLUMNS[dataset]
    # PMData writes untagged UTC nanoseconds. Kalshi Eye requires the explicit UTC tag.
    expected = pa.timestamp("ns", tz="UTC" if dataset == KALSHI else None)
    for name in (receipt, venue):
        if batch[name].type != expected:
            raise ValueError(f"{name} must be {expected}")
        batch = batch.set_column(batch.schema.get_field_index(name), name, batch[name].view(pa.int64()))
    lo, hi = bounds_ns
    if type(lo) is not int or type(hi) is not int or lo >= hi:
        raise ValueError("invalid nanosecond bounds")
    keep = pc.is_in(batch[contract], value_set=pa.array(contracts, type=pa.string()))
    for name in (receipt, venue):
        clock = batch[name]
        within = pc.and_(pc.greater_equal(clock, lo), pc.less(clock, hi))
        keep = pc.and_(keep, within.fill_null(name == venue))
    if dataset == PMUS and not before_trade_filter:
        keep = pc.and_(keep, pc.less_equal(batch[venue], batch[receipt]).fill_null(True))
    indices = pc.indices_nonzero(keep).cast(pa.int64())
    if len(indices) != len(batch):
        batch = batch.take(indices)
    return batch.append_column("source_ordinal", pc.add(indices, ordinal_start))


@dataclass(frozen=True, slots=True)
class BookRow:
    source: str
    contract: str
    ts_recv_ns: int
    ts_venue_ns: int | None
    source_ordinal: int
    is_snapshot: bool
    seq: int | None
    side: str | None
    price: Decimal | None
    size: Decimal | None
    # One PMData row replaces both ladders. None denotes an unavailable snapshot.
    levels: tuple[Level, ...] | None = None


@dataclass(frozen=True, slots=True)
class TradePrint:
    source: str
    contract: str
    ts_recv_ns: int
    ts_venue_ns: int | None
    source_ordinal: int
    trade_id: str
    side: Side
    price: Decimal
    qty: Decimal
    reduction_ns: int | None = None


def _amount(value: float | Decimal | int, scale: int) -> Decimal:
    if not isinstance(value, (float, Decimal, int)) or isinstance(value, bool):
        raise ValueError("missing or nonnumeric level")
    number = value if isinstance(value, Decimal) else Decimal(str(value))
    if not number.is_finite():
        raise ValueError("off-grid level")
    if scale % number.as_integer_ratio()[1] == 0:
        return number
    # Archived DOUBLE snapshots accumulate sub-nanocontract residuals. Exact inputs must match.
    nearest = (number * scale).to_integral_value() / scale
    if not isinstance(value, float) or abs(number - nearest) > Decimal("1e-9"):
        raise ValueError("off-grid level")
    return nearest


def _pm_levels(row: dict) -> tuple[Level, ...] | None:
    if row["state"] != "MARKET_STATE_OPEN" or row["timestamp"] is None:
        return None
    levels = []
    for prefix, side in (("bid", "yes"), ("offer", "no")):
        prices, sizes = row[prefix + "_prices"], row[prefix + "_sizes"]
        if not prices or not sizes or len(prices) != len(sizes):
            return None
        previous = ONE
        for price, size in zip(prices, sizes):
            p, q = _amount(price, 10_000), _amount(size, 100)
            bid = p if side == "yes" else ONE - p
            if not (ZERO < bid < previous and q > ZERO):
                return None
            levels.append((side, bid, q))
            previous = bid
    return tuple(levels)


def _trade(source: str, row: dict) -> tuple[Side, Decimal, Decimal] | None:
    taker = row["taker_side"]
    if source == KALSHI:
        if row.get("is_block_trade", False) is not False or taker not in ("yes", "no"):
            return None
        hit_yes = taker == "no"
        price, qty = _amount(row["yes_price"], 10_000), _amount(row["size"], 100)
    else:
        if row["timestamp"] is not None and row["timestamp"] > row["local_timestamp"]:
            return None
        if row["event_type"] != "trade" or row["state"] != "TRADE_STATE_NEW":
            return None
        if {row["maker_side"], taker} != {"ORDER_SIDE_BUY", "ORDER_SIDE_SELL"}:
            return None
        hit_yes = taker == "ORDER_SIDE_SELL"
        price, qty = _amount(row["price"], 10_000), _amount(row["quantity"], 100)
    if not (ZERO < price < ONE and qty > ZERO):
        return None
    return ("yes", price, qty) if hit_yes else ("no", ONE - price, qty)


def project_events(
    batches: Iterable[pa.RecordBatch], *, dataset: str, trades: bool,
    bounds_ns: tuple[int, int], contracts: Collection[str],
) -> Iterator[BookRow | TradePrint]:
    """Consume a table's batches in stable source order, including initialization and tails."""
    contract, receipt, venue = CLOCK_COLUMNS[dataset]
    ordinal = 0
    identities = {}
    for raw in batches:
        batch = _project_clocks(raw, dataset=dataset, bounds_ns=bounds_ns, contracts=contracts,
                                ordinal_start=ordinal, before_trade_filter=trades)
        ordinal += len(raw)
        for row in batch.to_pylist():
            key = dataset, row[contract], row[receipt], row[venue], row["source_ordinal"]
            if trades:
                trade_id = row["trade_id"]
                if not isinstance(trade_id, str) or not trade_id.strip():
                    raise ValueError("missing trade identity")
                # Re-deliveries can have different receipt clocks, never different eligibility.
                if dataset == KALSHI:
                    identity = (row[venue], row["taker_side"], row["yes_price"], row["size"],
                                row.get("is_block_trade", False))
                else:
                    identity = (row[venue], row["event_type"], row["state"], row["maker_side"],
                                row["taker_side"], row["price"], row["quantity"])
                if identities.setdefault((row[contract], trade_id), identity) != identity:
                    raise ValueError("conflicting trade identity")
                trade = _trade(dataset, row)
                if trade is not None:
                    yield TradePrint(*key, trade_id, *trade)
            elif dataset == PMUS:
                if row["event_type"] != "marketData":
                    continue
                try:
                    levels = _pm_levels(row)
                except ValueError:
                    levels = None
                yield BookRow(*key, True, None, None, None, None, levels)
            else:
                if type(row["is_snapshot"]) is not bool:
                    raise ValueError("unknown snapshot boundary")
                side = row["side"]
                try:
                    price = _amount(row["price"], 10_000) if side is not None else None
                    size = _amount(row["size"], 100) if side is not None else None
                except ValueError:
                    side, price, size = "invalid", None, None
                yield BookRow(*key, row["is_snapshot"], row["seq"], side, price, size)


def _event_order(event: BookRow | TradePrint) -> tuple:
    if isinstance(event, TradePrint):
        return event.ts_recv_ns, 1, 0, event.source_ordinal
    seq = event.seq if event.source == KALSHI else 0
    return event.ts_recv_ns, 0, -1 if seq is None else seq, event.source_ordinal


def _reduction_key(row: BookRow) -> tuple | None:
    if (not row.is_snapshot and row.ts_venue_ns is not None and row.side is not None
            and row.size is not None and row.size < ZERO):
        return row.ts_venue_ns, row.side.lower(), row.price, -row.size
    return None


def _receipt_start(tape: list[BookRow | TradePrint], index: int) -> int:
    while index and tape[index - 1].ts_recv_ns == tape[index].ts_recv_ns:
        index -= 1
    return index


def _link_prefixes(tape: list[BookRow | TradePrint], prints: dict[tuple, int | None]) -> dict[int, int]:
    """A print needs the snapshot that initialized its reduction, even across a later reset."""
    prefixes = {}
    snapshot = None
    for i, row in enumerate(tape):
        if not isinstance(row, BookRow):
            continue
        if row.is_snapshot:
            if snapshot is None or tape[snapshot].ts_recv_ns != row.ts_recv_ns:
                snapshot = _receipt_start(tape, i)
            continue
        key = _reduction_key(row)
        if key not in prints:
            continue
        index = prints[key]
        if index is None or index in prefixes:
            raise ValueError("ambiguous reduction linkage")
        # A reduction arriving after the print counts for ambiguity but cannot authorize a fill.
        prefixes[index] = snapshot if snapshot is not None and i < index else index
    return prefixes


def _ordered(events: Iterable[BookRow | TradePrint]) -> tuple[list[BookRow | TradePrint], dict[int, int]]:
    market = None
    previous = None
    latest_venue = -1
    trades = {}
    prints = {}
    tape = []
    for event in sorted(events, key=_event_order):
        if market is None:
            market = event.source, event.contract
        if market != (event.source, event.contract) or event.source not in CLOCK_COLUMNS:
            raise ValueError("one registered source and contract required")
        if isinstance(event, TradePrint):
            if event.reduction_ns is not None:
                raise ValueError("use original trades for reduction linkage")
            identity = event.ts_venue_ns, event.side, event.price, event.qty
            if event.trade_id in trades:
                if trades[event.trade_id] != identity:
                    raise ValueError("conflicting trade identity")
                continue
            trades[event.trade_id] = identity
            if event.source == KALSHI and event.ts_venue_ns is not None:
                prints[identity] = None if identity in prints else len(tape)
        elif event.source == PMUS and event.ts_venue_ns is not None:
            if event.ts_venue_ns < latest_venue or event.ts_venue_ns > event.ts_recv_ns:
                continue
            latest_venue = event.ts_venue_ns
        key = _event_order(event)
        if previous == key:
            raise ValueError("unresolved source order")
        previous = key
        tape.append(event)
    return tape, _link_prefixes(tape, prints) if prints else {}


class _WindowTape(tuple):
    """Window selection has already resolved ordering and duplicate trades."""


def window_events(
    events: Iterable[BookRow | TradePrint], *, windows_ns: Sequence[tuple[int, int]], tail_ns: int,
) -> tuple[BookRow | TradePrint, ...]:
    """Merge inclusive windows with initialization prefixes, tails and book reach evidence."""
    if not windows_ns or tail_ns < 0 or any(start > end for start, end in windows_ns):
        raise ValueError("invalid replay windows")
    tape, prefixes = _ordered(events)
    cursor = 0
    snapshot = None
    ranges = []
    for start, end in sorted(windows_ns):
        while cursor < len(tape) and tape[cursor].ts_recv_ns <= start:
            row = tape[cursor]
            if (isinstance(row, BookRow) and row.is_snapshot
                    and (snapshot is None or tape[snapshot].ts_recv_ns != row.ts_recv_ns)):
                snapshot = _receipt_start(tape, cursor)
            cursor += 1
        if snapshot is None:
            raise ValueError("missing initialization snapshot")
        first, stop = snapshot, end + tail_ns
        if ranges and tape[first].ts_recv_ns <= ranges[-1][1]:
            first, previous_stop = ranges.pop()
            stop = max(stop, previous_stop)
        ranges.append((first, stop))
    if prefixes:
        # Scan backwards so a newly included print can require an even earlier generation.
        expanded = []
        for first, stop in reversed(ranges):
            end = bisect_right(tape, stop, key=lambda event: event.ts_recv_ns)
            if expanded and expanded[-1][0] < end:
                end, stop = expanded.pop()
                first = min(first, end)
            while end > first:
                end -= 1
                if end in prefixes:
                    first = min(first, prefixes[end])
            expanded.append((first, stop))
        ranges = expanded[::-1]
    selected = []
    for index, (first, stop) in enumerate(ranges):
        limit = ranges[index + 1][0] if index + 1 < len(ranges) else len(tape)
        proof = None
        for i in range(first, limit):
            event = tape[i]
            if proof is not None and event.ts_recv_ns > proof:
                break
            if event.ts_recv_ns >= stop and isinstance(event, BookRow):
                # A later receipt proves the stream reached the horizon. Its prints do not belong.
                proof = event.ts_recv_ns
            if event.ts_recv_ns <= stop or isinstance(event, BookRow):
                selected.append(event)
    return _WindowTape(selected)


def _fresh(source: str, receipt: int, venue: int | None, cut: int, age: int) -> bool:
    if receipt < 0 or not 0 <= cut - receipt <= age:
        return False
    if source == KALSHI:
        return venue is None or venue <= cut
    return venue is not None and venue <= receipt and cut - venue <= age


@dataclass(frozen=True)
class _BookView(L2Book):
    """An immutable copy of both ladders. Read methods, including walks, stay in L2Book."""

    yes_bids: MappingProxyType
    no_bids: MappingProxyType
    valid: bool
    last_ts_recv_ns: int


@dataclass(frozen=True, slots=True)
class MidState:
    source: str
    contract: str
    ts_recv_ns: int
    ts_venue_ns: int | None
    generation: int
    yes_mid: Decimal | None


@dataclass(frozen=True, slots=True)
class BookFrame:
    source: str
    contract: str
    ts_recv_ns: int
    ts_venue_ns: int | None
    generation: int
    book: _BookView
    rows: tuple[BookRow, ...]
    prints: tuple[TradePrint, ...]
    shared: bool = True

    def eligible(self, cut_ns: int, max_book_age_ns: int) -> bool:
        return (self.book.valid and self.book.is_two_sided_uncrossed()
                and _fresh(self.source, self.book.last_ts_recv_ns, self.ts_venue_ns, cut_ns, max_book_age_ns))

    @property
    def mid_state(self) -> MidState:
        return MidState(self.source, self.contract, self.book.last_ts_recv_ns, self.ts_venue_ns,
                        self.generation, self.book.yes_mid())


def _with_cuts(
    frames: Iterable[BookFrame], cuts_ns: Iterable[int], *, shared: bool,
) -> Iterator[BookFrame]:
    cuts = iter(sorted(set(cuts_ns)))
    cut = next(cuts, None)
    last = None
    for frame in frames:
        if last is not None and frame.ts_recv_ns <= last.ts_recv_ns:
            raise ValueError("expected strictly increasing complete frames")
        while cut is not None and cut <= frame.ts_recv_ns:
            if cut < frame.ts_recv_ns:
                if last is None:
                    raise ValueError("missing initialization snapshot")
                yield replace(last, ts_recv_ns=cut, rows=(), prints=(), shared=shared)
            cut = next(cuts, None)
        yield frame
        last = frame
    while cut is not None:
        if last is None:
            raise ValueError("missing initialization snapshot")
        yield replace(last, ts_recv_ns=cut, rows=(), prints=(), shared=shared)
        cut = next(cuts, None)


def _receipts(events: Iterable[BookRow | TradePrint]) -> Iterator[BookFrame]:
    book = L2Book()
    generation = 0
    venue = None
    reductions = {}
    tape = events if isinstance(events, _WindowTape) else _ordered(events)[0]
    for receipt, group in groupby(tape, key=lambda event: event.ts_recv_ns):
        rows, prints = [], []
        snapshot_levels = {}
        for event in group:
            if isinstance(event, TradePrint):
                key = event.ts_venue_ns, event.side, event.price, event.qty
                if key in reductions:
                    event = replace(event, reduction_ns=reductions[key])
                prints.append(event)
                continue
            if event.source == PMUS:
                venue = event.ts_venue_ns
                generation += 1
                book = L2Book()
                for side, p, q in event.levels or ((None, None, None),):
                    book.apply(ts_recv_ns=receipt, ts_venue_ns=venue, is_snapshot=True,
                               side=side, price=p, size=q)
            else:
                if rows and rows[-1].seq != event.seq and (rows[-1].seq is None or event.seq is None):
                    raise ValueError("unresolved sequence at receipt")
                if event.is_snapshot:
                    if not rows or not rows[-1].is_snapshot or rows[-1].seq != event.seq:
                        generation += 1
                        venue = None
                        snapshot_levels.clear()
                    level = (event.side or "").lower(), event.price
                    if snapshot_levels.setdefault(level, event.size) != event.size:
                        raise ValueError("conflicting snapshot level")
                book.apply(ts_recv_ns=receipt, ts_venue_ns=event.ts_venue_ns, is_snapshot=event.is_snapshot,
                           seq=event.seq, side=event.side, price=event.price, size=event.size)
                if event.ts_venue_ns is not None and (venue is None or event.ts_venue_ns > venue):
                    venue = event.ts_venue_ns
                if book.valid and (key := _reduction_key(event)) is not None:
                    reductions[key] = receipt
            rows.append(event)
        if not generation:
            raise ValueError("missing initialization snapshot")
        if rows:
            view = _BookView(MappingProxyType(book.yes_bids.copy()), MappingProxyType(book.no_bids.copy()),
                             book.valid, book.last_ts_recv_ns)
        yield BookFrame(event.source, event.contract, receipt, venue, generation, view, tuple(rows), tuple(prints))
    if not generation:
        raise ValueError("missing initialization snapshot")


def receipt_frames(
    events: Iterable[BookRow | TradePrint], *, cuts_ns: Sequence[int] = (),
) -> Iterator[BookFrame]:
    """Publish complete receipt groups, interleaving scheduled cuts with the prior immutable state."""
    yield from _with_cuts(_receipts(events), cuts_ns, shared=True)


@dataclass(frozen=True, slots=True)
class MakerRequest:
    order_id: str
    scenario: str
    source: str
    contract: str
    side: Side
    price: Decimal
    qty: Decimal
    decision_ns: int
    effective_entry_ns: int
    cancel_delay_ns: int
    deadline_ns: int | None = None
    include_entry: bool = field(default=False, kw_only=True)
    require_link: bool = field(default=True, kw_only=True)

    def __post_init__(self) -> None:
        if (not self.scenario or not self.order_id or self.side not in ("yes", "no")
                or not isinstance(self.price, Decimal) or not isinstance(self.qty, Decimal)
                or not self.price.is_finite() or not self.qty.is_finite()
                or not ZERO < self.price < ONE or self.qty <= ZERO):
            raise ValueError("invalid maker request")
        clocks = (self.decision_ns, self.effective_entry_ns, self.cancel_delay_ns)
        if (any(type(t) is not int for t in clocks)
                or (self.deadline_ns is not None and type(self.deadline_ns) is not int)
                or self.cancel_delay_ns < 0 or self.effective_entry_ns < self.decision_ns
                or (self.deadline_ns is not None and self.deadline_ns < self.effective_entry_ns)):
            raise ValueError("invalid maker timing")

    def accepts(self, trade: TradePrint, arrival_venue_ns: int | None) -> bool:
        entry, venue = self.effective_entry_ns, trade.ts_venue_ns
        if trade.side != self.side or venue is None or not entry <= venue <= trade.ts_recv_ns:
            return False
        if venue == entry and not self.include_entry:
            return False
        if self.source == PMUS:
            # The arrival snapshot already reflects the venue tape through this clock.
            return arrival_venue_ns is not None and venue > arrival_venue_ns
        # A delayed print cannot spend volume already removed from the arriving queue.
        if trade.reduction_ns is not None:
            return trade.reduction_ns > entry
        return not self.require_link


@dataclass(frozen=True, slots=True)
class MakerResult:
    request: MakerRequest
    refusal: str | None
    queue_ahead: Decimal | None
    fills: tuple[MakerFillEvent, ...]
    trade_ids: tuple[str, ...]
    remaining: Decimal
    cancel_request_ns: int | None
    effective_cancel_ns: int | None


@dataclass
class _Attempt:
    request: MakerRequest
    refusal: str | None = None
    queue: Decimal | None = None
    arrival_venue_ns: int | None = None
    order: FifoMakerOrder | None = None
    trade_ids: list[str] = field(default_factory=list)

    def arrive(self, frame: BookFrame, age: int) -> None:
        req = self.request
        if self.refusal:
            return
        if not frame.eligible(req.effective_entry_ns, age):
            self.refusal = "INVALID_ARRIVAL"
            return
        book = frame.book
        ask = book.best_yes_ask() if req.side == "yes" else book.best_no_ask()
        if req.price >= ask[0]:
            self.refusal = "POST_ONLY"
            return
        ladder = book.yes_bids if req.side == "yes" else book.no_bids
        self.queue = ladder.get(req.price, ZERO)
        self.arrival_venue_ns = frame.ts_venue_ns
        self.order = FifoMakerOrder(side=req.side, price=req.price, qty=req.qty,
                                    effective_entry_ns=req.effective_entry_ns, queue_ahead=self.queue)

    def result(self, end: int) -> MakerResult:
        order = self.order
        if order is None:
            return MakerResult(self.request, self.refusal or "STREAM_ENDED", None, (), (),
                               self.request.qty, None, None)
        effective = order.effective_cancel_ns
        if order.remaining and ((effective is not None and effective > end)
                                or (effective is None and self.request.deadline_ns is not None)):
            self.refusal = "STREAM_ENDED"
        return MakerResult(self.request, self.refusal, self.queue, tuple(order.fills), tuple(self.trade_ids),
                           order.remaining, order.cancel_request_ns, effective)


def _observed_frames(frames: Iterable[BookFrame], market: tuple[str, str], end: int) -> Iterator[BookFrame]:
    # Neither a scheduled cut nor a trailing trade establishes book coverage.
    pending = []
    for frame in frames:
        if (frame.source, frame.contract) != market:
            raise ValueError("maker tape does not match orders")
        if frame.ts_recv_ns <= end:
            pending.append(frame)
        if frame.rows:
            yield from pending
            pending.clear()
            if frame.ts_recv_ns >= end:
                return


def replay_makers(
    frames: Iterable[BookFrame], orders: Sequence[MakerRequest], *,
    cancel_on: Callable[[MakerRequest, BookFrame], bool], max_book_age_ns: int, stream_end_ns: int,
) -> Iterator[MakerResult]:
    """Advance one FIFO per scenario on the same receipt tape. Deadlines are request times."""
    if not orders:
        return
    market = orders[0].source, orders[0].contract
    attempts = [_Attempt(req) for req in orders]
    decisions, arrivals = defaultdict(list), defaultdict(list)
    deadlines = set()
    if len({(r.scenario, r.order_id) for r in orders}) != len(orders):
        raise ValueError("duplicate order identity")
    for attempt in attempts:
        req = attempt.request
        if (req.source, req.contract) != market:
            raise ValueError("mixed maker contracts")
        decisions[req.decision_ns].append(attempt)
        arrivals[req.effective_entry_ns].append(attempt)
        if req.deadline_ns is not None:
            deadlines.add(req.deadline_ns)
    active = {}
    now = -1
    cuts = decisions.keys() | arrivals.keys() | deadlines | {stream_end_ns}
    for frame in _observed_frames(_with_cuts(frames, cuts, shared=False), market, stream_end_ns):
        now = frame.ts_recv_ns
        for scenario, working in list(active.items()):
            cancel = working.order.effective_cancel_ns
            if not working.order.remaining or (cancel is not None and cancel < now):
                del active[scenario]
        for attempt in decisions.get(now, ()):
            if not frame.eligible(now, max_book_age_ns):
                attempt.refusal = "INVALID_DECISION"
        for attempt in arrivals.get(now, ()):
            attempt.arrive(frame, max_book_age_ns)
            if attempt.order is not None:
                scenario = attempt.request.scenario
                if scenario in active:
                    raise ValueError("overlapping competing maker orders")
                active[scenario] = attempt
        before_prints = replace(frame, prints=()) if frame.prints else frame
        for working in active.values():
            req, order = working.request, working.order
            # An arm's private decision clock cannot trigger another arm's cancellation.
            evaluate = frame.shared or now == req.effective_entry_ns
            if order.cancel_request_ns is None and (
                now == req.deadline_ns or (evaluate and cancel_on(req, before_prints))
            ):
                order.request_cancel(now, req.cancel_delay_ns)
            for trade in frame.prints:
                if req.accepts(trade, working.arrival_venue_ns) and order.on_trade(
                    ts_recv_ns=now, trade_price=trade.price, trade_qty=trade.qty, aggressor_hits_bid=True,
                ):
                    working.trade_ids.append(trade.trade_id)
    for attempt in attempts:
        yield attempt.result(now)


HORIZONS_NS = (100_000_000, 1_000_000_000, 5_000_000_000)
_HORIZONS = dict(zip(("100ms", "1s", "5s"), HORIZONS_NS))


@dataclass(frozen=True)
class MarkoutResult:
    markouts_cents: dict[str, Decimal | None]
    coverage_counts: dict[str, tuple[int, int]]
    numerators: dict[str, Decimal]
    observed_qty: dict[str, Decimal]
    eligible_qty: Decimal

    @property
    def markouts_usd(self) -> dict[str, Decimal]:
        return {h: cents / replay.HUNDRED for h, cents in self.markouts_cents.items() if cents is not None}

    def check_ceilings(self, *, min_coverage_frac: float = 0.8,
                       min_qty_fraction: Decimal | None = None) -> tuple[bool, list[str]]:
        _, reasons = venue_physics.check_markout_ceilings(
            self.markouts_usd, coverage_counts=self.coverage_counts,
            min_coverage_frac=max(0.8, min_coverage_frac),
        )
        if min_qty_fraction is not None:
            for horizon, qty in self.observed_qty.items():
                if qty < self.eligible_qty * min_qty_fraction:
                    reasons.append(f"{horizon} quantity coverage insufficient")
        return not reasons, reasons


def maker_markouts(
    fills: Sequence[MakerFillEvent], states: Sequence[MidState], *, side: Side,
    stream_end_ns: int, max_book_age_ns: int,
) -> MarkoutResult:
    """Keep every state in the as-of index, including breaks in book continuity."""
    times, segments = [], []
    segment = 0
    for i, state in enumerate(states):
        if i:
            prev = states[i - 1]
            if ((prev.source, prev.contract) != (state.source, state.contract)
                    or state.ts_recv_ns <= prev.ts_recv_ns):
                raise ValueError("markouts require one receipt-ordered contract")
            # Kalshi's maximum venue time gates the horizon, independent of intermediate receipts.
            if (prev.yes_mid is None or (state.source == KALSHI and prev.generation != state.generation)
                    or state.ts_recv_ns - prev.ts_recv_ns > max_book_age_ns
                    or (state.source == PMUS and not _fresh(
                        PMUS, prev.ts_recv_ns, prev.ts_venue_ns, state.ts_recv_ns, max_book_age_ns))):
                segment += 1
        times.append(state.ts_recv_ns)
        segments.append(segment)
    end = min(stream_end_ns, times[-1]) if times else -1
    sums = dict.fromkeys(_HORIZONS, ZERO)
    qty = dict.fromkeys(_HORIZONS, ZERO)
    counts = dict.fromkeys(_HORIZONS, 0)
    for fill in fills:
        start = bisect_right(times, fill.ts_recv_ns) - 1
        if start < 0 or states[start].yes_mid is None:
            continue
        for label, horizon in _HORIZONS.items():
            target = fill.ts_recv_ns + horizon
            if target > end:
                continue
            pos = bisect_right(times, target) - 1
            obs = states[pos]
            if (segments[start] != segments[pos] or obs.yes_mid is None
                    or not _fresh(obs.source, obs.ts_recv_ns, obs.ts_venue_ns, target, max_book_age_ns)):
                continue
            marks = replay.compute_maker_markouts(
                [fill], [(obs.ts_recv_ns, obs.yes_mid)], side=side, stream_end_ns=target,
            )
            sums[label] += marks[f"markout_{label}_cents"] * fill.qty
            qty[label] += fill.qty
            counts[label] += 1
    return MarkoutResult(
        {h: sums[h] / qty[h] if qty[h] else None for h in _HORIZONS},
        {h: (count, len(fills)) for h, count in counts.items()},
        sums, qty, sum((f.qty for f in fills), ZERO),
    )
