//! High-throughput streaming L2 book, exact integer micro-dollar fee, and 100ms/1s/5s markout engine.
//!
//! Reads packed 32-byte little-endian frames (directly streamable from DuckDB/Parquet extractors):
//!   [0..8]   ts_recv_ns: i64     (monotonic receive timestamp in nanoseconds)
//!   [8..12]  price_micros: i32   (price in 1e-6 USD; 500_000 == $0.50, range 1..999_999)
//!   [12..20] size_contracts: i64 (absolute level size on snapshot, delta on delta, qty on trade/signal)
//!   [20]     side: u8            (0 = YES bid, 1 = NO bid; NO bid at p == YES ask at 1_000_000 - p)
//!   [21]     kind: u8            (0 = snapshot_clear, 1 = level_set, 2 = level_delta, 3 = trade, 4 = signal)
//!   [22..24] flags: u16          (for kind=4 signal: bit0=maker, bit1=buy_no [0=buy_yes, 1=buy_no])
//!   [24..32] seq: i64            (exchange sequence number)

use std::collections::{BTreeMap, VecDeque};
use std::env;
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::time::Instant;

const ONE_DOLLAR: i64 = 1_000_000;
const CENT: i64 = 10_000;
const TENTH_MIL: i64 = 100;
const FRAME_BYTES: usize = 32;
const MARKOUT_NS: [i64; 3] = [100_000_000, 1_000_000_000, 5_000_000_000];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Venue {
    KalshiStandard,
    KalshiIndex,
    KalshiMakerFee,
    KalshiCombo,
    PolymarketUs,
    PolymarketUsCombo,
}

impl Venue {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "kalshi" => Some(Self::KalshiStandard),
            "kalshi_index" => Some(Self::KalshiIndex),
            "kalshi_maker_fee" => Some(Self::KalshiMakerFee),
            "kalshi_combo" => Some(Self::KalshiCombo),
            "polymarket_us" => Some(Self::PolymarketUs),
            "polymarket_us_combo" => Some(Self::PolymarketUsCombo),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Taker,
    Maker,
}

/// Exact integer micro-dollar fee matching `pm_harness/venue_physics.py` to 1e-6 USD.
pub fn fee_micros(venue: Venue, role: Role, contracts: i64, price_micros: i64) -> i64 {
    assert!(contracts > 0, "contracts must be positive");
    assert!(
        price_micros > 0 && price_micros < ONE_DOLLAR,
        "price_micros must lie in (0, 1_000_000)"
    );
    let c = contracts as i128;
    let p = price_micros as i128;
    let q = (ONE_DOLLAR - price_micros) as i128;

    let ceil_step = |num: i128, den: i128, step: i128| -> i64 {
        if num <= 0 {
            return 0;
        }
        // ceil((num / den) / step) * step == ceil(num / (den * step)) * step
        let d = den * step;
        let units = (num + d - 1) / d;
        (units * step) as i64
    };

    match (venue, role) {
        (Venue::KalshiStandard, Role::Taker) | (Venue::KalshiMakerFee, Role::Taker) => {
            ceil_step(7 * c * p * q, 100 * ONE_DOLLAR as i128, CENT as i128)
        }
        (Venue::KalshiIndex, Role::Taker) => {
            ceil_step(35 * c * p * q, 1000 * ONE_DOLLAR as i128, CENT as i128)
        }
        (Venue::KalshiStandard, Role::Maker) | (Venue::KalshiIndex, Role::Maker) => 0,
        (Venue::KalshiMakerFee, Role::Maker) => {
            ceil_step(175 * c * p * q, 10_000 * ONE_DOLLAR as i128, CENT as i128)
        }
        (Venue::KalshiCombo, Role::Maker) => ceil_step(8_750 * c, 1, CENT as i128),
        (Venue::KalshiCombo, Role::Taker) => {
            ceil_step(7 * c * p * q, 100 * ONE_DOLLAR as i128, CENT as i128)
        }
        (Venue::PolymarketUs, Role::Maker) => 0,
        (Venue::PolymarketUsCombo, Role::Maker) => ceil_step(7_500 * c, 1, TENTH_MIL as i128),
        (Venue::PolymarketUs, Role::Taker) | (Venue::PolymarketUsCombo, Role::Taker) => {
            ceil_step(7 * c * p * q, 100 * ONE_DOLLAR as i128, TENTH_MIL as i128)
        }
    }
}

#[derive(Default, Debug)]
pub struct BinaryBook {
    pub yes_bids: BTreeMap<i32, i64>,
    pub no_bids: BTreeMap<i32, i64>,
}

impl BinaryBook {
    pub fn clear(&mut self) {
        self.yes_bids.clear();
        self.no_bids.clear();
    }

    pub fn set_level(&mut self, side: u8, price_micros: i32, size: i64) {
        let map = if side == 0 {
            &mut self.yes_bids
        } else {
            &mut self.no_bids
        };
        if size <= 0 {
            map.remove(&price_micros);
        } else {
            map.insert(price_micros, size);
        }
    }

    pub fn apply_delta(&mut self, side: u8, price_micros: i32, delta: i64) {
        let map = if side == 0 {
            &mut self.yes_bids
        } else {
            &mut self.no_bids
        };
        let next = map.get(&price_micros).copied().unwrap_or(0) + delta;
        if next <= 0 {
            map.remove(&price_micros);
        } else {
            map.insert(price_micros, next);
        }
    }

    pub fn best_yes_bid(&self) -> Option<(i32, i64)> {
        self.yes_bids.iter().next_back().map(|(&p, &s)| (p, s))
    }

    /// Best YES ask implied by highest NO bid: yes_ask = 1_000_000 - best_no_bid.
    pub fn best_yes_ask(&self) -> Option<(i32, i64)> {
        self.no_bids
            .iter()
            .next_back()
            .map(|(&p, &s)| (ONE_DOLLAR as i32 - p, s))
    }

    pub fn mid_yes_micros(&self) -> Option<i32> {
        match (self.best_yes_bid(), self.best_yes_ask()) {
            (Some((b, _)), Some((a, _))) => Some((b + a) / 2),
            _ => None,
        }
    }

    /// Walk resting NO bids (implied YES asks) to fill `qty` contracts buying YES.
    pub fn walk_buy_yes(&self, mut qty: i64, limit_yes_micros: i32) -> (i64, i64) {
        let mut filled: i64 = 0;
        let mut cost: i128 = 0;
        for (&no_bid, &avail) in self.no_bids.iter().rev() {
            let yes_ask = ONE_DOLLAR as i32 - no_bid;
            if yes_ask > limit_yes_micros || qty <= 0 {
                break;
            }
            let take = qty.min(avail);
            filled += take;
            cost += (take as i128) * (yes_ask as i128);
            qty -= take;
        }
        if filled == 0 {
            (0, 0)
        } else {
            (filled, (cost / filled as i128) as i64)
        }
    }

    /// Walk resting YES bids (implied NO asks) to fill `qty` contracts buying NO.
    pub fn walk_buy_no(&self, mut qty: i64, limit_no_micros: i32) -> (i64, i64) {
        let mut filled: i64 = 0;
        let mut cost: i128 = 0;
        for (&yes_bid, &avail) in self.yes_bids.iter().rev() {
            let no_ask = ONE_DOLLAR as i32 - yes_bid;
            if no_ask > limit_no_micros || qty <= 0 {
                break;
            }
            let take = qty.min(avail);
            filled += take;
            cost += (take as i128) * (no_ask as i128);
            qty -= take;
        }
        if filled == 0 {
            (0, 0)
        } else {
            (filled, (cost / filled as i128) as i64)
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Frame {
    pub ts_recv_ns: i64,
    pub price_micros: i32,
    pub size: i64,
    pub side: u8,
    pub kind: u8,
    pub flags: u16,
    pub seq: i64,
}

impl Frame {
    pub fn decode(buf: &[u8; FRAME_BYTES]) -> Self {
        Self {
            ts_recv_ns: i64::from_le_bytes(buf[0..8].try_into().unwrap()),
            price_micros: i32::from_le_bytes(buf[8..12].try_into().unwrap()),
            size: i64::from_le_bytes(buf[12..20].try_into().unwrap()),
            side: buf[20],
            kind: buf[21],
            flags: u16::from_le_bytes(buf[22..24].try_into().unwrap()),
            seq: i64::from_le_bytes(buf[24..32].try_into().unwrap()),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct PendingMarkout {
    due_ts_ns: i64,
    fill_yes_micros: i64,
    sign: i64, // +1 for buy_yes (adverse when mid drops), -1 for buy_no (adverse when yes mid rises)
}

#[derive(Default, Debug)]
pub struct MarkoutQueues {
    queues: [VecDeque<PendingMarkout>; 3],
    pub adverse_sum_micros: [i128; 3],
    pub resolved_count: [u64; 3],
}

impl MarkoutQueues {
    #[inline]
    pub fn push_fill(&mut self, ts_ns: i64, fill_yes_micros: i64, buy_no: bool) {
        let sign = if buy_no { -1 } else { 1 };
        for h in 0..3 {
            self.queues[h].push_back(PendingMarkout {
                due_ts_ns: ts_ns + MARKOUT_NS[h],
                fill_yes_micros,
                sign,
            });
        }
    }

    #[inline]
    pub fn resolve_due(&mut self, ts_ns: i64, mid_yes_micros: Option<i32>) {
        let Some(mid) = mid_yes_micros else { return };
        let mid64 = mid as i64;
        for h in 0..3 {
            while let Some(front) = self.queues[h].front() {
                if front.due_ts_ns > ts_ns {
                    break;
                }
                let item = self.queues[h].pop_front().unwrap();
                // Positive adverse markout means price moved against our fill.
                let adverse = item.sign * (item.fill_yes_micros - mid64);
                self.adverse_sum_micros[h] += adverse as i128;
                self.resolved_count[h] += 1;
            }
        }
    }

    pub fn mean_adverse_micros(&self, h: usize) -> i64 {
        if self.resolved_count[h] == 0 {
            0
        } else {
            (self.adverse_sum_micros[h] / self.resolved_count[h] as i128) as i64
        }
    }
}

#[derive(Default, Debug)]
pub struct ReplaySummary {
    pub frames_processed: u64,
    pub trades_seen: u64,
    pub fills: u64,
    pub total_contracts: i64,
    pub total_fees_micros: i64,
    pub final_mid_micros: Option<i32>,
    pub markout_100ms_micros: i64,
    pub markout_1s_micros: i64,
    pub markout_5s_micros: i64,
    pub markout_resolved_counts: [u64; 3],
}

pub fn replay_stream<R: Read>(mut reader: R, venue: Venue) -> io::Result<ReplaySummary> {
    let mut book = BinaryBook::default();
    let mut out = ReplaySummary::default();
    let mut mq = MarkoutQueues::default();
    let mut chunk = vec![0u8; FRAME_BYTES * 4096];
    let mut carry = [0u8; FRAME_BYTES];
    let mut carry_len = 0usize;

    loop {
        let n = reader.read(&mut chunk)?;
        if n == 0 {
            break;
        }
        let mut pos = 0usize;
        if carry_len > 0 {
            let need = FRAME_BYTES - carry_len;
            let take = need.min(n);
            carry[carry_len..carry_len + take].copy_from_slice(&chunk[..take]);
            carry_len += take;
            pos += take;
            if carry_len == FRAME_BYTES {
                apply_frame(&mut book, &mut out, &mut mq, Frame::decode(&carry), venue);
                carry_len = 0;
            }
        }
        while pos + FRAME_BYTES <= n {
            let slice: &[u8; FRAME_BYTES] = chunk[pos..pos + FRAME_BYTES].try_into().unwrap();
            apply_frame(&mut book, &mut out, &mut mq, Frame::decode(slice), venue);
            pos += FRAME_BYTES;
        }
        if pos < n {
            carry_len = n - pos;
            carry[..carry_len].copy_from_slice(&chunk[pos..n]);
        }
    }
    out.final_mid_micros = book.mid_yes_micros();
    out.markout_100ms_micros = mq.mean_adverse_micros(0);
    out.markout_1s_micros = mq.mean_adverse_micros(1);
    out.markout_5s_micros = mq.mean_adverse_micros(2);
    out.markout_resolved_counts = mq.resolved_count;
    Ok(out)
}

#[inline]
fn apply_frame(
    book: &mut BinaryBook,
    out: &mut ReplaySummary,
    mq: &mut MarkoutQueues,
    f: Frame,
    venue: Venue,
) {
    out.frames_processed += 1;
    match f.kind {
        0 => book.clear(),
        1 => book.set_level(f.side, f.price_micros, f.size),
        2 => book.apply_delta(f.side, f.price_micros, f.size),
        3 => out.trades_seen += 1,
        4 => {
            let is_maker = (f.flags & 1) != 0;
            let buy_no = (f.flags & 2) != 0;
            let (filled, vwap) = if is_maker {
                (f.size.max(0), f.price_micros as i64)
            } else if buy_no {
                book.walk_buy_no(f.size.max(0), f.price_micros)
            } else {
                book.walk_buy_yes(f.size.max(0), f.price_micros)
            };
            if filled > 0 && vwap > 0 && vwap < ONE_DOLLAR {
                let role = if is_maker { Role::Maker } else { Role::Taker };
                out.fills += 1;
                out.total_contracts += filled;
                out.total_fees_micros += fee_micros(venue, role, filled, vwap);
                let fill_yes = if buy_no { ONE_DOLLAR - vwap } else { vwap };
                mq.push_fill(f.ts_recv_ns, fill_yes, buy_no);
            }
        }
        _ => {}
    }
    if !mq.queues[0].is_empty() || !mq.queues[1].is_empty() || !mq.queues[2].is_empty() {
        mq.resolve_due(f.ts_recv_ns, book.mid_yes_micros());
    }
}

fn run_bench(n_frames: u64) {
    let mut book = BinaryBook::default();
    let mut out = ReplaySummary::default();
    let mut mq = MarkoutQueues::default();
    let t0 = Instant::now();
    for i in 0..n_frames {
        let price = 480_000 + ((i % 5) as i32) * 10_000;
        let side = (i & 1) as u8;
        let f = Frame {
            ts_recv_ns: (i as i64) * 1_000,
            price_micros: price,
            size: if (i % 17) == 0 { -5 } else { 10 },
            side,
            kind: 2,
            flags: 0,
            seq: i as i64,
        };
        apply_frame(&mut book, &mut out, &mut mq, f, Venue::KalshiStandard);
    }
    let dt_s = t0.elapsed().as_secs_f64().max(1e-9);
    let m_per_s = (out.frames_processed as f64) / 1e6 / dt_s;
    println!(
        "{{\"bench_frames\":{},\"elapsed_s\":{:.4},\"million_frames_per_sec\":{:.2},\"final_mid_micros\":{}}}",
        out.frames_processed,
        dt_s,
        m_per_s,
        book.mid_yes_micros().unwrap_or(-1)
    );
}

fn main() -> io::Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() >= 2 && args[1] == "--bench" {
        let n = args.get(2).and_then(|s| s.parse::<u64>().ok()).unwrap_or(5_000_000);
        run_bench(n);
        return Ok(());
    }
    if args.len() >= 2 && args[1] == "--fee" {
        let venue = args
            .get(2)
            .and_then(|s| Venue::parse(s))
            .unwrap_or_else(|| {
                eprintln!("Unknown venue: {:?}", args.get(2));
                std::process::exit(2);
            });
        let role = match args.get(3).map(String::as_str) {
            Some("maker") => Role::Maker,
            _ => Role::Taker,
        };
        let contracts: i64 = args.get(4).and_then(|s| s.parse().ok()).unwrap_or(1);
        let price_micros: i64 = args.get(5).and_then(|s| s.parse().ok()).unwrap_or(500_000);
        let fee = fee_micros(venue, role, contracts, price_micros);
        println!("{{\"fee_micros\":{}}}", fee);
        return Ok(());
    }
    if args.len() >= 3 && args[1] == "--replay" {
        let venue = if args.len() >= 5 && args[3] == "--venue" {
            Venue::parse(&args[4]).unwrap_or_else(|| {
                eprintln!("Unknown venue: {}", args[4]);
                std::process::exit(2);
            })
        } else {
            Venue::KalshiStandard
        };
        let file = File::open(&args[2])?;
        let summary = replay_stream(BufReader::new(file), venue)?;
        println!(
            "{{\"frames\":{},\"trades\":{},\"fills\":{},\"contracts\":{},\"fees_micros\":{},\"markout_100ms_micros\":{},\"markout_1s_micros\":{},\"markout_5s_micros\":{}}}",
            summary.frames_processed,
            summary.trades_seen,
            summary.fills,
            summary.total_contracts,
            summary.total_fees_micros,
            summary.markout_100ms_micros,
            summary.markout_1s_micros,
            summary.markout_5s_micros
        );
        return Ok(());
    }
    eprintln!("Usage: pm-replay [--bench N | --fee <venue> <role> <contracts> <price_micros> | --replay <file.pmticks> [--venue <venue>]]");
    std::process::exit(2);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_frame(f: Frame) -> [u8; FRAME_BYTES] {
        let mut buf = [0u8; FRAME_BYTES];
        buf[0..8].copy_from_slice(&f.ts_recv_ns.to_le_bytes());
        buf[8..12].copy_from_slice(&f.price_micros.to_le_bytes());
        buf[12..20].copy_from_slice(&f.size.to_le_bytes());
        buf[20] = f.side;
        buf[21] = f.kind;
        buf[22..24].copy_from_slice(&f.flags.to_le_bytes());
        buf[24..32].copy_from_slice(&f.seq.to_le_bytes());
        buf
    }

    #[test]
    fn kalshi_and_pm_us_fees_match_decimal_reference() {
        assert_eq!(fee_micros(Venue::KalshiStandard, Role::Taker, 1, 500_000), 20_000);
        assert_eq!(fee_micros(Venue::KalshiStandard, Role::Taker, 100, 500_000), 1_750_000);
        assert_eq!(fee_micros(Venue::KalshiStandard, Role::Maker, 100, 500_000), 0);
        assert_eq!(fee_micros(Venue::KalshiIndex, Role::Taker, 100, 500_000), 880_000);
        assert_eq!(fee_micros(Venue::KalshiMakerFee, Role::Maker, 100, 500_000), 440_000);
        assert_eq!(fee_micros(Venue::KalshiCombo, Role::Maker, 10, 500_000), 90_000);
        assert_eq!(fee_micros(Venue::PolymarketUs, Role::Taker, 1, 500_000), 17_500);
        assert_eq!(fee_micros(Venue::PolymarketUs, Role::Maker, 100, 500_000), 0);
        assert_eq!(fee_micros(Venue::PolymarketUsCombo, Role::Maker, 10, 500_000), 75_000);
    }

    #[test]
    fn binary_book_walks_both_sides_and_computes_vwap() {
        let mut book = BinaryBook::default();
        book.set_level(1, 480_000, 10); // YES ask @ 52c
        book.set_level(1, 460_000, 20); // YES ask @ 54c
        book.set_level(0, 500_000, 15); // YES bid @ 50c -> NO ask @ 50c
        book.set_level(0, 480_000, 15); // YES bid @ 48c -> NO ask @ 52c
        assert_eq!(book.best_yes_bid(), Some((500_000, 15)));
        assert_eq!(book.best_yes_ask(), Some((520_000, 10)));
        assert_eq!(book.mid_yes_micros(), Some(510_000));
        assert_eq!(book.walk_buy_yes(20, 540_000), (20, 530_000));
        assert_eq!(book.walk_buy_no(30, 520_000), (30, 510_000));
    }

    #[test]
    fn replay_stream_tracks_exact_100ms_1s_5s_adverse_markouts() {
        let frames = [
            // t=0: YES bid 50c, NO bid 48c (YES ask 52c, mid 51c)
            Frame { ts_recv_ns: 0, price_micros: 500_000, size: 50, side: 0, kind: 1, flags: 0, seq: 1 },
            Frame { ts_recv_ns: 0, price_micros: 480_000, size: 50, side: 1, kind: 1, flags: 0, seq: 2 },
            // t=10ms: maker fill BUY YES @ 50c (flags=1)
            Frame { ts_recv_ns: 10_000_000, price_micros: 500_000, size: 10, side: 0, kind: 4, flags: 1, seq: 3 },
            // t=110ms (+100ms): mid drops to 49c (YES bid 48c, NO bid 50c -> YES ask 50c) => adverse +1c (10_000 micros)
            Frame { ts_recv_ns: 110_000_000, price_micros: 0, size: 0, side: 0, kind: 0, flags: 0, seq: 4 },
            Frame { ts_recv_ns: 110_000_000, price_micros: 480_000, size: 50, side: 0, kind: 1, flags: 0, seq: 5 },
            Frame { ts_recv_ns: 110_000_000, price_micros: 500_000, size: 50, side: 1, kind: 1, flags: 0, seq: 6 },
            // t=1010ms (+1s): mid drops to 48c => adverse +2c (20_000 micros)
            Frame { ts_recv_ns: 1_010_000_000, price_micros: 0, size: 0, side: 0, kind: 0, flags: 0, seq: 7 },
            Frame { ts_recv_ns: 1_010_000_000, price_micros: 470_000, size: 50, side: 0, kind: 1, flags: 0, seq: 8 },
            Frame { ts_recv_ns: 1_010_000_000, price_micros: 510_000, size: 50, side: 1, kind: 1, flags: 0, seq: 9 },
            // t=5010ms (+5s): mid drops to 47c => adverse +3c (30_000 micros)
            Frame { ts_recv_ns: 5_010_000_000, price_micros: 0, size: 0, side: 0, kind: 0, flags: 0, seq: 10 },
            Frame { ts_recv_ns: 5_010_000_000, price_micros: 460_000, size: 50, side: 0, kind: 1, flags: 0, seq: 11 },
            Frame { ts_recv_ns: 5_010_000_000, price_micros: 520_000, size: 50, side: 1, kind: 1, flags: 0, seq: 12 },
        ];
        let mut raw = Vec::with_capacity(frames.len() * FRAME_BYTES);
        for f in frames {
            raw.extend_from_slice(&encode_frame(f));
        }
        let summary = replay_stream(io::Cursor::new(raw), Venue::KalshiStandard).unwrap();
        assert_eq!(summary.fills, 1);
        assert_eq!(summary.total_contracts, 10);
        assert_eq!(summary.total_fees_micros, 0);
        assert_eq!(summary.markout_100ms_micros, 10_000);
        assert_eq!(summary.markout_1s_micros, 20_000);
        assert_eq!(summary.markout_5s_micros, 30_000);
        assert_eq!(summary.markout_resolved_counts, [1, 1, 1]);
    }
}
