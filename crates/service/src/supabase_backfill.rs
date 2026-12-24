//! One-time SQLite → Supabase backfill for the authoritative cutover.
//!
//! Run once with the service stopped (`pe-service --backfill-supabase <config>`) after the
//! schema is applied and before flipping `PE_SUPABASE_AUTHORITATIVE`. Pushes the
//! authoritative-but-unmirrored tables (`paper_bankroll` + `paper_positions`) from the
//! reconciled local SQLite state, completes the pre-cutover `paper_fills` sweep, and
//! seeds the catch-up watermark from the local applied sequence only when fills exist.
//! The operation is idempotent and is refused after `QualificationStarted`.

use anyhow::{Context, Result};
use pe_paper_state::PaperStateDb;
use tracing::info;

use crate::supabase_sink::{SinkWriter, SupabaseWriter, reconcile_fills};
use crate::supabase_state::SupabaseStateClient;

/// Per-table results from [`backfill_supabase`], printed for cutover verification.
pub struct BackfillCounts {
    pub bankroll_set: bool,
    pub positions: usize,
    pub fills_hwm: i64,
    pub watermark: i64,
}

/// Push `paper_bankroll` + `paper_positions` from the local SQLite into Supabase, run a final
/// `paper_fills` sweep, and seed the catch-up watermark from the local applied sequence
/// when fills exist. This avoids replaying confirmed fills on authoritative boot.
/// Idempotent. `paper_state` must already be reconciled from the event log
/// (so the local scalars are complete). Requires the service-role secret (RLS blocks anon
/// writes); the caller validates that.
pub async fn backfill_supabase(
    paper_state: &PaperStateDb,
    supabase_url: &str,
    anon_key: &str,
    secret_key: &str,
) -> Result<BackfillCounts> {
    anyhow::ensure!(
        paper_state
            .financial_start()
            .context("read local financial Start")?
            .is_none(),
        "--backfill-supabase is refused after QualificationStarted; the Start-bound authority is the only financial protocol"
    );
    let client =
        SupabaseStateClient::new(reqwest::Client::new(), supabase_url, anon_key, secret_key);

    let bankroll_set = match paper_state.bankroll().context("read local bankroll")? {
        Some(b) => {
            client
                .upsert_bankroll(b)
                .await
                .context("upsert paper_bankroll")?;
            true
        }
        None => false,
    };

    let positions = paper_state
        .paper_positions()
        .context("read local positions")?;
    for pos in &positions {
        client
            .upsert_position(pos)
            .await
            .with_context(|| format!("upsert paper_positions {}", pos.market_id))?;
    }

    // Sweep from -1 so the strict `> hwm` filter includes sequence zero even if a
    // stored watermark from another epoch is higher. The schema also seeds -1.
    // Merge-idempotent fill upserts make the complete sweep safe to rerun.
    let writer = SupabaseWriter::new(reqwest::Client::new(), supabase_url, anon_key, secret_key);
    let (new_hwm, complete) = reconcile_fills(&writer, paper_state, -1)
        .await
        .context("final fills reconcile")?;
    // Never seed cursors on a partial sweep — that would permanently hide the omitted
    // fills behind the watermark. Abort (rerunnable; everything above is idempotent).
    anyhow::ensure!(
        complete,
        "fills reconcile halted before completing; rerun --backfill-supabase (no cursor was seeded)"
    );
    // Unconditional write: after a complete full sweep this IS the current-epoch HWM, and a
    // regression vs a stale pre-reset value is the correct outcome.
    writer.write_hwm(new_hwm).await.context("write fills HWM")?;

    // Seed the local applied sequence only when a fill exists. On an empty database
    // `last_applied_event_seq()` conflates absence with zero and would falsely confirm
    // sequence zero. Non-fill frames can exist even when the fill count is zero.
    let head = paper_state
        .last_applied_event_seq()
        .context("read event-log head")?;
    if paper_state.fills_count().context("count fills")? > 0 {
        paper_state
            .set_supabase_applied_event_seq(head)
            .context("seed supabase watermark")?;
    }

    let counts = BackfillCounts {
        bankroll_set,
        positions: positions.len(),
        fills_hwm: new_hwm,
        watermark: i64::try_from(head.0).unwrap_or(i64::MAX),
    };
    info!(
        bankroll_set = counts.bankroll_set,
        positions = counts.positions,
        fills_hwm = counts.fills_hwm,
        watermark = counts.watermark,
        "supabase backfill complete"
    );
    Ok(counts)
}
