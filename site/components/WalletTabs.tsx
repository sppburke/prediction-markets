"use client";

// Watched and Historical wallet tabs with the portfolio unrealized-P&L KPI. On mount,
// the component requests distinct open market-outcome marks from /api/marks and computes
// per-wallet + portfolio unrealized P&L = Σ fillPnl(fill, mark) (lib/marks.ts): net of each fill's
// recorded entry fee, with the same economics as the realized P&L in `wallet_live_stats`.
//
// Tab membership (predicates may overlap by design):
//   Watched    = watched by pe-service OR has open fills (+ an Unrealized column)
//   Historical = has any settled fill
// Ranked wallets that are neither are not listed: the overview shows the followed set and paper results.
// An unavailable watchlist remains visibly unavailable; it is never interpreted as empty.
import { useEffect, useMemo, useState } from "react";

import { formatUsd, toNum } from "@/lib/format";
import { fillPnl } from "@/lib/marks";
import type { OpenFill, WalletLiveStats } from "@/lib/types";
import { Stat } from "./Stat";
import { WalletTable } from "./WalletTable";

type TabKey = "live" | "historical";

export function WalletTabs({
  rows,
  watchedSet,
  openFills,
  nowSec,
}: {
  rows: WalletLiveStats[];
  watchedSet: string[] | null;
  openFills: OpenFill[];
  /** The page's server render time (epoch seconds), for the table's Last trade age. */
  nowSec: number;
}) {
  const [tab, setTab] = useState<TabKey>("live");
  const [unrealized, setUnrealized] = useState<Map<string, number>>(new Map());

  const watched = useMemo(
    () => (watchedSet === null ? null : new Set(watchedSet.map((w) => w.toLowerCase()))),
    [watchedSet],
  );

  useEffect(() => {
    const keys = [...new Set(openFills.map((f) => `${f.market_id}:${f.outcome_id}`))];
    if (keys.length === 0) return;
    let cancelled = false;
    // Even deduplicated market-outcome keys can exceed the 8 KB request-line limit, so use a POST body.
    fetch("/api/marks", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ keys }),
    })
      .then((r) => (r.ok ? r.json() : {}))
      .then((marks: Record<string, number>) => {
        if (cancelled) return;
        const byWallet = new Map<string, number>();
        for (const f of openFills) {
          const mark = marks[`${f.market_id}:${f.outcome_id}`];
          const u = mark === undefined ? null : fillPnl(f, mark);
          if (u === null) continue;
          const w = f.leader_wallet.toLowerCase();
          byWallet.set(w, (byWallet.get(w) ?? 0) + u);
        }
        setUnrealized(byWallet);
      })
      .catch(() => {
        /* Preserve the current values on fetch failure. Before the first success, cells show an em dash. */
      });
    return () => {
      cancelled = true;
    };
  }, [openFills]);

  const { live, historical } = useMemo(() => {
    const isLive = (r: WalletLiveStats) =>
      watched !== null &&
      (watched.has(r.wallet.toLowerCase()) || (toNum(r.live_open_fills) ?? 0) > 0);
    return {
      live: rows.filter(isLive),
      historical: rows.filter((r) => (toNum(r.live_settled_count) ?? 0) > 0),
    };
  }, [rows, watched]);

  const unrealizedTotal = useMemo(
    () => [...unrealized.values()].reduce((a, b) => a + b, 0),
    [unrealized],
  );

  const tabs: { key: TabKey; label: string; rows: WalletLiveStats[] }[] = [
    { key: "live", label: watched === null ? "Watched (—)" : `Watched (${live.length})`, rows: live },
    { key: "historical", label: `Historical (${historical.length})`, rows: historical },
  ];
  const active = tabs.find((t) => t.key === tab) ?? tabs[0];

  return (
    <div>
      <div className="mb-4 max-w-xs">
        <Stat
          label="Unrealized P&L"
          value={unrealized.size === 0 ? "—" : formatUsd(unrealizedTotal, { sign: true })}
          tone="signed"
          signOf={unrealized.size === 0 ? null : unrealizedTotal}
          sub="open paper positions · current marks"
        />
      </div>
      <div className="mb-3 flex gap-2 text-xs">
        {tabs.map((t) => (
          <button
            key={t.key}
            type="button"
            onClick={() => setTab(t.key)}
            className={`rounded border px-3 py-1 ${
              t.key === tab
                ? "border-accent text-text"
                : "border-border text-muted hover:text-text"
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>
      {tab === "live" && watched === null ? (
        <p className="rounded border border-border p-4 text-sm text-muted">
          Watchlist projection unavailable. Retry after the service publishes a consistent snapshot.
        </p>
      ) : (
        <WalletTable rows={active.rows} nowSec={nowSec} unrealized={tab === "live" ? unrealized : undefined} />
      )}
    </div>
  );
}
