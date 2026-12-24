import { KpiCards } from "@/components/KpiCards";
import { LocalTime } from "@/components/LocalTime";
import { Panel, StateNotice } from "@/components/Panel";
import { PnlBarChart } from "@/components/PnlBarChart";
import { PnlCalendar } from "@/components/PnlCalendar";
import { WalletTabs } from "@/components/WalletTabs";
import { centralDay } from "@/lib/daily-pnl";
import {
  fetchLatestRankingPublishedAt,
  fetchPaperResults,
  fetchWalletStats,
  fetchWatchedSet,
  NotConfiguredError,
} from "@/lib/data";

// Rendered on every request, so one reload shows the latest paper results. The wallet stats come
// from the `wallet_live_stats_mv` materialized view, which pg_cron refreshes every 20 seconds.
export const dynamic = "force-dynamic";

export default async function OverviewPage() {
  // Start the four independent reads together so their network waits overlap.
  const statsRead = fetchWalletStats();
  const watchedRead = fetchWatchedSet();
  // A failed read shows its message; it must never look like a calendar without P&L.
  const paperRead = fetchPaperResults().catch((e: unknown) => new Error((e as Error).message));
  const publishedRead = fetchLatestRankingPublishedAt().catch((e: unknown) => new Error((e as Error).message));

  let rows;
  try {
    rows = await statsRead;
  } catch (e: unknown) {
    const message =
      e instanceof NotConfiguredError
        ? "Supabase not configured — copy site/.env.example to site/.env.local."
        : `Failed to load: ${(e as Error).message}`;
    return <StateNotice kind="error" message={message} />;
  }
  if (rows.length === 0) {
    return <StateNotice kind="empty" message="No wallets in wallet_live_stats yet." />;
  }

  // The count and set come from the same token-guarded projection snapshot. Unavailable is not
  // represented as an empty set: the UI keeps that state visibly distinct from valid empty.
  const watchedProjection = await watchedRead;
  const watched = watchedProjection.status === "available" ? watchedProjection.count : null;
  const watchedSet =
    watchedProjection.status === "available" ? [...watchedProjection.wallets] : null;
  const paper = await paperRead;
  // The ranker's publication time of the list `latest_ranking` serves. It can lead the stats below (refreshed every
  // 20 s) and the service's watchlist, so it names the publication, not the table.
  const published = await publishedRead;
  // Share the server render time with the wallet table so last-trade ages match during hydration.
  // LocalTime computes publication age separately after mounting in the browser.
  const nowSec = Date.now() / 1000;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-lg font-semibold">Portfolio overview</h1>
        <p className="text-xs text-muted">
          Per-wallet historical (ranker) vs watched (paper) stats. Click a wallet for detail.
        </p>
        {published instanceof Error ? (
          <p className="text-xs text-neg">
            Latest ranked wallet list publication time unavailable: {published.message}
          </p>
        ) : (
          <p className="text-xs text-muted">
            {published === null ? (
              "No ranked wallet list published yet"
            ) : (
              <>
                Latest ranked wallet list published <LocalTime iso={published} />
              </>
            )}
          </p>
        )}
      </div>
      <KpiCards rows={rows} watched={watched} />
      <Panel title="Daily realized P&L · Central Time">
        {paper instanceof Error ? (
          <p className="text-xs text-neg">Daily P&L unavailable: {paper.message}</p>
        ) : (
          <PnlCalendar days={paper.daily} today={centralDay(nowSec)} />
        )}
      </Panel>
      <Panel title="Watched paper realized P&L by wallet">
        <PnlBarChart rows={rows} />
      </Panel>
      <Panel title="Wallets — historical vs watched">
        <WalletTabs
          rows={rows}
          watchedSet={watchedSet}
          openFills={paper instanceof Error ? [] : paper.openFills}
          nowSec={nowSec}
        />
      </Panel>
    </div>
  );
}
