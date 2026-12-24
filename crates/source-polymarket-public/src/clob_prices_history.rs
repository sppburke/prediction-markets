//! Polymarket CLOB price-history client.
//!
//! `GET {base}/prices-history?market={token}&startTs=&endTs=&fidelity=` returns the price series of one
//! token: `{"history":[{"t":<unix seconds>,"p":<number>}]}`. `market` is the token (asset) id, **not** the
//! `0x` condition id.

use pe_source_core::SourceError;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::value::RawValue;

use crate::fetcher::PageFetcher;

/// Minutes between two samples.
const FIDELITY_MINUTES: u32 = 1;

/// One sample of a CLOB token's price series.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PricePoint {
    /// Sample time, unix seconds.
    pub t: i64,
    /// Mid price at `t` (in `[0,1]`).
    pub price: Decimal,
}

/// Errors from [`ClobPricesHistoryClient::fetch_prices_history_classified`].
#[derive(Debug, thiserror::Error)]
pub enum ClobPricesHistoryError {
    /// A non-fatal fetch failure (transient/5xx after retries, or rate-limited after the gate).
    #[error("clob prices-history fetch: {0}")]
    Fetch(String),
    /// A response body was not the expected `{"history":[{"t","p"}]}` JSON shape.
    #[error("clob prices-history parse: {0}")]
    Parse(String),
}

/// CLOB `/prices-history` client. The service hands it answers it has already recorded, through
/// [`FixtureFetcher`](crate::FixtureFetcher), so that valuing and replaying parse them the same way.
pub struct ClobPricesHistoryClient<F: PageFetcher> {
    base_url: String,
    fetcher: F,
}

impl<F: PageFetcher + Send + Sync> ClobPricesHistoryClient<F> {
    pub fn new(base_url: String, fetcher: F) -> Self {
        Self { base_url, fetcher }
    }

    /// Fetch one series and say what the answer was: points, a valid empty series, or a rejected
    /// request. Only a valid empty series is durable evidence that there is none. The raw body is
    /// returned for provenance hashing.
    ///
    /// # Errors
    /// [`ClobPricesHistoryError::Fetch`] on a non-fatal source error (transient/rate-limited);
    /// [`ClobPricesHistoryError::Parse`] on a malformed response body.
    pub async fn fetch_prices_history_classified(
        &self,
        token_id: &str,
        start_ts: i64,
        end_ts: i64,
    ) -> Result<ClassifiedPage, ClobPricesHistoryError> {
        let url = build_prices_history_url(&self.base_url, token_id, start_ts, end_ts);
        let bytes = match self.fetcher.fetch_page(&url).await {
            Ok(b) => b,
            Err(SourceError::Fatal { message }) => {
                return Ok(ClassifiedPage {
                    outcome: ClassifiedPricesHistory::Rejected {
                        message: format!("fetch {url}: {message}"),
                    },
                    body: Vec::new(),
                    url,
                });
            }
            Err(e) => return Err(ClobPricesHistoryError::Fetch(e.to_string())),
        };
        let parsed: PricesHistoryResponseRaw = serde_json::from_slice(&bytes)
            .map_err(|e| ClobPricesHistoryError::Parse(e.to_string()))?;
        let points = points_from_response(parsed)?;
        let outcome = if points.is_empty() {
            ClassifiedPricesHistory::Empty
        } else {
            ClassifiedPricesHistory::Points(points)
        };
        Ok(ClassifiedPage {
            outcome,
            body: bytes,
            url,
        })
    }
}

/// Build the `GET /prices-history` URL: `{base}/prices-history?market=&startTs=&endTs=&fidelity=`.
///
/// `market` is the CLOB token/asset id. Param order is fixed so [`FixtureFetcher`](crate::FixtureFetcher)
/// exact-URL keying is deterministic in tests.
pub(crate) fn build_prices_history_url(
    base: &str,
    token_id: &str,
    start_ts: i64,
    end_ts: i64,
) -> String {
    format!(
        "{base}/prices-history?market={token_id}&startTs={start_ts}&endTs={end_ts}&fidelity={FIDELITY_MINUTES}"
    )
}

/// The response body. `history` is required: a body without it (schema drift, a proxy error page) must
/// never become durable evidence that there is no series.
#[derive(Deserialize)]
struct PricesHistoryResponseRaw<'a> {
    #[serde(borrow)]
    history: Vec<MarketPriceRaw<'a>>,
}

/// One `{"t":<unix>,"p":<number>}` point. `p` is captured as the raw JSON lexeme and parsed
/// directly into [`Decimal`] by [`parse_price_lexeme`] without an `f64` intermediary.
/// Decimal parsing can round input beyond its supported precision.
#[derive(Deserialize)]
struct MarketPriceRaw<'a> {
    t: i64,
    #[serde(borrow)]
    p: &'a RawValue,
}

/// Parse the CLOB `p` lexeme — a JSON number in practice; a quoted string or integer is also
/// accepted — directly into [`Decimal`]. Scientific notation falls back to
/// [`Decimal::from_scientific`]. A price point with no parseable price is a malformed body, so it
/// errors rather than dropping silently.
fn parse_price_lexeme(raw: &RawValue) -> Result<Decimal, String> {
    let lexeme = raw.get().trim();
    let lexeme = lexeme
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .unwrap_or(lexeme);
    lexeme
        .parse::<Decimal>()
        .or_else(|_| Decimal::from_scientific(lexeme))
        .map_err(|e| format!("price lexeme {lexeme:?}: {e}"))
}

/// Convert one parsed response body into points, erroring on the first unparseable price.
fn points_from_response(
    parsed: PricesHistoryResponseRaw<'_>,
) -> Result<Vec<PricePoint>, ClobPricesHistoryError> {
    parsed
        .history
        .into_iter()
        .map(|r| {
            parse_price_lexeme(r.p)
                .map(|price| PricePoint { t: r.t, price })
                .map_err(ClobPricesHistoryError::Parse)
        })
        .collect()
}

/// Exhaustive classification of one targeted `/prices-history` page fetch.
///
/// The caller must never conflate "the venue says there is no series" with a rejected request. A fatal lookup failure supplies no evidence that
/// a valid query would return an empty history.
#[derive(Debug)]
pub enum ClassifiedPricesHistory {
    /// Valid HTTP 200 with at least one point.
    Points(Vec<PricePoint>),
    /// Valid HTTP 200 with an empty history — durable no-series truth.
    Empty,
    /// A fatal fetch rejection. The targeted caller must not record an empty series.
    Rejected { message: String },
}

/// One classified page plus the raw response body (empty for [`ClassifiedPricesHistory::Rejected`],
/// where only the error message is available) and the exact request URL, for provenance
/// recording by the caller.
#[derive(Debug)]
pub struct ClassifiedPage {
    pub outcome: ClassifiedPricesHistory,
    pub body: Vec<u8>,
    pub url: String,
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use crate::fetcher::FixtureFetcher;

    const BASE: &str = "https://clob.polymarket.com";

    #[test]
    fn build_url_has_fixed_param_order() {
        let url = build_prices_history_url(BASE, "12345", 1_000, 2_000);
        assert_eq!(
            url,
            "https://clob.polymarket.com/prices-history?market=12345&startTs=1000&endTs=2000&fidelity=1"
        );
    }

    fn one_price(body: &str) -> Decimal {
        let raw: MarketPriceRaw = serde_json::from_str(body).unwrap();
        parse_price_lexeme(raw.p).unwrap()
    }

    #[test]
    fn price_lexeme_parses_float_string_int_exactly() {
        // CLOB sends `p` as a JSON number; a string or int is tolerated. All parse from the
        // raw lexeme into Decimal — no f64 intermediary.
        assert_eq!(one_price(r#"{"t":1,"p":0.62}"#), Decimal::new(62, 2));
        assert_eq!(one_price(r#"{"t":2,"p":"0.38"}"#), Decimal::new(38, 2));
        assert_eq!(one_price(r#"{"t":3,"p":1}"#), Decimal::ONE);
    }

    #[test]
    fn price_lexeme_preserves_precision_and_scientific() {
        // A lexeme beyond f64's exact range survives digit-for-digit…
        assert_eq!(
            one_price(r#"{"t":1,"p":0.1234567890123456789012345678}"#).to_string(),
            "0.1234567890123456789012345678"
        );
        // …and scientific notation falls back to Decimal::from_scientific.
        assert_eq!(one_price(r#"{"t":2,"p":5e-4}"#), Decimal::new(5, 4));
        // Unparseable lexemes error rather than dropping silently.
        let raw: MarketPriceRaw = serde_json::from_str(r#"{"t":3,"p":"nope"}"#).unwrap();
        assert!(parse_price_lexeme(raw.p).is_err());
    }

    fn client(map: HashMap<String, Vec<u8>>) -> ClobPricesHistoryClient<FixtureFetcher> {
        ClobPricesHistoryClient::new(BASE.to_owned(), FixtureFetcher::new(map))
    }

    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn classified_fetch_distinguishes_points_empty_and_rejected() {
        // Points, with the raw body returned for provenance hashing.
        let body = br#"{"history":[{"t":1000,"p":0.4}]}"#.to_vec();
        let mut map = HashMap::new();
        map.insert(
            build_prices_history_url(BASE, "tok", 1_000, 2_000),
            body.clone(),
        );
        let page = rt()
            .block_on(client(map).fetch_prices_history_classified("tok", 1_000, 2_000))
            .unwrap();
        assert!(matches!(&page.outcome, ClassifiedPricesHistory::Points(p) if p.len() == 1));
        assert_eq!(page.body, body, "raw body must round-trip for hashing");

        // Valid empty history — durable no-series truth, body retained.
        let mut map = HashMap::new();
        map.insert(
            build_prices_history_url(BASE, "tok", 1_000, 2_000),
            br#"{"history":[]}"#.to_vec(),
        );
        let page = rt()
            .block_on(client(map).fetch_prices_history_classified("tok", 1_000, 2_000))
            .unwrap();
        assert!(matches!(page.outcome, ClassifiedPricesHistory::Empty));

        // A body with no `history` key must never become durable no-series truth on
        // the targeted path. A missing array must produce a parse error.
        let mut map = HashMap::new();
        map.insert(
            build_prices_history_url(BASE, "tok", 1_000, 2_000),
            b"{}".to_vec(),
        );
        let err = rt()
            .block_on(client(map).fetch_prices_history_classified("tok", 1_000, 2_000))
            .unwrap_err();
        assert!(matches!(err, ClobPricesHistoryError::Parse(_)));

        // A fatal lookup surfaces as Rejected on the targeted path.
        let page = rt()
            .block_on(client(HashMap::new()).fetch_prices_history_classified("missing", 0, 1))
            .unwrap();
        assert!(matches!(
            page.outcome,
            ClassifiedPricesHistory::Rejected { .. }
        ));
    }
}
