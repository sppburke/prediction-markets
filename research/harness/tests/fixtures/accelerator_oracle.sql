-- All raw_* tables contain original integer clocks, source values and fixture instructions.
-- Each Kalshi snapshot has one row per quoted level. A bad prefix poisons its whole generation.
CREATE TEMP TABLE deltas AS
WITH starts AS (
    SELECT *, is_snapshot AND row_number() OVER (
        PARTITION BY ticker, ts_recv, seq, is_snapshot ORDER BY ordinal
    ) = 1 AS starts_snapshot
    FROM raw_book
), generations AS (
    SELECT *, sum(starts_snapshot::INT) OVER (
        PARTITION BY ticker ORDER BY ts_recv, seq, ordinal
    ) AS generation
    FROM starts
), running AS (
    SELECT *, sum(size) OVER (
        PARTITION BY ticker, generation, side, price ORDER BY ts_recv, seq, ordinal
    ) AS depth
    FROM generations
)
SELECT *, bool_and(coalesce(
    (is_snapshot AND side IS NULL AND seq IS NOT NULL AND ts_venue IS NULL)
    OR (is_snapshot AND side = '' AND price = 0 AND size = 0)
    OR (side IN ('yes','no') AND price > 0 AND price < 1 AND size IS NOT NULL AND depth >= 0),
    false
)) OVER (PARTITION BY ticker, generation ORDER BY ts_recv, seq, ordinal) AS valid
FROM running;

CREATE TEMP TABLE receipts AS
SELECT ticker, ts_recv, max(ts_venue) OVER (
    PARTITION BY ticker, generation ORDER BY ts_recv, seq, ordinal
) AS ts_venue, generation, valid
FROM deltas
QUALIFY row_number() OVER (PARTITION BY ticker, ts_recv ORDER BY seq DESC, ordinal DESC) = 1;

CREATE TEMP TABLE levels AS
SELECT r.ticker, r.ts_recv, r.generation, d.side, d.price, d.depth
FROM receipts r JOIN deltas d USING (ticker, generation)
WHERE r.valid AND d.ts_recv <= r.ts_recv AND d.side IN ('yes','no')
QUALIFY row_number() OVER (
    PARTITION BY r.ticker, r.ts_recv, d.side, d.price
    ORDER BY d.ts_recv DESC, d.seq DESC, d.ordinal DESC
) = 1 AND depth > 0;

CREATE TEMP TABLE books AS
WITH quotes AS (
    SELECT r.*, max(price) FILTER (side='yes') AS bid, 1-max(price) FILTER (side='no') AS ask
    FROM receipts r LEFT JOIN levels USING (ticker, ts_recv, generation) GROUP BY ALL
)
SELECT *, ask - bid AS spread, CASE WHEN valid AND bid < ask THEN (bid+ask)*0.5 END AS mid
FROM quotes;

CREATE TEMP TABLE prints AS
WITH identities AS (
    SELECT *, count(DISTINCT (ts_venue, taker_side, yes_price, size, is_block_trade)) OVER (
        PARTITION BY ticker, trade_id
    ) AS versions
    FROM raw_trades
    QUALIFY row_number() OVER (PARTITION BY ticker, trade_id ORDER BY ts_recv, ordinal) = 1
), eligible AS (
    SELECT ticker, ts_recv, ts_venue, ordinal, trade_id,
           IF(taker_side = 'no', 'yes', 'no') AS side,
           IF(taker_side = 'no', yes_price, 1 - yes_price) AS price, size
    FROM identities
    WHERE IF(versions > 1, error('conflicting trade identity'),
             NOT is_block_trade AND taker_side IN ('yes','no') AND size > 0)
)
SELECT p.*, CASE
    WHEN count(d.ts_recv) OVER (PARTITION BY p.ticker, p.ts_venue, p.side, p.price, p.size) > 1
        THEN error('ambiguous reduction linkage')
    WHEN d.valid AND d.ts_recv <= p.ts_recv THEN d.ts_recv
END AS reduction_ns
FROM eligible p LEFT JOIN deltas d
  ON d.ticker=p.ticker AND d.ts_venue=p.ts_venue AND d.side=p.side AND d.price=p.price
 AND d.size=-p.size AND NOT d.is_snapshot;

CREATE TEMP TABLE arrivals AS
WITH decisions AS (
    SELECT o.*, d.mid IS NOT NULL AND decision_ns-d.ts_recv <= age_ns
                AND (d.ts_venue IS NULL OR d.ts_venue <= decision_ns) AS eligible
    FROM raw_orders o ASOF LEFT JOIN books d
      ON o.ticker=d.ticker AND o.decision_ns >= d.ts_recv
), classified AS (
    SELECT o.*, a.ts_recv AS at_book, CASE
        WHEN NOT eligible THEN 'INVALID_DECISION'
        WHEN a.mid IS NULL OR entry_ns-a.ts_recv > age_ns OR a.ts_venue > entry_ns THEN 'INVALID_ARRIVAL'
        WHEN price >= IF(side='yes', a.ask, 1-a.bid) THEN 'POST_ONLY'
    END AS refusal
    FROM decisions o ASOF LEFT JOIN books a
      ON o.ticker=a.ticker AND o.entry_ns >= a.ts_recv
)
SELECT o.*, coalesce(l.depth, 0) AS ahead, deadline_ns + delay_ns AS cancel_ns
FROM classified o LEFT JOIN levels l
  ON o.ticker=l.ticker AND o.at_book=l.ts_recv AND o.side=l.side AND o.price=l.price;

-- Equal-price volume consumes visible queue until the first trade-through clears it.
-- A later equal-price print can fill any residual regardless of the pre-through volume.
CREATE TEMP TABLE executions AS
WITH volume AS (
    SELECT a.*, p.ts_recv, p.ts_venue, p.ordinal, p.trade_id, p.size,
           bool_or(p.price < a.price) OVER tape AS cleared,
           sum(p.size) OVER tape AS cumulative
    FROM arrivals a JOIN prints p USING (ticker, side)
    WHERE refusal IS NULL AND p.price <= a.price AND p.ts_recv BETWEEN entry_ns AND cancel_ns
      AND p.reduction_ns > entry_ns AND p.ts_venue <= p.ts_recv
      AND (p.ts_venue > entry_ns OR (inclusive AND p.ts_venue = entry_ns))
    WINDOW tape AS (PARTITION BY order_id ORDER BY p.ts_recv, p.ordinal)
), residual AS (
    SELECT *, IF(cleared, size, greatest(0, least(size, cumulative-ahead))) AS available
    FROM volume
), allocated AS (
    SELECT *, least(qty, sum(available) OVER (
        PARTITION BY order_id ORDER BY ts_recv, ordinal
    )) AS filled
    FROM residual
)
SELECT order_id, ticker, side, price, ts_recv, ordinal, trade_id,
       filled - lag(filled, 1, 0) OVER (PARTITION BY order_id ORDER BY ts_recv, ordinal) AS amount,
       ts_recv BETWEEN deadline_ns AND cancel_ns AS in_race, age_ns
FROM allocated QUALIFY amount > 0;

CREATE TEMP TABLE fills AS
SELECT order_id, row_number() OVER (PARTITION BY order_id ORDER BY ts_recv, ordinal) AS fill_no,
       trade_id, ts_recv, price, amount, in_race
FROM executions;

CREATE TEMP TABLE decisions AS
WITH outstanding AS (
    SELECT a.order_id, refusal, ahead, deadline_ns, cancel_ns,
           refusal IS NULL AND coalesce(sum(amount) FILTER (ts_recv < deadline_ns), 0) < qty AS working,
           qty - coalesce(sum(amount), 0) AS remaining
    FROM arrivals a LEFT JOIN fills USING (order_id)
    GROUP BY a.order_id, refusal, ahead, deadline_ns, cancel_ns, qty
)
SELECT order_id, refusal, IF(refusal IS NULL, ahead, NULL) AS queue,
       IF(working, deadline_ns, NULL) AS requested, IF(working, cancel_ns, NULL) AS effective, remaining
FROM outstanding;

CREATE TEMP TABLE markouts AS
WITH intervals AS (
    SELECT *, ts_recv-lag(ts_recv) OVER (PARTITION BY ticker ORDER BY ts_recv) AS gap FROM books
), grid AS (
    SELECT e.*, label, e.ts_recv + horizon AS target, b.generation, b.mid AS fill_mid
    FROM executions e ASOF JOIN books b ON e.ticker=b.ticker AND e.ts_recv>=b.ts_recv
    CROSS JOIN (VALUES ('100ms', 100000000), ('1s', 1000000000), ('5s', 5000000000)) h(label, horizon)
), observations AS (
    SELECT g.*, CASE WHEN g.fill_mid IS NOT NULL AND b.ts_recv >= g.target-g.age_ns AND b.generation=g.generation
        AND (b.ts_venue IS NULL OR b.ts_venue <= g.target)
        AND EXISTS (SELECT 1 FROM books t WHERE t.ticker=g.ticker AND t.ts_recv >= g.target)
        AND NOT EXISTS (SELECT 1 FROM intervals t WHERE t.ticker=g.ticker
                        AND t.ts_recv > g.ts_recv AND t.ts_recv <= g.target
                        AND (t.mid IS NULL OR t.gap > g.age_ns))
        THEN IF(g.side='yes', b.mid, 1-b.mid) END AS future
    FROM grid g ASOF LEFT JOIN books b ON g.ticker=b.ticker AND g.target>=b.ts_recv
)
SELECT order_id, label, coalesce(sum((price-future)*100*amount),0) AS numerator,
       coalesce(sum(amount) FILTER (future IS NOT NULL),0) AS observed_qty,
       count(future) AS observed, count(*) AS total
FROM observations GROUP BY ALL;

-- Standard Kalshi taker. Charge seven hundredths of q*p*(1-p) in dollars,
-- then round up once in cents. Quantities in this order are whole contracts.
CREATE TEMP TABLE costs AS
WITH depth AS (
    SELECT o.ticker, o.payout_cents, (1-price)::DECIMAL(18,4) AS p,
           least(depth, greatest(0, qty + depth - sum(depth) OVER (ORDER BY price DESC)))::BIGINT AS q
    FROM raw_walk o JOIN levels USING (ticker, ts_recv) WHERE side='no'
), charges AS (
    SELECT *, 7*q*p*(1-p) AS fee_cents FROM depth
)
SELECT ceil(sum(fee_cents)) AS order_fee_cents,
       sum(ceil(fee_cents)) AS per_level_cents,
       sum(q*(payout_cents-100*p)) - order_fee_cents AS net_cents
FROM charges;

CREATE TEMP TABLE calendar AS
SELECT decision_ns, station, date_diff('day', DATE '1970-01-01', climate_date::DATE)*86400000000000
       - offset_minutes::BIGINT*60000000000 AS start_ns, start_ns+86400000000000 AS end_ns
FROM raw_cuts;

CREATE TEMP TABLE observations AS
WITH minutes AS (
    SELECT DISTINCT c.decision_ns, a.station, a.valid_ns, a.revision, a.received_ns, a.temp_f
    FROM raw_cuts c JOIN calendar b USING (decision_ns, station) JOIN raw_asos a USING (station)
    WHERE a.valid_ns >= b.start_ns AND a.valid_ns < b.end_ns AND a.verified
      AND length(trim(a.revision)) > 0 AND a.valid_ns%60000000000=0
      AND a.received_ns BETWEEN a.valid_ns AND c.decision_ns
      AND c.observation_ns-a.valid_ns BETWEEN 0 AND 240000000000
      AND (c.observation_ns-a.valid_ns)%60000000000=0
)
SELECT * FROM minutes
WINDOW cut AS (PARTITION BY decision_ns, station)
QUALIFY count(*) OVER cut = 5 AND count(DISTINCT valid_ns) OVER cut = 5
    AND countif(isfinite(temp_f)) OVER cut = 5;

CREATE TEMP TABLE averages AS
SELECT decision_ns, station, sum(temp_f)*0.2 AS mean_f FROM observations GROUP BY decision_ns, station;

CREATE TEMP TABLE vintages AS
WITH eligible AS (
    SELECT c.decision_ns, f.*, IF(f.source='nbm_probabilistic_v5', f.etag, NULL) AS bulletin
    FROM raw_cuts c JOIN raw_forecasts f USING (station)
    JOIN raw_targets t USING (source, model, variable, target_ns)
    WHERE f.publication_verified AND f.receipt_verified AND f.target_ns < c.expiry_ns
      AND f.runtime_ns <= f.published_ns AND f.published_ns <= f.received_ns
      AND f.received_ns <= c.decision_ns
      AND (f.source <> 'nbm_probabilistic_v5' OR (NOT f.is_multipart AND f.revision=f.etag
           AND regexp_full_match(f.etag, '[a-fA-F0-9]{32}')))
    QUALIFY row_number() OVER (PARTITION BY c.decision_ns,f.source,f.station,f.model,f.variable,
        f.runtime_ns,bulletin,f.target_ns ORDER BY f.published_ns DESC, f.received_ns DESC)=1
), complete AS (
    SELECT * FROM eligible e
    WINDOW issue AS (PARTITION BY decision_ns,source,IF(bulletin IS NULL,station,NULL),
                                  model,variable,runtime_ns,bulletin)
    QUALIFY (bulletin IS NULL OR min(published_ns) OVER issue = max(published_ns) OVER issue)
        AND count(*) OVER issue =
        (SELECT count(*) FROM raw_targets t CROSS JOIN raw_cuts c
         WHERE t.source=e.source AND t.model=e.model AND t.variable=e.variable
           AND c.decision_ns=e.decision_ns AND (e.bulletin IS NOT NULL OR c.station=e.station))
)
SELECT decision_ns, source, station, model, variable, runtime_ns, target_ns, revision,
       published_ns, received_ns, forecast
FROM complete
QUALIFY dense_rank() OVER (PARTITION BY decision_ns,source,station,model,variable
    ORDER BY runtime_ns DESC, IF(bulletin IS NULL, NULL, published_ns) DESC)=1;

CREATE TEMP TABLE weather_refusals AS
SELECT decision_ns, station, 'iem_asos_1m' AS source FROM raw_cuts ANTI JOIN averages USING (decision_ns, station)
UNION ALL
SELECT decision_ns, station, source FROM raw_cuts
CROSS JOIN (SELECT DISTINCT source, model, variable FROM raw_targets)
ANTI JOIN vintages USING (decision_ns, station, source, model, variable);

-- An NBM assignment needs one bulletin covering the whole station × lead grid at each issue.
CREATE TEMP TABLE nbm_checks AS
WITH bulletins AS (
    SELECT c.decision_ns, c.runtime_utc, f.etag,
           count(DISTINCT f.published_utc) > 1 OR bool_or(
               f.is_multipart IS NOT FALSE OR f.published_utc IS NULL OR f.published_utc < c.runtime_utc
               OR f.etag IS NULL OR NOT regexp_full_match(f.etag, '[a-fA-F0-9]{32}')
           ) AS invalid_publication,
           count(DISTINCT (f.station, f.fhr)) FILTER (
               f.fhr IN c.leads AND f.receipt_verified AND f.valid_utc < c.expiry_ns
               AND f.published_utc <= f.received_ns
           ) AS covered
    FROM raw_nbm_requests c JOIN raw_nbm_rows f USING (runtime_utc)
    WHERE f.station IN c.stations AND (f.received_ns IS NULL OR f.received_ns <= c.decision_ns)
    GROUP BY c.decision_ns, c.runtime_utc, f.etag
)
SELECT decision_ns, runtime_utc, CASE
    WHEN bool_or(invalid_publication) THEN 'UNVERIFIED_PUBLICATION'
    WHEN coalesce(max(covered), 0) < len(stations)*len(leads) THEN 'UNVERIFIED_AVAILABILITY'
END AS refusal
FROM raw_nbm_requests LEFT JOIN bulletins USING (decision_ns, runtime_utc)
GROUP BY decision_ns, runtime_utc, stations, leads;

CREATE TEMP TABLE reports AS
SELECT c.decision_ns, c.station, r.product_id, r.published_ns, r.received_ns, r.high_f
FROM raw_cuts c JOIN raw_cli r USING (station)
WHERE r.climate_date=c.report_date AND r.verified
  AND r.published_ns >= date_diff('day', DATE '1970-01-01', c.report_date::DATE)*86400000000000
                       - c.offset_minutes::BIGINT*60000000000
  AND r.published_ns <= r.received_ns AND r.received_ns <= c.decision_ns
QUALIFY row_number() OVER (PARTITION BY c.decision_ns, c.station ORDER BY r.published_ns DESC)=1;

-- PMData replaces both ladders. A delayed venue snapshot cannot roll back the current one.
CREATE TEMP TABLE pm_receipts AS
WITH ordered AS (
    SELECT *, max(timestamp) OVER (
        PARTITION BY market_slug ORDER BY local_timestamp, ordinal
    ) AS latest FROM raw_pm_books
    WHERE event_type='marketData' AND (timestamp IS NULL OR timestamp <= local_timestamp)
)
SELECT *, timestamp IS NOT NULL AND state='MARKET_STATE_OPEN' AS available
FROM ordered WHERE timestamp IS NULL OR timestamp=latest
QUALIFY row_number() OVER (PARTITION BY market_slug, local_timestamp ORDER BY ordinal DESC)=1;

CREATE TEMP TABLE pm_states AS
SELECT market_slug, local_timestamp, timestamp, ordinal, available FROM pm_receipts;

CREATE TEMP TABLE pm_levels AS
SELECT market_slug, local_timestamp, timestamp, ordinal, 'yes' AS side,
       unnest(bid_prices) AS price, unnest(bid_sizes) AS qty FROM pm_receipts WHERE available
UNION ALL
SELECT market_slug, local_timestamp, timestamp, ordinal, 'no',
       1-unnest(offer_prices), unnest(offer_sizes) FROM pm_receipts WHERE available;

CREATE TEMP TABLE pm_trade_conflicts AS
SELECT market_slug, trade_id, 'conflicting trade identity' AS refusal
FROM raw_pm_trades GROUP BY market_slug, trade_id
HAVING count(DISTINCT (timestamp, event_type, state, maker_side, taker_side, price, quantity)) > 1;

CREATE TEMP TABLE pm_prints AS
SELECT market_slug, local_timestamp, timestamp, ordinal, trade_id,
       IF(taker_side='ORDER_SIDE_SELL','yes','no') AS side,
       IF(taker_side='ORDER_SIDE_SELL',price,1-price) AS passive_price, quantity
FROM raw_pm_trades ANTI JOIN pm_trade_conflicts USING (market_slug)
WHERE event_type='trade' AND state='TRADE_STATE_NEW'
  AND (timestamp IS NULL OR timestamp <= local_timestamp)
  AND (maker_side,taker_side) IN (('ORDER_SIDE_BUY','ORDER_SIDE_SELL'),('ORDER_SIDE_SELL','ORDER_SIDE_BUY'))
QUALIFY row_number() OVER (PARTITION BY market_slug,trade_id ORDER BY local_timestamp,ordinal)=1;

-- Prices are ten-thousandths of a dollar, contracts are hundredths. Round ties to even once in cents.
CREATE TEMP TABLE pm_walk AS
WITH offers AS (
    SELECT t.market_slug, t.local_timestamp, ((1-price)*10000)::BIGINT AS ticks,
           (least(qty, greatest(0, target + qty - sum(qty) OVER (
               PARTITION BY t.market_slug, t.local_timestamp ORDER BY price DESC
           )))*100)::BIGINT AS q
    FROM pm_levels t JOIN raw_pm_orders USING (market_slug, local_timestamp) WHERE side='no'
), charges AS (
    SELECT *, 695::HUGEINT*q*ticks*(10000-ticks) AS n, 1_000_000_000_000 AS scale FROM offers WHERE q>0
)
SELECT market_slug, local_timestamp, ticks*0.01 AS p, q,
       n//scale + IF(n%scale > scale//2 OR n%(2*scale) = 3*scale//2, 1, 0) AS fee_cents
FROM charges;
