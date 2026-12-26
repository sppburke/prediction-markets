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
SELECT ticker, ts_recv, ts_venue, generation, valid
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
SELECT ticker, ts_recv, ts_venue, ordinal, trade_id,
       CASE WHEN taker_side = 'no' THEN 'yes' ELSE 'no' END AS side,
       CASE WHEN taker_side = 'no' THEN yes_price ELSE 1 - yes_price END AS price, size
FROM raw_trades
WHERE NOT is_block_trade AND taker_side IN ('yes','no') AND size > 0
QUALIFY row_number() OVER (PARTITION BY ticker, trade_id ORDER BY ts_recv, ordinal) = 1;

CREATE TEMP TABLE arrivals AS
WITH decisions AS (
    SELECT o.*, d.mid IS NOT NULL AND decision_ns-d.ts_recv <= age_ns AS eligible
    FROM raw_orders o ASOF LEFT JOIN books d
      ON o.ticker=d.ticker AND o.decision_ns >= d.ts_recv
), classified AS (
    SELECT o.*, a.ts_recv AS at_book, CASE
        WHEN NOT eligible THEN 'INVALID_DECISION'
        WHEN a.mid IS NULL OR entry_ns-a.ts_recv > age_ns THEN 'INVALID_ARRIVAL'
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
    SELECT o.ticker, o.payout_cents, ((1-price)*100)::BIGINT AS p,
           least(depth, greatest(0, qty + depth - sum(depth) OVER (ORDER BY price DESC)))::BIGINT AS q
    FROM raw_walk o JOIN levels USING (ticker, ts_recv) WHERE side='no'
), charges AS (
    SELECT *, 7*q*p*(100-p) AS numerator FROM depth
)
SELECT (sum(numerator)+9999)//10000 AS order_fee_cents,
       sum((numerator+9999)//10000) AS per_level_cents,
       sum(q*(payout_cents-p)) - order_fee_cents AS net_cents
FROM charges;

CREATE TEMP TABLE calendar AS
SELECT decision_ns, date_diff('day', DATE '1970-01-01', climate_date::DATE)*86400000000000
       - offset_minutes::BIGINT*60000000000 AS start_ns, start_ns+86400000000000 AS end_ns
FROM raw_cuts;

CREATE TEMP TABLE averages AS
WITH minutes AS (
    SELECT c.decision_ns, a.valid_ns, a.temp_f
    FROM raw_cuts c JOIN calendar b USING (decision_ns) JOIN raw_asos a USING (station)
    WHERE a.valid_ns >= b.start_ns AND a.valid_ns < b.end_ns AND a.verified
      AND a.received_ns BETWEEN a.valid_ns AND c.decision_ns
      AND c.observation_ns-a.valid_ns BETWEEN 0 AND 240000000000
      AND (c.observation_ns-a.valid_ns)%60000000000=0
    QUALIFY row_number() OVER (
        PARTITION BY c.decision_ns,a.valid_ns ORDER BY a.received_ns DESC
    )=1
)
SELECT decision_ns, sum(temp_f)*0.2 AS mean_f FROM minutes GROUP BY decision_ns HAVING count(*)=5;

CREATE TEMP TABLE vintages AS
WITH eligible AS (
    SELECT c.decision_ns, f.*
    FROM raw_cuts c JOIN raw_forecasts f USING (station)
    JOIN raw_targets t USING (source, model, variable, target_ns)
    WHERE f.publication_verified AND f.receipt_verified AND f.target_ns < c.expiry_ns
      AND f.runtime_ns <= f.published_ns AND f.published_ns <= f.received_ns
      AND f.received_ns <= c.decision_ns
      AND (f.source <> 'nbm_probabilistic_v5' OR (NOT f.is_multipart AND length(f.etag)=32))
    QUALIFY row_number() OVER (PARTITION BY c.decision_ns,f.source,f.model,f.variable,
        f.runtime_ns,f.target_ns ORDER BY f.published_ns DESC, f.received_ns DESC)=1
), complete AS (
    SELECT * FROM eligible e
    QUALIFY count(*) OVER (PARTITION BY decision_ns,source,model,variable,runtime_ns) =
        (SELECT count(*) FROM raw_targets t WHERE t.source=e.source
            AND t.model=e.model AND t.variable=e.variable)
)
SELECT decision_ns, source, station, model, variable, runtime_ns, target_ns, revision,
       published_ns, received_ns, forecast
FROM complete
QUALIFY dense_rank() OVER (PARTITION BY decision_ns,source,model,variable ORDER BY runtime_ns DESC)=1;

CREATE TEMP TABLE reports AS
SELECT c.decision_ns, r.product_id, r.published_ns, r.received_ns, r.high_f
FROM raw_cuts c JOIN raw_cli r USING (station)
WHERE r.climate_date=c.report_date AND r.verified
  AND r.published_ns <= r.received_ns AND r.received_ns <= c.decision_ns
QUALIFY row_number() OVER (PARTITION BY c.decision_ns ORDER BY r.published_ns DESC)=1;

-- PMData replaces both ladders. A delayed venue snapshot cannot roll back the current one.
CREATE TEMP TABLE pm_levels AS
WITH snapshots AS (
    SELECT * FROM raw_pm_books WHERE event_type='marketData'
    QUALIFY timestamp = max(timestamp) OVER (
        PARTITION BY market_slug ORDER BY local_timestamp, ordinal
    )
), sides AS (
    SELECT market_slug, local_timestamp, timestamp, ordinal, state, 'yes' AS side,
           unnest(bid_prices) AS price, unnest(bid_sizes) AS qty FROM snapshots
    UNION ALL
    SELECT market_slug, local_timestamp, timestamp, ordinal, state, 'no',
           1-unnest(offer_prices), unnest(offer_sizes) FROM snapshots
)
SELECT * EXCLUDE (state) FROM sides WHERE state='MARKET_STATE_OPEN';

CREATE TEMP TABLE pm_prints AS
SELECT market_slug, local_timestamp, timestamp, ordinal, trade_id,
       IF(taker_side='ORDER_SIDE_SELL','yes','no') AS side,
       IF(taker_side='ORDER_SIDE_SELL',price,1-price) AS passive_price, quantity
FROM raw_pm_trades
WHERE event_type='trade' AND state='TRADE_STATE_NEW'
  AND (maker_side,taker_side) IN (('ORDER_SIDE_BUY','ORDER_SIDE_SELL'),('ORDER_SIDE_SELL','ORDER_SIDE_BUY'))
QUALIFY row_number() OVER (PARTITION BY market_slug,trade_id ORDER BY local_timestamp,ordinal)=1;

-- Prices in cents and size in hundredths. Standard taker rounds exact ties to even.
CREATE TEMP TABLE pm_walk AS
WITH offers AS (
    SELECT t.market_slug, t.local_timestamp, ((1-price)*100)::BIGINT AS p,
           (least(qty, greatest(0, target + qty - sum(qty) OVER (
               PARTITION BY t.market_slug, t.local_timestamp ORDER BY price DESC
           )))*100)::BIGINT AS q
    FROM pm_levels t JOIN raw_pm_orders USING (market_slug, local_timestamp) WHERE side='no'
), charges AS (
    SELECT *, 695*q*p*(100-p) AS n FROM offers WHERE q>0
)
SELECT market_slug, local_timestamp, p, q,
       n//100000000 + IF(n%100000000 > 50000000 OR n%200000000 = 150000000, 1, 0) AS fee_cents
FROM charges;
