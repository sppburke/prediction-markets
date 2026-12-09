#!/usr/bin/env python3
"""Deterministic first-entry taker-print, horizon and survival tests (#757)."""
from __future__ import annotations

import csv
import hashlib
import json
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb

import latency_shift_rerank as ranker
from test_ranker_duck_parity import fee_evidence, write_market_scope

WALLET = '0x' + '1' * 40
MAKER_WALLET = '0x' + '2' * 40
DAY = 1_776_384_000 // 86400 * 86400
FIELDS = ['wallet', 'market_id', 'outcome_id', 'entry_ts', 'ttr_secs', 'resolved_at', 'payoff']


def position(market, entry=DAY + 100, *, marker=DAY, payoff=1):
    return (WALLET, market, '0', entry, marker - entry, marker, payoff)


def first_entry(row, px=.4, *, fee=True, wallet=None, second=None):
    return (wallet or row[0], row[1], int(row[2]), second if second is not None else row[3],
            '10', str(px * 10), str(px * 10 + (.01 if fee else 0)))


def args(root, **overrides):
    result = SimpleNamespace(positions_csv=str(root / 'positions.csv'), min_trl=0,
                             market_scope=str(root / 'market_scope.json'),
                             out_dir=str(root), db=str(root / 'candidate.db'),
                             min_ttr_secs=60, ttr_max_secs=86400, latency_shift_secs=2.,
                             fill_window_secs=120., slip_cents=.5, price_min=.15, price_max=.65,
                             floor_tstat=3., half_life_days=0., schema_two=True)
    result.__dict__.update(overrides)
    return result


class PrintOracle(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.con = self.print_connection()

    @staticmethod
    def print_connection():
        con = duckdb.connect()
        con.execute('SET threads=2')
        con.execute('CREATE TABLE entries (wallet_hex VARCHAR, condition_id VARCHAR, outcome_id INTEGER, '
                    'source_time_unix BIGINT, share_amount_str VARCHAR, '
                    'price_weighted_share_amount_str VARCHAR, source_usdc_amount_str VARCHAR)')
        con.execute('CREATE VIEW projection AS SELECT * FROM entries')
        return con

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def write_positions(self, positions, scope=None, fees=None):
        with open(self.root / 'positions.csv', 'w', newline='') as file:
            writer = csv.writer(file)
            writer.writerow(FIELDS)
            writer.writerows(positions)
        write_market_scope(self.root / 'market_scope.json',
                           scope if scope is not None else {row[1] for row in positions}, fees=fees)

    def run_pipeline(self, positions, prints, **overrides):
        self.write_positions(positions)
        self.con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)',
                             [first_entry(row) for row in positions] + prints)
        a = args(self.root, **overrides)
        ranker.load_positions(self.con, a)
        ranker.reprice_positions(self.con, a)
        ranker.score_wallets(self.con, a, DAY + 86400)
        return a

    def outcomes(self):
        return {row[0]: row[1:] for row in self.con.execute(
            'SELECT market_id, outcome, sample_t, sample_price, net FROM positions').fetchall()}

    def test_first_second_max_fee_print_and_window_boundaries(self):
        positions = [position(m) for m in ('two', 'last', 'late', 'tie', 'maker', 'own')]
        prints = []
        for row in positions:
            name = row[1]
            if name == 'own':
                continue  # The candidate's own first entry is outside its lookup window.
            offset = {'two': 2, 'last': 120, 'late': 121, 'tie': 2, 'maker': 2}[name]
            prints.append(first_entry(row, .4, wallet='other', second=row[3] + offset,
                                      fee=name != 'maker'))
            if name == 'tie':
                prints.extend([first_entry(row, .6, wallet='higher', second=row[3] + 2),
                               first_entry(row, .64, wallet='later', second=row[3] + 3),
                               first_entry(row, .9, wallet='maker', second=row[3] + 2, fee=False),
                               first_entry(row, .2, wallet='early', second=row[3] + 1)])
        self.run_pipeline(positions, prints)
        results = self.outcomes()
        self.assertEqual(results['two'][0:2], ('repriced', DAY + 102))
        self.assertEqual(results['last'][0:2], ('repriced', DAY + 220))
        for market in ('late', 'maker', 'own'):
            self.assertEqual(results[market], ('no_print', None, None, None))
        self.assertEqual(results['tie'][0:3], ('repriced', DAY + 102, .6))
        eff = .605
        self.assertAlmostEqual(results['tie'][3], 1 / (eff * (1 + .07 * (1 - eff))) - 1)

    def test_fee_threshold_is_strict_and_does_not_stop_the_first_print_search(self):
        positions = [position('a'), position('b')]
        prints = [first_entry(row, wallet='equal', second=row[3] + 2) for row in positions]
        self.con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)',
                             [(*row[:-1], '4.002') for row in prints])
        self.run_pipeline(positions, [(*first_entry(row, wallet='over', second=row[3] + 3)[:-1], '4.002001')
                                      for row in positions])
        self.assertTrue(all(value[0:2] == ('repriced', DAY + 103) for value in self.outcomes().values()))

    def test_oracle_v10_match_time_fee_and_print_parity(self):
        cutover = 1795219379
        marker = cutover // 86400 * 86400
        btc_old = position('btc', cutover - 3, marker=marker)
        btc_new = ('second', *position('btc', cutover - 2, marker=marker)[1:])
        eth = position('eth', cutover - 1, marker=marker)
        new_series = position('new-metal-series', cutover, marker=marker)
        band = position('band', cutover, marker=marker)
        mixed = position('mixed', cutover - 2, marker=marker)
        moved = position('moved', cutover - 2, marker=marker)
        maker_before = (MAKER_WALLET, *position('maker-before', cutover - 1, marker=marker)[1:])
        maker_after = (MAKER_WALLET, *position('maker-after', cutover, marker=marker)[1:])
        positions = [btc_old, btc_new, eth, new_series, band, mixed, moved,
                     ('second', *position('no-print', cutover, marker=marker)[1:])]
        entries = [first_entry(row) for row in positions] + [
            (*first_entry(btc_old, wallet='equal', second=cutover - 1)[:-1], '4.002'),
            first_entry(btc_old, .35, wallet='old', second=cutover - 1),
            # The entry precedes the cut. This newly labelled print raises the price at
            # the second that the lower, already fee-paying print also occupies.
            ('new', 'btc', 0, cutover, '10', '5.5', '5.5022'),
            first_entry(btc_new, .45, wallet='lower', second=cutover),
            first_entry(btc_new, .61, wallet='later', second=cutover + 1),
            first_entry(eth, .45, wallet='eth-print', second=cutover + 2),
            first_entry(new_series, .50, wallet='metal-print', second=cutover + 2),
            first_entry(band, .90, wallet='band-print', second=cutover + 2),
            first_entry(moved, .4, wallet='later', second=cutover + 1),
            first_entry(maker_before, fee=False),
            (MAKER_WALLET, 'maker-after', 0, cutover, '28', '14', '14.001001'),
        ]
        positions.extend([maker_before, maker_after])
        fees = {'btc': fee_evidence(.05, 'crypto_btc_5m_15m_fees'),
                'eth': fee_evidence(), 'new-metal-series': fee_evidence(), 'band': fee_evidence(),
                'no-print': fee_evidence(), 'threshold': fee_evidence(), 'moved': fee_evidence(),
                'high': fee_evidence(), 'rounded': fee_evidence(), 'mixed': fee_evidence(),
                'maker-after': fee_evidence(), 'btc-high': fee_evidence(.05, 'crypto_btc_5m_15m_fees')}
        # The first four rows share one market across the cut. Each wallet has
        # one maker-share row, so its share also checks that row's exact label.
        labels = [
            ('old-equal', 'threshold', cutover - 1, '20', '10', '10.005', False),
            ('old-over', 'threshold', cutover - 1, '20', '10', '10.005001', True),
            ('new-equal', 'threshold', cutover, '28', '14', '14.001000', False),
            ('new-over', 'threshold', cutover, '28', '14', '14.001001', True),
            ('early-high', 'moved', cutover, '100', '96', '96.0384', True),
            ('above-boundary', 'high', cutover, '100', '99.5', '99.50497', False),
            ('rounded-fee', 'rounded', cutover, '0.2', '0.1984', '0.19841', False),
            ('btc-high', 'btc-high', cutover, '100', '99.2', '99.23968', True),
            ('btc-below-margin', 'btc-high', cutover, '28', '14', '14.003', False),
            ('zero-excess', 'no-rate', cutover, '20', '10', '10', False),
            ('mixed-print', 'mixed', cutover, '50', '25', '25.0025', True),
        ]
        for wallet, market, second, shares, pws, usdc, _ in labels:
            positions.append((wallet, *position(market, second, marker=marker)[1:]))
            entries.append((wallet, market, 0, second, shares, pws, usdc))

        def run(con, *, compact, reverse=False):
            self.write_positions(positions[::-1] if reverse else positions, fees=fees)
            con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)',
                            entries[::-1] if reverse else entries)
            if not compact:
                con.execute('DROP VIEW projection')
                con.execute("CREATE TABLE activity_groups_v2 AS SELECT *, "
                            "ROW_NUMBER() OVER () AS source_trade_id, 1 AS coverage_generation, "
                            "'yes' AS asset FROM entries")
                con.execute("CREATE TABLE ranker_entries_v2 AS SELECT source_trade_id, "
                            "coverage_generation AS activity_generation FROM activity_groups_v2")
                con.execute("CREATE TABLE clob_payout_evidence_v2 AS SELECT DISTINCT condition_id AS market_id, "
                            """'[{"token_id":"yes"},{"token_id":"no"}]' AS tokens_json FROM entries""")
            a = args(self.root)
            ranker.load_positions(con, a)
            self.assertEqual(ranker.reprice_positions(con, a), {'0.070': 1, '0.050': 1, '0.010': 3})
            ranker.score_wallets(con, a, cutover + 86400)
            results = {(wallet, market): (reason, second, price, net)
                       for wallet, market, reason, second, price, net in con.execute(
                           'SELECT wallet, market_id, outcome, sample_t, sample_price, net FROM positions'
                       ).fetchall()}
            return results, {row['wallet']: (row['maker_share'], row['eligible'], row['survives'])
                             for row in ranker.ranked_rows(con)}

        baseline = run(self.con, compact=True)
        outcomes, wallets = baseline
        for wallet, _, _, _, _, _, fee_paying in labels:
            self.assertEqual(wallets[wallet][0], '0.0' if fee_paying else '1.0', wallet)
        self.assertEqual(wallets[MAKER_WALLET][0], '0.5')
        self.assertEqual(outcomes[WALLET, 'band'], ('price_band', cutover + 2, .90, None))
        self.assertEqual(outcomes[WALLET, 'moved'], ('price_band', cutover, .96, None))
        self.assertEqual(outcomes['second', 'no-print'], ('no_print', None, None, None))
        for wallet, market, second, price, rate in (
            (WALLET, 'btc', cutover - 1, .35, .07),
            ('second', 'btc', cutover, .55, .05),
            (WALLET, 'eth', cutover + 2, .45, .01),
            (WALLET, 'new-metal-series', cutover + 2, .50, .01),
            (WALLET, 'mixed', cutover, .50, .01),
        ):
            eff = price + .005
            self.assertEqual(outcomes[wallet, market],
                             ('repriced', second, price, 1 / (eff * (1 + rate * (1 - eff))) - 1))
        for compact, reverse in ((True, True), (False, False), (False, True)):
            with self.subTest(compact=compact, reverse=reverse):
                self.con.close()
                self.con = self.print_connection()
                self.assertEqual(run(self.con, compact=compact, reverse=reverse), baseline)

    def load_pre_cutover_positions(self):
        positions, entries = [], []
        for day in range(10):
            marker = DAY + day * 86400
            for index, price in enumerate((.35 + day / 1000, .5 + day / 1000)):
                row = position(f'market-{day}-{index}', marker + 100, marker=marker)
                maker_row = (MAKER_WALLET, *row[1:])
                positions.extend((row, maker_row))
                entries.extend((first_entry(row), first_entry(maker_row, fee=index == 1),
                                first_entry(row, price, wallet='print', second=row[3] + 2)))
        no_print, band = position('no-print'), position('price-band')
        positions.extend((no_print, band))
        entries.extend((first_entry(no_print), first_entry(band),
                        first_entry(band, .9, wallet='print', second=band[3] + 2)))
        self.assertLess(max(row[3] for row in entries), 1795219379)
        self.write_positions(positions)
        self.con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)', entries)
        a = args(self.root, min_trl=20)
        ranker.load_positions(self.con, a)
        return a

    def pre_cutover_results(self, a):
        ranker.score_wallets(self.con, a, DAY + 10 * 86400)
        return {
            'positions': [list(row) for row in self.con.execute(
                'SELECT wallet, market_id, outcome_id, outcome, sample_t, sample_price, net '
                'FROM positions ORDER BY wallet, market_id, outcome_id').fetchall()],
            'wallets': [list(row) for row in self.con.execute(
                'SELECT wallet, maker_share, eligible, survives FROM ranked ORDER BY wallet').fetchall()],
        }

    def test_oracle_v9_pre_cutover_matches_oracle8(self):
        fixture = Path(__file__).with_name('fixtures') / 'oracle8_pre_cutover_parity.json'
        expected = json.loads(fixture.read_text())
        # Both wallets fill on ten UTC days. Only the wallet below the maker cap survives.
        self.assertEqual(expected['wallets'], [[WALLET, '0.0', True, True],
                                               [MAKER_WALLET, '0.5', False, False]])
        a = self.load_pre_cutover_positions()
        self.assertEqual(ranker.reprice_positions(self.con, a), {'0.070': 40})
        self.assertEqual(self.pre_cutover_results(a), {key: expected[key] for key in ('positions', 'wallets')})

    def test_oracle_v10_refuses_only_required_fee_evidence(self):
        cutover = 1795219379
        marker = cutover // 86400 * 86400
        valid = fee_evidence(.05, 'crypto_btc_5m_15m_fees')
        cases = [({}, 'missing'), ({'market': None}, 'conflicting'),
                 ({'market': {**valid, 'feesEnabled': False}}, 'feesEnabled'),
                 ({'market': {**valid, 'feeSchedule': 'malformed'}}, 'malformed'),
                 ({'market': {**valid, 'feeSchedule': {**valid['feeSchedule'], 'exponent': 2}}}, 'exponent'),
                 ({'market': {**valid, 'feeSchedule': {**valid['feeSchedule'], 'takerOnly': False}}}, 'takerOnly'),
                 ({'market': fee_evidence(.01, 'crypto_btc_5m_15m_fees')}, 'pair'),
                 ({'market': valid}, 'nearby decimal')]

        def assert_refused(con, condition, row_second, reason, census):
            with mock.patch.object(ranker, 'log') as logged:
                self.assertEqual(ranker.rerank(con, args(self.root), 2), 1)
            messages = [call.args[0] for call in logged.call_args_list]
            coverages = [message for message in messages if message.startswith('fee coverage: ')]
            self.assertEqual(len(coverages), 1)
            self.assertTrue(coverages[0].endswith(census), coverages[0])
            self.assertEqual(messages[-2], coverages[0])
            self.assertIn(f'fee coverage refused: cycle={self.root.name} '
                          f'condition={condition} row_second={row_second}', messages[-1])
            self.assertIn(reason, messages[-1])
            for filename in ('oracle_outcomes.csv', 'latency_shift_ranked.csv',
                             'latency_shift_basket.txt', 'oracle_manifest.json', 'before_after_diff.json'):
                self.assertFalse((self.root / filename).exists(), filename)

        for evidence, reason in cases:
            for sample_t in (cutover - 1, cutover):
                with self.subTest(reason=reason, sample_t=sample_t), self.print_connection() as con:
                    current = [position('market', sample_t - 2, marker=marker),
                               position('no-print', cutover - 3, marker=marker)]
                    self.write_positions(current, fees=evidence)
                    if reason == 'nearby decimal':
                        scope = self.root / 'market_scope.json'
                        scope.write_text(scope.read_text().replace('0.05', '0.0500000000000000001'))
                    con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)',
                                    [first_entry(row) for row in current] +
                                    [first_entry(current[0], wallet='print', second=sample_t)])
                    if sample_t < cutover:
                        a = args(self.root)
                        ranker.load_positions(con, a)
                        with mock.patch.object(ranker, 'log') as logged:
                            self.assertEqual(ranker.reprice_positions(con, a), {'0.070': 1})
                        self.assertIn('required=0 resolved=0', logged.call_args.args[0])
                    else:
                        status = reason if reason in ('missing', 'conflicting') else 'unsupported'
                        census = (f'required=1 resolved=0 missing={int(status == "missing")} '
                                  f'conflicting={int(status == "conflicting")} unsupported={int(status == "unsupported")}')
                        assert_refused(con, 'market', cutover, 'pair' if reason == 'nearby decimal' else reason, census)

        maker = (MAKER_WALLET, *position('z-maker', cutover, marker=marker)[1:])
        band = position('a-band', cutover, marker=marker)
        extra = position('extra', cutover - 1, marker=marker)
        band_print = first_entry(band, .90, wallet='print', second=cutover + 120)
        earlier_maker = ('second', *position('a-band', cutover + 1, marker=marker)[1:])
        later_maker = ('second', *position('a-band', cutover + 140, marker=marker)[1:])
        for current, tape, condition, row_second, reason, missing, conflicting in (
            ([maker], [first_entry(maker)], 'z-maker', cutover, 'missing: fee schedule absent', 1, 0),
            ([band, extra], [first_entry(band, fee=False), first_entry(extra), band_print],
             'a-band', cutover + 120, 'conflicting: fee observations disagree', 0, 1),
            ([maker, band, extra, earlier_maker],
             [first_entry(maker), first_entry(band, fee=False), first_entry(extra),
              band_print, first_entry(earlier_maker)],
             'a-band', cutover + 1, 'conflicting: fee observations disagree', 1, 1),
            ([maker, band, extra, later_maker],
             [first_entry(maker), first_entry(band, fee=False), first_entry(extra),
              band_print, first_entry(later_maker)],
             'a-band', cutover + 120, 'conflicting: fee observations disagree', 1, 1),
        ):
            with self.subTest(condition=condition, needed=missing + conflicting), self.print_connection() as con:
                self.write_positions(current, fees={row[1]: None for row in current if row[1] == 'a-band'})
                con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)', tape)
                assert_refused(con, condition, row_second, reason,
                               f'required={missing + conflicting} resolved=0 missing={missing} '
                               f'conflicting={conflicting} unsupported=0')

        neutral = ('neutral-maker', *position('neutral', cutover, marker=marker)[1:])
        earlier = position('earlier', cutover - 3, marker=marker)
        gap = position('gap', cutover + 30, marker=marker)
        later = ('second', *position('gap', gap[3] + 900, marker=marker)[1:])
        other = ('second', *position('other', cutover, marker=marker)[1:])
        current = [neutral, earlier, gap, later, other]
        self.write_positions(current, fees={'neutral': None, 'earlier': None, 'gap': None})
        self.con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)',
                             [first_entry(row, fee=False) for row in current] + [
                                 first_entry(earlier, wallet='old', second=cutover - 1),
                                 first_entry(earlier, wallet='new', second=cutover),
                                 first_entry(gap, wallet='between', second=gap[3] + 500),
                             ])
        a = args(self.root)
        ranker.load_positions(self.con, a)
        with mock.patch.object(ranker, 'log') as logged:
            self.assertEqual(ranker.reprice_positions(self.con, a), {'0.070': 1})
        self.assertIn('required=0 resolved=0 missing=0 conflicting=0 unsupported=0', logged.call_args.args[0])
        self.assertEqual(self.con.execute("SELECT maker_share FROM maker_shares WHERE wallet=?",
                                          [neutral[0]]).fetchone(), (1.0,))
        self.assertEqual(self.con.execute("SELECT outcome, sample_t FROM positions WHERE market_id='earlier'").fetchall(),
                         [('repriced', cutover - 1)])
        self.assertEqual(self.con.execute("SELECT outcome, sample_t FROM positions WHERE market_id='gap'").fetchall(),
                         [('no_print', None), ('no_print', None)])

    def test_future_entry_and_print_tail_are_independent_of_decay_anchor(self):
        positions = [position('a', DAY + 1000), position('b', DAY + 2000)]
        prints = [first_entry(row, wallet='other', second=row[3] + 120) for row in positions]
        self.run_pipeline(positions, prints)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM positions WHERE outcome='repriced'").fetchone()[0], 2)
        # Entries and prints after the anchor still score (decay clips future ages).
        self.con.execute('DROP VIEW ranked')
        self.con.execute('DROP TABLE scores')
        ranker.score_wallets(self.con, args(self.root), DAY)
        self.assertEqual(next(ranker.ranked_rows(self.con))['n_filled'], '2')

    def test_effective_price_band_and_payoff(self):
        positions = [position(m, payoff=.5) for m in ('floor', 'below', 'ceiling', 'inside')]
        prices = [.145, .144, .645, .644]
        self.run_pipeline(positions, [first_entry(row, px, wallet='other', second=row[3] + 2)
                                      for row, px in zip(positions, prices)])
        results = self.outcomes()
        self.assertEqual({key: value[0] for key, value in results.items()},
                         {'floor': 'repriced', 'below': 'price_band', 'ceiling': 'price_band', 'inside': 'repriced'})
        self.assertAlmostEqual(results['floor'][3], .5 / (.15 * (1 + .07 * .85)) - 1)
        row = next(ranker.ranked_rows(self.con))
        self.assertEqual(row['fill_rate'], '1.0')
        self.assertEqual(row['n_total'], 4)
        self.assertEqual(row['n_filled'], '2')

    def test_maker_denominator_precedes_scope_price_pair_and_pricing_filters(self):
        positions = [position('priced'), position('missing'), position('band'),
                     position('horizon', DAY + 86400 - 61)]
        self.write_positions(positions)
        entries = [first_entry(row, fee=index < 2) for index, row in enumerate(positions)]
        entries += [first_entry(positions[0], wallet='other', second=DAY + 102),
                    first_entry(positions[2], .9, wallet='other', second=DAY + 102),
                    first_entry(positions[0], fee=False, wallet=WALLET, second=DAY + 86400 + 1)]
        self.con.executemany('INSERT INTO entries VALUES (?,?,?,?,?,?,?)', entries)
        a = args(self.root)
        ranker.load_positions(self.con, a)
        self.assertEqual(self.con.execute('SELECT maker_share FROM maker_shares').fetchone()[0], .5)
        ranker.reprice_positions(self.con, a)
        self.assertEqual(self.outcomes()['horizon'][0], 'scheduled_horizon')
        ranker.score_wallets(self.con, a, DAY + 86400)
        row = next(ranker.ranked_rows(self.con))
        self.assertEqual(row['maker_share'], '0.5')
        self.assertFalse(row['eligible'])
        self.assertEqual(row['fill_rate'], '0.5')

    def test_survival_gates_and_coverage_is_reported_without_a_gate(self):
        # Ten entry days: survival's t is clustered by day, so one day alone cannot survive.
        positions = [position(str(index), DAY + index % 10 * 86400 + 100, marker=DAY + index % 10 * 86400)
                     for index in range(61)]
        self.run_pipeline(positions, [first_entry(row, .3 + index / 1000, wallet='other', second=row[3] + 2)
                                      for index, row in enumerate(positions[:20])], min_trl=20)
        row = next(ranker.ranked_rows(self.con))
        self.assertTrue(row['survives'])
        self.assertEqual(row['n_filled'], '20')
        self.assertEqual(row['fill_rate'], str(round(20 / 61, 4)))
        for n, maker, t, mean, days, eligible, survives in (
            (20, .499, 3., .1, 10, True, True), (20, .5, 4., .1, 10, False, False),
            (19, 0., 4., .1, 10, False, False), (1, 0., 4., .1, 10, False, False),
            (20, 0., 2.999, .1, 10, True, False), (20, 0., 3., 0., 10, True, False),
            (20, 0., 4., .1, 9, False, False),
        ):
            with self.subTest(n=n, maker=maker, t=t, mean=mean, days=days):
                self.con.execute('DROP VIEW ranked'); self.con.execute('DROP TABLE scores')
                self.con.execute("UPDATE positions SET outcome=CASE WHEN ordinal <= ? THEN 'repriced' ELSE 'no_print' END", [n])
                self.con.execute('UPDATE maker_shares SET maker_share=?', [maker])
                # The unclustered t (99) is ignored: survival reads the day-clustered t.
                with mock.patch.object(ranker, 'weighted_stats', return_value=(mean, 1., n, 99.)), \
                        mock.patch.object(ranker, 'day_clustered_tstat', return_value=(t, days)):
                    ranker.score_wallets(self.con, args(self.root, min_trl=20), DAY + 86400)
                result = next(ranker.ranked_rows(self.con))
                self.assertEqual((result['eligible'], result['survives']), (eligible, survives))

    def test_manifest_identity_and_removed_flags(self):
        with mock.patch.object(sys, 'argv', ['rank', '--ranked-csv', 'r', '--positions-csv', 'p',
                                             '--market-scope', 's']):
            a = ranker.parse_args()
        self.assertEqual((a.slip_cents, a.floor_tstat, a.min_ttr_secs, a.ttr_max_secs, a.price_max),
                         (.5, 3., 60, 86400, .65))
        self.assertEqual((ranker.ORACLE_NAME, ranker.ORACLE_VERSION, ranker.PRE_CUTOVER_FEE_RATE,
                          ranker.MAKER_SHARE_CAP, ranker.MIN_ACTIVE_DAYS),
                         ('first-entry-taker-print', 10, .07, .5, 10))
        self.assertIn('maker_share', ranker.RANKED_FIELDS)
        for removed in ('emit_targets', 'min_fill_rate', 'min_active_months', 'min_avg_per_month'):
            self.assertFalse(hasattr(a, removed))

    def test_every_pass_one_row_must_be_in_the_scope_it_covers(self):
        other = '0x' + '2' * 40
        # The out-of-scope row belongs to a wallet that could never survive (one entry, MinTRL 20).
        positions = [position('in'), (other, 'out', '0', DAY + 100, -100, DAY, 1)]
        self.write_positions(positions, scope=['in'])
        with self.assertRaisesRegex(ValueError, '1 pass-one market\\(s\\) outside the market scope'):
            ranker.load_positions(self.con, args(self.root, min_trl=20))
        for floor, completed in ((DAY + 100 - 86_399, 2**62), (0, DAY + 99)):
            with self.subTest(floor=floor, completed=completed):
                self.write_positions(positions[:1])
                write_market_scope(self.root / 'market_scope.json', ['in'],
                                   end_date_min=floor, completed_at=completed)
                with self.assertRaisesRegex(ValueError, 'does not cover'):
                    ranker.load_positions(duckdb.connect(), args(self.root))


class ManifestRun(unittest.TestCase):
    def test_real_export_manifest_identity_hashes_and_spill_retry(self):
        import os
        from test_ranker_duck_parity import build_format_three_cache, _export_certified_cache, ts
        from ranker_duck import get_engine, duck_extract_positions_v2

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            db = root / 'cache.db'
            rows, _, _ = build_format_three_cache(str(db), with_prints=True, entry=ts(2026, 11, 20, 20))
            self.assertLess(max(row['source_time_unix'] for row in rows), ranker.FEE_CUTOVER_UNIX)
            parquet = root / 'parquet'
            projection = _export_certified_cache(str(db), str(parquet))
            self.assertEqual(projection['oracle_version'], 6)
            positions = root / 'positions.csv'
            engine = get_engine(force='duck', parquet_dir=str(parquet), schema_version=2)
            with positions.open('w', newline='') as file:
                writer = csv.writer(file)
                writer.writerow(['wallet','market_id','outcome_id','entry_ts','ttr_secs','price','contracts','payoff','resolved_at'])
                for chunk in duck_extract_positions_v2(engine, ['0x' + 'a' * 40, '0x' + 'b' * 40], 0, 2**62):
                    writer.writerows(chunk.itertuples(index=False, name=None))
            engine.close()
            with positions.open(newline='') as file:
                fieldnames, first, *remaining = csv.reader(file)
            tied = [('0x' + digit * 40, *first[1:]) for digit in ('c', 'd')]

            def write_positions(rows):
                with positions.open('w', newline='') as file:
                    writer = csv.writer(file)
                    writer.writerow(fieldnames)
                    writer.writerows(rows)

            physical_order = [first, *remaining, *tied]
            write_positions(physical_order)
            ranked = root / 'ranked.csv'; ranked.write_text('wallet\n')
            before = root / 'before.json'; before.write_text('[]')
            cycle = root / 'cycle.json'; cycle.write_text('{}')
            stage = root / 'stage.json'; stage.write_text('{}')
            versions = root / 'versions.json'
            versions.write_text(json.dumps(dict(source='polymarket-public-activity', activity_schema=2,
                                                activity_parser=2, clob_resolution_schema=2,
                                                clob_resolution_parser=2, cache_schema=2, configuration=1)))
            out = root / 'out'; out.mkdir()
            unrelated = out / 'pass2-unrelated'; unrelated.mkdir(); (unrelated / 'keep').write_text('retained')
            fees = {row["condition_id"]: fee_evidence() for row in rows}
            scope = write_market_scope(root / 'scope.json', fees, fees=fees)
            argv = ['rank', '--db', str(db), '--ranked-csv', str(ranked), '--positions-csv', str(positions),
                    '--out-dir', str(out), '--as-of', '2026-11-21', '--git-sha', 'd734123',
                    '--before-ranking-json', str(before),
                    '--cycle-manifest-file', str(cycle), '--cache-stage-record', str(stage),
                    '--pipeline-versions-file', str(versions), '--market-scope', scope]
            manifests = []
            ranked_bytes = []
            for threads in ('1', '4'):
                spill = out / 'pass2-spill'; spill.mkdir(); (spill / 'stale').write_text('old')
                with mock.patch.dict(os.environ, {'PE_RANKER_PARQUET_DIR': str(parquet),
                                                  'PE_RANKER_DUCKDB_THREADS': threads}), mock.patch.object(sys, 'argv', argv):
                    self.assertEqual(ranker.main(), 0)
                self.assertFalse(spill.exists())
                self.assertEqual((unrelated / 'keep').read_text(), 'retained')
                manifests.append((out / 'oracle_manifest.json').read_bytes())
                ranked_bytes.append((out / 'latency_shift_ranked.csv').read_bytes())
            self.assertEqual(manifests[0], manifests[1])
            self.assertEqual(ranked_bytes[0], ranked_bytes[1])
            manifest = json.loads(manifests[0])
            self.assertEqual((manifest['oracle'], manifest['oracle_version'], manifest['slip'],
                              manifest['fee_rate_counts'], manifest['fill_window_secs'], manifest['maker_share_cap'],
                              manifest['min_active_days']),
                             ('first-entry-taker-print', 10, .005, {'0.070': 20}, 120., .5, 10))
            self.assertEqual(manifest['versions']['ranker'], 10)
            # Captured from the unmodified d734123 scripts on these shifted inputs.
            self.assertEqual(manifest['outputs']['latency_shift_ranked_sha256'],
                             '5981125054739e0c5137d0a08f70b82c95c4aeda3ae14d251af12482d836fabc')
            self.assertEqual(manifest['outputs']['oracle_outcomes_sha256'],
                             '97b2e0be6fa2e0a21b2d531cb5e281354bda851b102317e5b0c3e037b441e229')
            oracle9_manifest = {**manifest, 'oracle_version': 9, 'versions': {**manifest['versions'], 'ranker': 9}}
            rendered = json.dumps(oracle9_manifest, sort_keys=True, separators=(',', ':')) + '\n'
            self.assertEqual(hashlib.sha256(rendered.encode()).hexdigest(),
                             '854faa6692de7567c15f77ce704cdc694a1c482adb24c870cd45cb039d09cb5e')
            self.assertNotIn('fee_rate', manifest)
            scope_bytes = Path(scope).read_bytes()
            self.assertEqual(manifest['inputs']['market_scope_sha256'], hashlib.sha256(scope_bytes).hexdigest())
            self.assertEqual(manifest['market_scope'], {key: json.loads(scope_bytes)[key] for key in
                             ('recurrence', 'count', 'digest', 'end_date_min_unix', 'completed_at_unix')})
            for key in ('fidelity_minutes','parser_version','lookup','min_coverage','min_active_months','min_avg_per_month'):
                self.assertNotIn(key, manifest)
            self.assertNotIn('oracle_parser', manifest['versions'])
            self.assertNotIn('oracle_targets_sha256', manifest['inputs'])
            for filename, key in (('latency_shift_ranked.csv','latency_shift_ranked_sha256'),
                                  ('oracle_outcomes.csv','oracle_outcomes_sha256')):
                self.assertEqual(manifest['outputs'][key], hashlib.sha256((out / filename).read_bytes()).hexdigest())
            self.assertEqual(manifest['price_band']['maximum_exclusive'], .65)
            self.assertEqual(manifest['scheduled_horizon']['maximum_secs_exclusive'], 86400)

            def rows_at(path):
                with path.open(newline='') as file:
                    return list(csv.DictReader(file))

            original_scores = rows_at(out / 'latency_shift_ranked.csv')
            original_outcomes = rows_at(out / 'oracle_outcomes.csv')
            write_positions(reversed(physical_order))
            Path(scope).write_text(json.dumps(json.loads(scope_bytes), sort_keys=True))
            with (mock.patch.dict(os.environ, {'PE_RANKER_PARQUET_DIR': str(parquet)}),
                  mock.patch.object(sys, 'argv', argv)):
                self.assertEqual(ranker.main(), 0)
            reordered = json.loads((out / 'oracle_manifest.json').read_bytes())
            for key, path in (('positions_csv_sha256', positions), ('market_scope_sha256', Path(scope))):
                self.assertEqual(reordered['inputs'][key], hashlib.sha256(path.read_bytes()).hexdigest())
                self.assertNotEqual(reordered['inputs'][key], manifest['inputs'][key])
            new_scores = rows_at(out / 'latency_shift_ranked.csv')
            self.assertEqual(sorted(new_scores, key=lambda row: row['wallet']),
                             sorted(original_scores, key=lambda row: row['wallet']))
            identity = lambda row: (row['wallet'], row['market_id'], row['outcome_id'])
            self.assertEqual(sorted(rows_at(out / 'oracle_outcomes.csv'), key=identity),
                             sorted(original_outcomes, key=identity))
            tied_wallets = [row[0] for row in tied]
            self.assertEqual([row['wallet'] for row in original_scores if row['wallet'] in tied_wallets],
                             tied_wallets)
            self.assertEqual([row['wallet'] for row in new_scores if row['wallet'] in tied_wallets],
                             tied_wallets[::-1])
            # A damaged certified export fails before writing another result.
            with (parquet / 'projection.parquet').open('ab') as file:
                file.write(b'changed')
            with mock.patch.dict(os.environ, {'PE_RANKER_PARQUET_DIR': str(parquet)}), mock.patch.object(sys, 'argv', argv), \
                    self.assertRaisesRegex(RuntimeError, 'Parquet hash mismatch'):
                ranker.main()
            self.assertFalse((out / 'pass2-spill').exists())


class Horizon(unittest.TestCase):
    def test_non_positive_shift_or_window_is_refused(self):
        # A zero shift would let a wallet's own first entry be its copy print.
        for flag in ('--latency-shift-secs', '--fill-window-secs'):
            argv = ['latency_shift_rerank.py', '--ranked-csv', 'unused.csv', '--positions-csv', 'unused.csv',
                    '--market-scope', 'unused.json', flag, '0']
            with self.subTest(flag=flag), mock.patch.object(sys, 'argv', argv):
                self.assertEqual(ranker.main(), 1)

    def test_day_markers_floor_and_exclusive_ceiling(self):
        a = SimpleNamespace(min_ttr_secs=60, ttr_max_secs=86400, latency_shift_secs=2)
        for marker in ('2026-04-17T00:00:00+00:00', '2026-04-17T12:00:00+00:00',
                       '2026-04-17T23:00:00+05:00'):
            epoch = int(datetime.fromisoformat(marker).timestamp())
            day_end = (epoch // 86400 + 1) * 86400
            for remaining, expected in ((59, False), (60, True), (86399, True), (86400, False)):
                entry = day_end - remaining - 2
                with self.subTest(marker=marker, remaining=remaining):
                    self.assertEqual(ranker.in_horizon(entry, epoch - entry, a), expected)

    def test_zero_bounds_and_overflow_fail_closed(self):
        a = SimpleNamespace(min_ttr_secs=0, ttr_max_secs=0, latency_shift_secs=2)
        self.assertTrue(ranker.in_horizon(DAY + 86400, -86400, a))
        self.assertTrue(ranker.in_horizon(DAY - 86400, 86400, a))
        self.assertFalse(ranker.in_horizon(2**63 - 1, 0, a))
        self.assertFalse(ranker.in_horizon(0, 2**63, a))
        a.latency_shift_secs = 0
        self.assertFalse(ranker.in_horizon(-2**63, 2**63 - 1, a))


if __name__ == '__main__':
    unittest.main()
