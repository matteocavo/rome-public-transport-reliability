"""Offline regressions against extracted production definitions; no Spark or cloud."""
import ast
import copy
import hashlib
import itertools
import json
from pathlib import Path
import unittest

from tests.test_silver06_recovery import production_scope, TREE, SOURCE

ROOT = Path(__file__).resolve().parents[1]
INVENTORY = json.loads((ROOT / 'tests/fixtures/silver06_reviewed_114/key_inventory.json').read_text())
# Independent fixed content profile from the reviewed Bronze evidence; no payload export.
FIELDS = ('feed_timestamp', 'entity_id', 'trip_id', 'stop_sequence', 'stop_id')
ROWS = [dict(zip(FIELDS, key), route_id='314', vehicle_id='A532',
             direction_id='0', start_time='')
        for entry in INVENTORY['snapshots'].values() for key in entry['keys']]


def scope():
    result = production_scope()
    helper = [n for n in TREE.body if isinstance(n, ast.FunctionDef)
              and n.name == 'validate_reviewed_snapshot_slice']
    if helper:
        exec(compile(ast.Module(body=helper, type_ignores=[]), '<production>', 'exec'), result)
    return result


def observation(row):
    return dict(row, _service_date_raw='', service_date=None)


class ReviewedSnapshots(unittest.TestCase):
    def setUp(self):
        self.s = scope()
        self.registry = self.s['REVIEWED_SERVICE_DATE_EXCEPTIONS']

    def test_exact_114_evidence_rows_match(self):
        expr = self.s['reviewed_service_date_exception_expr'](self.registry)
        self.assertEqual(len(ROWS), 114)
        self.assertTrue(all(expr.fn(observation(r)) is True for r in ROWS))

    def test_new_fingerprints_are_exact_and_old_is_unchanged(self):
        self.assertEqual(self.registry[1794498556]['sha256'],
                         'f1e98d9ab7629000f335e0d341c3e4b018bfbe46ba92af06aece03f97ea73867')
        for ts, inv in INVENTORY['snapshots'].items():
            entry = self.registry[int(ts)]
            self.assertEqual(entry['sha256'], inv['sha256'])
            self.assertEqual(sorted(self.s['reviewed_exception_keys'](int(ts), entry)),
                             [tuple(k) for k in inv['keys']])
        self.s['validate_reviewed_service_date_registry'](self.registry)
        combined = sorted(tuple(row[field] for field in FIELDS) for row in ROWS)
        fingerprint = hashlib.sha256(
            '\n'.join('|'.join(key) for key in combined).encode('utf-8')).hexdigest()
        self.assertEqual(fingerprint, INVENTORY['combined_sha256'])
        self.assertEqual(fingerprint,
                         '46c4b152ea33cdafbb2928f8f87c218e6381a19a6cdadadd83cf6532053ef075')

    def test_all_combinations_of_whole_snapshots_are_valid(self):
        validate = self.s['validate_reviewed_snapshot_slice']
        snapshots = sorted(self.registry)
        for n in range(len(snapshots) + 1):
            for selection in itertools.combinations(snapshots, n):
                keys = [k for ts in selection for k in self.s['reviewed_exception_keys'](ts, self.registry[ts])]
                with self.subTest(selection=selection):
                    validate(keys, self.registry)

    def test_each_partial_snapshot_rejected_even_with_other_complete_groups(self):
        validate = self.s['validate_reviewed_snapshot_slice']
        for ts, entry in self.registry.items():
            complete = self.s['reviewed_exception_keys'](ts, entry)
            other = [k for t, e in self.registry.items() if t != ts
                     for k in self.s['reviewed_exception_keys'](t, e)]
            for keys in [complete[:-1], other + complete[:-1]]:
                with self.subTest(snapshot=ts), self.assertRaises(ValueError):
                    validate(keys, self.registry)

    def test_foreign_duplicate_or_substituted_identity_rejected(self):
        validate = self.s['validate_reviewed_snapshot_slice']
        ts = 1796089770
        keys = self.s['reviewed_exception_keys'](ts, self.registry[ts])
        wrong = list(keys)
        wrong[0] = wrong[0][:-1] + ('FOREIGN_STOP',)
        for values in [keys + [keys[0]], [('foreign',) * 5], wrong]:
            with self.subTest(values=values[:1]), self.assertRaises(ValueError):
                validate(values, self.registry)

    def test_profile_changes_never_match_new_exceptions(self):
        expr = self.s['reviewed_service_date_exception_expr'](self.registry)
        for ts in ('1796089770', '1796090991'):
            row = observation(next(r for r in ROWS if r['feed_timestamp'] == ts))
            for field, value in [('route_id', ''), ('vehicle_id', 'OTHER'),
                                 ('direction_id', '1'), ('trip_id', 'OTHER'),
                                 ('entity_id', 'OTHER'), ('start_time', '01:00:00'),
                                 ('_service_date_raw', ' '), ('service_date', '2026-12-01')]:
                with self.subTest(snapshot=ts, field=field):
                    self.assertIs(expr.fn(dict(row, **{field: value})), False)
            for field in ('route_id', 'start_time', '_service_date_raw', 'entity_id'):
                self.assertIs(expr.fn(dict(row, **{field: None})), False)

    def test_registry_profile_is_mandatory_and_typed(self):
        for value in (None, 314):
            r = copy.deepcopy(self.registry)
            r[1794498556]['route_id'] = value
            with self.assertRaises(ValueError):
                self.s['validate_reviewed_service_date_registry'](r)

    def test_gate_and_conservation_after_review(self):
        self.assertEqual(self.s['MAX_INVALID_SERVICE_DATE_RATE'], .001)
        self.s['validate_service_date_quality'](101520289, 2, 0, 0)
        self.s['validate_service_date_conservation'](26040, 25926, 114, 0)
        self.s['validate_service_date_conservation'](104347887, 104347739, 146, 2)
        with self.assertRaises(ValueError):
            self.s['validate_service_date_quality'](104347887, 116, 0, 1)

    def test_slice_guard_is_before_all_writes_and_old_global_assumption_removed(self):
        call = 'validate_reviewed_snapshot_slice(quarantine_keys, REVIEWED_SERVICE_DATE_EXCEPTIONS)'
        self.assertIn(call, SOURCE)
        self.assertNotIn('reviewed_count not in (0, _registry_rows)', SOURCE)
        self.assertLess(SOURCE.index(call), SOURCE.index('if not ALLOW_SILVER_OVERWRITE:'))
        self.assertIn('if quarantine_count != reviewed_count + date_metrics["invalid"]:', SOURCE)


INVENTORY_24 = json.loads((ROOT / 'tests/fixtures/silver06_reviewed_24/key_inventory.json').read_text())
SNAPSHOT_24 = 1797472176
SHA_24 = '62b01f2a1da81da978cdea49730073565de909d0156432443dac16628dba80fc'
ROWS_24 = [dict(zip(FIELDS, key), route_id='314', vehicle_id='A518',
                direction_id='1', start_time='')
           for key in INVENTORY_24['snapshots'][str(SNAPSHOT_24)]['keys']]


class ReviewedSnapshot1797472176(unittest.TestCase):
    def setUp(self):
        self.s = scope()
        self.registry = self.s['REVIEWED_SERVICE_DATE_EXCEPTIONS']
        self.keys = self.s['reviewed_exception_keys'](SNAPSHOT_24, self.registry[SNAPSHOT_24])
        self.expr = self.s['reviewed_service_date_exception_expr'](self.registry)

    def test_registry_matches_reviewed_evidence_exactly(self):
        inventory = INVENTORY_24['snapshots'][str(SNAPSHOT_24)]
        self.assertEqual((self.registry[SNAPSHOT_24]['n'], inventory['n'], len(self.keys)), (24, 24, 24))
        self.assertEqual(self.registry[SNAPSHOT_24]['sha256'], SHA_24)
        self.assertEqual(inventory['sha256'], SHA_24)
        self.assertEqual(sorted(self.keys), [tuple(k) for k in inventory['keys']])
        self.assertTrue(all(self.expr.fn(observation(r)) is True for r in ROWS_24))

    def test_only_the_four_reviewed_snapshots_are_registered(self):
        self.assertEqual(sorted(self.registry), [1794498556, 1796089770, 1796090991, SNAPSHOT_24])
        self.assertEqual(sum(entry['n'] for entry in self.registry.values()), 170)

    def test_changed_keys_count_or_fingerprint_block_the_registry(self):
        stops = self.registry[SNAPSHOT_24]['stop_keys']
        for changes in [dict(n=23), dict(n=25), dict(sha256='0' * 64),
                        dict(stop_keys=stops[:-1]),
                        dict(stop_keys=stops + [('60', 'EXTRA')]),
                        dict(stop_keys=stops[:-1] + [('60', 'EXTRA')]),
                        dict(stop_keys=stops + [('60', 'EXTRA')], n=25),
                        dict(entity_id='83'), dict(trip_id='10314127')]:
            registry = copy.deepcopy(self.registry)
            registry[SNAPSHOT_24].update(changes)
            with self.subTest(changes=sorted(changes)), self.assertRaises(ValueError):
                self.s['reviewed_service_date_exception_expr'](registry)

    def test_other_identities_and_profiles_stay_unreviewed(self):
        row = observation(ROWS_24[0])
        for field, value in [('feed_timestamp', '1797472177'), ('entity_id', '83'),
                             ('trip_id', '10314127'), ('stop_sequence', '60'),
                             ('stop_id', 'OTHER'), ('route_id', ''), ('vehicle_id', 'A532'),
                             ('direction_id', '0'), ('start_time', '01:00:00'),
                             ('_service_date_raw', None), ('_service_date_raw', ' '),
                             ('service_date', '2026-12-17')]:
            with self.subTest(field=field, value=value):
                self.assertIs(self.expr.fn(dict(row, **{field: value})), False)
        below_budget = dict(row, feed_timestamp='1797490164', entity_id='1411',
                            trip_id='100737495LA66905', stop_sequence='14', stop_id='31009',
                            route_id='', vehicle_id='7821', direction_id='0')
        self.assertIs(self.expr.fn(below_budget), False)

    def test_partial_or_substituted_snapshot_slice_blocks(self):
        validate = self.s['validate_reviewed_snapshot_slice']
        validate(self.keys, self.registry)
        for keys in [self.keys[:-1], self.keys + [self.keys[0]],
                     self.keys[:-1] + [self.keys[-1][:-1] + ('OTHER',)]]:
            with self.assertRaises(ValueError):
                validate(keys, self.registry)

    def test_threshold_is_unchanged_and_would_still_block_unreviewed_rows(self):
        self.assertEqual(self.s['MAX_INVALID_SERVICE_DATE_RATE'], .001)
        with self.assertRaises(ValueError):
            self.s['validate_service_date_quality'](121426364, 29, 0, 24 / 2437)
        self.s['validate_service_date_quality'](121426364, 5, 0, 1 / 28881)


if __name__ == '__main__':
    unittest.main()
