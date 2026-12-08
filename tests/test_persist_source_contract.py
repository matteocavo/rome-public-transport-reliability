"""Offline tests for the Persist admission contract published by notebook 08 (RMI #93)."""
import ast
import json
import uuid
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / 'notebooks/08_current_scoring_dataset.py'
BATCH = '0b04bfef-13e2-4a61-abd2-ef838809c06c'


NAMES = {'build_persist_source_contract', 'publish_persist_source', 'PERSIST_SOURCE_STAGES'}


def load_scope():
    tree = ast.parse(NOTEBOOK.read_text(encoding='utf-8'))
    nodes = [n for n in tree.body
             if (isinstance(n, ast.FunctionDef) and n.name in NAMES)
             or (isinstance(n, ast.Assign) and any(getattr(t, 'id', None) in NAMES for t in n.targets))]
    scope = {'uuid': uuid, 'json': json}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), str(NOTEBOOK), 'exec'), scope)
    return scope


SCOPE = load_scope()
build = SCOPE['build_persist_source_contract']
publish = SCOPE['publish_persist_source']
VALID = dict(selected_feed_timestamp=1796694588, scoring_batch_id=BATCH, source_silver_version=348,
             output_table_version=91, rows=2330, prepared_at_epoch=1796701057)


class PersistSourceContractTest(unittest.TestCase):
    def test_valid_contract_has_fixed_schema(self):
        self.assertEqual(build(**VALID), {'schema_version': 1, **VALID})

    def test_feed_equal_to_preparation_time_is_allowed(self):
        build(**{**VALID, 'prepared_at_epoch': VALID['selected_feed_timestamp']})

    def test_feed_after_preparation_time_is_rejected(self):
        with self.assertRaises(ValueError):
            build(**{**VALID, 'prepared_at_epoch': VALID['selected_feed_timestamp'] - 1})

    def test_invalid_numeric_fields_are_rejected(self):
        for field in ('selected_feed_timestamp', 'source_silver_version', 'output_table_version', 'rows',
                      'prepared_at_epoch'):
            for bad in (None, -1, 1.5, '1', True):
                with self.subTest(field=field, bad=bad), self.assertRaises(ValueError):
                    build(**{**VALID, field: bad})

    def test_empty_snapshot_is_rejected(self):
        with self.assertRaises(ValueError):
            build(**{**VALID, 'rows': 0})

    def test_batch_id_must_be_canonical_uuid(self):
        for bad in ('', 'x', BATCH.upper(), BATCH.replace('-', ''), None):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                build(**{**VALID, 'scoring_batch_id': bad})

    def test_contract_published_only_after_original_write_and_read_back(self):
        text = NOTEBOOK.read_text(encoding='utf-8')
        publish_call = text.index('persist_source_result = publish_persist_source(')
        self.assertLess(text.index('.saveAsTable(OUTPUT_TABLE)'), publish_call)
        self.assertLess(text.index('validate_scoring_rows(saved)'), publish_call)
        self.assertLess(text.index('read-back row count mismatch'), publish_call)
        self.assertEqual(text.count('dbutils.jobs.taskValues.set('), 1)

    def test_no_new_blocking_freshness_gate_in_08(self):
        # Observational only: 08 must keep refreshing staging for Gold even when the feed is old.
        text = NOTEBOOK.read_text(encoding='utf-8')
        self.assertNotIn('7200', text)
        self.assertNotIn('feed_age_seconds >', text)


class FakeTable:
    def __init__(self, versions=(91, 91), stats=None, set_error=None):
        self.versions, self.published = list(versions), []
        self.stats = stats or dict(min_feed=FEED, max_feed=FEED, batches=1, batch=BATCH, rows=ROWS)
        self.set_error, self.stats_versions = set_error, []

    def latest_version(self):
        value = self.versions.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    def stats_at_version(self, version):
        self.stats_versions.append(version)
        if isinstance(self.stats, Exception):
            raise self.stats
        return self.stats

    def set_task_value(self, value):
        if self.set_error:
            raise self.set_error
        self.published.append(value)


FEED, ROWS = VALID['selected_feed_timestamp'], VALID['rows']


def run_publish(table, **overrides):
    kwargs = dict(selected_feed_timestamp=FEED, scoring_batch_id=BATCH, source_silver_version=348,
                  row_count=ROWS, prepared_at_epoch=VALID['prepared_at_epoch'])
    kwargs.update(overrides)
    return publish(table.latest_version, table.stats_at_version, table.set_task_value, **kwargs)


class PublishPersistSourceTest(unittest.TestCase):
    def test_publishes_contract_describing_the_validated_delta_version(self):
        table = FakeTable()
        result = run_publish(table)
        self.assertTrue(result['persist_source_published'])
        self.assertEqual(table.stats_versions, [91])
        self.assertEqual(json.loads(table.published[0]), {'schema_version': 1, **VALID})

    def assert_not_published(self, table, stage, **overrides):
        result = run_publish(table, **overrides)
        self.assertEqual(result['persist_source_published'], False)
        self.assertEqual(result['stage'], stage)
        self.assertEqual(table.published, [])
        self.assertEqual(set(result), {'persist_source_published', 'stage', 'error_type'})
        return result

    def test_version_read_failure_is_isolated_and_publishes_nothing(self):
        result = self.assert_not_published(FakeTable(versions=[RuntimeError('SECRET detail')]),
                                           'output_version')
        self.assertEqual(result['error_type'], 'RuntimeError')
        self.assertNotIn('SECRET', json.dumps(result))

    def test_invalid_version_is_rejected(self):
        for bad in (None, -1, '91', 1.0):
            with self.subTest(bad=bad):
                self.assert_not_published(FakeTable(versions=[bad, bad]), 'output_version')

    def test_stats_mismatch_on_any_field_publishes_nothing(self):
        base = dict(min_feed=FEED, max_feed=FEED, batches=1, batch=BATCH, rows=ROWS)
        for field, bad in (('min_feed', FEED - 1), ('max_feed', FEED + 1), ('batches', 2),
                           ('batch', '00000000-0000-0000-0000-000000000000'), ('rows', ROWS - 1)):
            with self.subTest(field=field):
                self.assert_not_published(FakeTable(stats={**base, field: bad}), 'version_coherence')

    def test_stats_read_failure_publishes_nothing(self):
        self.assert_not_published(FakeTable(stats=OSError('x')), 'version_coherence')

    def test_invalid_contract_values_publish_nothing(self):
        self.assert_not_published(FakeTable(), 'contract', prepared_at_epoch=FEED - 1)

    def test_table_changed_after_validation_publishes_nothing(self):
        self.assert_not_published(FakeTable(versions=[91, 92]), 'latest_version_recheck')

    def test_task_value_write_failure_is_isolated(self):
        self.assert_not_published(FakeTable(set_error=RuntimeError('boom')), 'publish')

    def test_publication_never_raises(self):
        # Gold must refresh even if the contract cannot be published.
        for table in (FakeTable(versions=[ValueError('x')]), FakeTable(stats={'unexpected': 1}),
                      FakeTable(stats=TypeError('x')), FakeTable(set_error=OSError('x'))):
            with self.subTest(table=table):
                self.assertFalse(run_publish(table)['persist_source_published'])


if __name__ == '__main__':
    unittest.main()
