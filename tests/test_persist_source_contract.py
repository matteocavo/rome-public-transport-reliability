"""Offline tests for the Persist admission contract published by notebook 08 (RMI #93)."""
import ast
import json
import uuid
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]
NOTEBOOK = ROOT / 'notebooks/08_current_scoring_dataset.py'
BATCH = '0b04bfef-13e2-4a61-abd2-ef838809c06c'


NAMES = {'build_persist_source_contract', 'publish_persist_source', 'PERSIST_SOURCE_STAGES',
         'UNPUBLISHED_MARKER', 'WRITE_OPERATION', 'CONTENT_PRESERVING_OPERATIONS',
         'MAX_COMMITS_AFTER_WRITE', 'written_version_from_history'}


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


MARKER = json.dumps({'status': 'unpublished'})
PREVIOUS = json.dumps({'schema_version': 1, 'selected_feed_timestamp': 1, 'previous': True})


WRITE = 'CREATE OR REPLACE TABLE AS SELECT'
MARKER = json.dumps({'status': 'unpublished'})
PREVIOUS = json.dumps({'schema_version': 1, 'selected_feed_timestamp': 1, 'previous': True})
written_version = SCOPE['written_version_from_history']


def history(*commits):
    """DESCRIBE HISTORY rows, newest first: history((92, 'OPTIMIZE'), (91, WRITE), (90, 'OPTIMIZE'))."""
    return [{'version': v, 'operation': op} for v, op in commits]


BASE = history((91, WRITE), (90, 'OPTIMIZE'))


class FakeTable:
    """`published` holds the task value history; the last item is what task 14 would read."""

    def __init__(self, histories=(BASE, BASE), stats=None, set_error=None, previous=None):
        self.histories = list(histories)
        self.published = [previous] if previous else []
        self.stats = stats or dict(min_feed=FEED, max_feed=FEED, batches=1, batch=BATCH, rows=ROWS)
        self.set_error, self.stats_versions, self.set_calls, self.history_reads = set_error, [], 0, 0

    def read_history(self):
        self.history_reads += 1
        value = self.histories.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    def stats_at_version(self, version):
        self.stats_versions.append(version)
        if isinstance(self.stats, Exception):
            raise self.stats
        return self.stats

    def set_task_value(self, value):
        self.set_calls += 1
        error = self.set_error(self.set_calls) if callable(self.set_error) else self.set_error
        if error:
            raise error
        self.published.append(value)


FEED, ROWS = VALID['selected_feed_timestamp'], VALID['rows']


def run_publish(table, **overrides):
    kwargs = dict(selected_feed_timestamp=FEED, scoring_batch_id=BATCH, source_silver_version=348,
                  row_count=ROWS, prepared_at_epoch=VALID['prepared_at_epoch'])
    kwargs.update(overrides)
    return publish(table.read_history, table.stats_at_version, table.set_task_value, **kwargs)


class WrittenVersionFromHistoryTest(unittest.TestCase):
    def test_write_is_the_latest_commit(self):
        self.assertEqual(written_version(history((91, WRITE), (90, 'OPTIMIZE'))), 91)

    def test_optimize_commits_after_the_write_are_accepted(self):
        self.assertEqual(written_version(history((92, 'OPTIMIZE'), (91, WRITE))), 91)
        self.assertEqual(written_version(history((93, 'OPTIMIZE'), (92, 'OPTIMIZE'), (91, WRITE))), 91)

    def test_write_then_optimize_after_another_write_resolves_to_the_newest_write(self):
        # WRITE -> WRITE -> OPTIMIZE: the newest write is returned; publish then rejects it because
        # it is not the validated version or its stats do not match this batch.
        rows = history((93, 'OPTIMIZE'), (92, WRITE), (91, WRITE))
        self.assertEqual(written_version(rows), 92)

    def test_unknown_or_data_changing_operations_fail(self):
        for op in ('WRITE', 'MERGE', 'DELETE', 'UPDATE', 'RESTORE', 'VACUUM START', 'SET TBLPROPERTIES',
                   'optimize', ''):
            with self.subTest(op=op), self.assertRaises(ValueError):
                written_version(history((92, op), (91, WRITE)))

    def test_mixed_commits_after_the_write_fail(self):
        for rows in (history((93, 'OPTIMIZE'), (92, 'MERGE'), (91, WRITE)),
                     history((93, 'DELETE'), (92, 'OPTIMIZE'), (91, WRITE))):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                written_version(rows)

    def test_incomplete_or_malformed_history_fails(self):
        cases = ([], None, history((92, 'OPTIMIZE'), (90, WRITE)),  # gap
                 history((93, 'OPTIMIZE'), (92, 'OPTIMIZE')),         # write outside the window
                 [{'version': '91', 'operation': WRITE}], [{'version': 91}],
                 [{'version': -1, 'operation': WRITE}], history((91, WRITE), (91, WRITE)))
        for rows in cases:
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                written_version(rows)

    def test_window_is_bounded(self):
        limit = SCOPE['MAX_COMMITS_AFTER_WRITE']
        within = history(*[(100 + i, 'OPTIMIZE') for i in range(limit, 0, -1)], (100, WRITE))
        self.assertEqual(written_version(within), 100)
        beyond = history(*[(100 + i, 'OPTIMIZE') for i in range(limit + 1, 0, -1)], (100, WRITE))
        with self.assertRaises(ValueError):
            written_version(beyond)

    def test_only_optimize_is_content_preserving(self):
        self.assertEqual(SCOPE['CONTENT_PRESERVING_OPERATIONS'], frozenset({'OPTIMIZE'}))
        self.assertEqual(SCOPE['WRITE_OPERATION'], WRITE)


class PublishPersistSourceTest(unittest.TestCase):
    def test_publishes_contract_describing_the_validated_delta_version(self):
        table = FakeTable()
        result = run_publish(table)
        self.assertTrue(result['persist_source_published'])
        self.assertEqual(table.stats_versions, [91])
        self.assertEqual(table.published[0], MARKER)  # marker first, then the contract
        self.assertEqual(json.loads(table.published[-1]), {'schema_version': 1, **VALID})
        self.assertEqual(len(table.published), 2)
        self.assertEqual(table.history_reads, 2)  # bounded: exactly two reads, no retry loop

    def assert_not_published(self, table, stage, **overrides):
        result = run_publish(table, **overrides)
        self.assertEqual(result['persist_source_published'], False)
        self.assertEqual(result['stage'], stage)
        self.assertEqual(result['marker_written'], True)
        self.assertEqual(table.published[-1], MARKER)  # task 14 reads the marker, never a contract
        self.assertEqual(set(result),
                         {'persist_source_published', 'stage', 'error_type', 'marker_written'})
        return result

    # --- race with automatic OPTIMIZE (cycle 972758723083796, 2026-12-08 15:31 UTC) -------------

    def test_optimize_between_validation_and_recheck_is_accepted(self):
        table = FakeTable(histories=[BASE, history((92, 'OPTIMIZE'), (91, WRITE))])
        result = run_publish(table)
        self.assertTrue(result['persist_source_published'])
        self.assertEqual(json.loads(table.published[-1])['output_table_version'], 91)

    def test_optimize_before_the_first_read_still_validates_the_write_version(self):
        after = history((92, 'OPTIMIZE'), (91, WRITE))
        table = FakeTable(histories=[after, history((93, 'OPTIMIZE'), (92, 'OPTIMIZE'), (91, WRITE))])
        self.assertTrue(run_publish(table)['persist_source_published'])
        self.assertEqual(table.stats_versions, [91])

    def test_new_write_after_validation_is_rejected_even_if_followed_by_optimize(self):
        table = FakeTable(histories=[BASE, history((93, 'OPTIMIZE'), (92, WRITE), (91, WRITE))])
        self.assert_not_published(table, 'post_validation_history')

    def test_mixed_operations_after_validation_are_rejected(self):
        for rows in (history((93, 'OPTIMIZE'), (92, 'MERGE'), (91, WRITE)),
                     history((92, 'SET TBLPROPERTIES'), (91, WRITE))):
            with self.subTest(rows=rows):
                self.assert_not_published(FakeTable(histories=[BASE, rows]),
                                          'post_validation_history')

    def test_incomplete_history_at_recheck_is_rejected(self):
        self.assert_not_published(FakeTable(histories=[BASE, history((93, 'OPTIMIZE'), (91, WRITE))]),
                                  'post_validation_history')

    def test_history_read_failure_is_isolated_and_publishes_nothing(self):
        result = self.assert_not_published(FakeTable(histories=[RuntimeError('SECRET detail')]),
                                           'history')
        self.assertEqual(result['error_type'], 'RuntimeError')
        self.assertNotIn('SECRET', json.dumps(result))

    def test_recheck_read_failure_publishes_nothing(self):
        self.assert_not_published(FakeTable(histories=[BASE, OSError('x')]), 'post_validation_history')

    def test_first_history_without_a_valid_write_publishes_nothing(self):
        for rows in ([], history((92, 'MERGE'), (91, WRITE)), history((92, 'OPTIMIZE'))):
            with self.subTest(rows=rows):
                self.assert_not_published(FakeTable(histories=[rows, BASE]), 'history')

    # --- coherence and isolation (unchanged behaviour) -------------------------------------------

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

    def test_final_publication_failure_leaves_the_marker(self):
        table = FakeTable(set_error=lambda n: RuntimeError('boom') if n == 2 else None)
        self.assert_not_published(table, 'publish')

    def test_publication_never_raises(self):
        # Gold must refresh even if the contract cannot be published.
        for table in (FakeTable(histories=[ValueError('x')]), FakeTable(stats={'unexpected': 1}),
                      FakeTable(stats=TypeError('x')), FakeTable(set_error=OSError('x')),
                      FakeTable(set_error=lambda n: OSError('x') if n == 2 else None),
                      FakeTable(histories=[None, None])):
            with self.subTest(table=table):
                self.assertFalse(run_publish(table)['persist_source_published'])

    # --- earlier contract of the same run (retry/repair) must not stay readable ----------------

    def test_previous_contract_then_validation_failure_leaves_marker_not_previous(self):
        table = FakeTable(previous=PREVIOUS,
                          stats=dict(min_feed=FEED - 1, max_feed=FEED, batches=1, batch=BATCH,
                                     rows=ROWS))
        self.assert_not_published(table, 'version_coherence')
        self.assertEqual(table.published, [PREVIOUS, MARKER])

    def test_previous_contract_then_final_publication_failure_leaves_marker(self):
        table = FakeTable(previous=PREVIOUS,
                          set_error=lambda n: RuntimeError('x') if n == 2 else None)
        self.assert_not_published(table, 'publish')
        self.assertEqual(table.published, [PREVIOUS, MARKER])

    def test_marker_write_failure_stops_publication_with_distinct_diagnostic(self):
        table = FakeTable(previous=PREVIOUS, set_error=RuntimeError('SECRET'))
        result = run_publish(table)
        self.assertEqual(result, {'persist_source_published': False, 'stage': 'marker',
                                  'error_type': 'RuntimeError', 'marker_written': False})
        self.assertEqual(table.set_calls, 1)          # nothing else attempted
        self.assertEqual(table.history_reads, 0)      # no further work after the failed marker
        self.assertEqual(table.published, [PREVIOUS])  # residual risk: documented, not removed

    def test_previous_contract_then_success_replaces_it(self):
        table = FakeTable(previous=PREVIOUS)
        self.assertTrue(run_publish(table)['persist_source_published'])
        self.assertEqual(json.loads(table.published[-1]), {'schema_version': 1, **VALID})

    def test_marker_matches_the_value_task_14_recognises(self):
        self.assertEqual(SCOPE['UNPUBLISHED_MARKER'], {'status': 'unpublished'})


if __name__ == '__main__':
    unittest.main()
