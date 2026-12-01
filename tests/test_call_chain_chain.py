"""Full open-chain timed regression for call_chain.

Covers the specification's beats:

* the original single-call entry ``P`` still selects open-local and freezes;
* announcement publishes possible ``(type, namespace)`` handles before any
  receipt, and registry availability decides the commitment;
* the numeric authorization completes with the real integer ``7`` and both
  north terminals, and refuses (before the opener runs) when one terminal
  capability is gone;
* the preserve authorization issues one queryable original-code staging
  voucher; north completes with ``007``; a forged cross-namespace journal
  reply is rejected atomically; a south handle stages, waits for the legal
  south journal capability, and resumes the *same* voucher/case;
* a file-backed SQLite timeline survives close/reopen: original P and the
  completed chain stay readable and each completes exactly once, retries are
  idempotent, and a staged-but-unfinished case is never reported completed.
"""

import copy
import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from call_chain import dispatch, registry
from call_chain.dispatch import (
    ChainRefused,
    chain_counts,
    fetch_staging,
    initialize,
    inspect_case,
    invoke,
    list_cases,
    open_case,
    settle_case,
)

ROOT = Path(__file__).resolve().parents[1]
CODE_007 = {'type': 'code', 'value': '007'}


def load_handlers(name='call-chain.json'):
    return copy.deepcopy(json.loads((ROOT / 'fixtures' / name).read_text(encoding='utf-8'))['handlers'])


def connect_file(path):
    db = sqlite3.connect(str(path))
    initialize(db)
    return db


class ChainTestBase(unittest.TestCase):
    def setUp(self):
        self.handlers = load_handlers()
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        initialize(self.db)

    def open_chain(self, case_id, authorization, choose, value=None):
        return open_case(self.db, self.handlers, case_id, 'open',
                         value or CODE_007, authorization=authorization, choose=choose)

    def settle(self, case_id, deliver=None):
        return settle_case(self.db, self.handlers, case_id, deliver=deliver)

    def inspect(self, case_id):
        return inspect_case(self.db, self.handlers, case_id)

    def refusal(self, fn, code):
        with self.assertRaises(ChainRefused) as caught:
            fn()
        self.assertEqual(caught.exception.code, code, caught.exception.details)
        return caught.exception


class DeclarationAndRegistryTests(ChainTestBase):
    def test_declaration_publishes_every_possible_handle_without_receipt(self):
        announcement = registry.announce_openers(self.handlers, CODE_007)
        by_id = {item['handler']: item for item in announcement}
        self.assertEqual([item['handler'] for item in announcement],
                         ['open-local', 'open-canonical', 'open-numeric'])
        self.assertEqual(by_id['open-local']['possible'],
                         [{'type': 'local-code', 'namespace': '本地'}])
        self.assertEqual(by_id['open-canonical']['possible'],
                         [{'type': 'shared-code', 'namespace': '北'},
                          {'type': 'shared-code', 'namespace': '南'}])
        self.assertEqual(by_id['open-numeric']['possible'],
                         [{'type': 'shared-count', 'namespace': '北'}])
        # A declaration is not an execution and not a persisted receipt.
        self.assertEqual(chain_counts(self.db),
                         {'calls': 0, 'cases': 0, 'staging': 0,
                          'terminal_receipts': 0, 'completions': 0})
        # The declaration is a pure read: repeating it is identical.
        self.assertEqual(registry.announce_openers(self.handlers, CODE_007), announcement)

    def test_registry_changes_change_what_can_be_declared_and_promised(self):
        self.assertEqual(registry.preflight(
            self.handlers, registry.authorized_opener(self.handlers, CODE_007, 'numeric'))['ready'],
            True)
        canonical = registry.authorized_opener(self.handlers, CODE_007, 'preserve')
        plan = registry.preflight(self.handlers, canonical)
        self.assertFalse(plan['ready'])
        self.assertEqual(plan['missing'], [
            {'type': 'shared-code', 'namespace': '南', 'endpoint': 'journal'}])
        registry.set_enabled(self.handlers, 'journal-code-south', True)
        self.assertTrue(registry.preflight(self.handlers, canonical)['ready'])
        registry.set_enabled(self.handlers, 'journal-count', False)
        numeric = registry.authorized_opener(self.handlers, CODE_007, 'numeric')
        plan = registry.preflight(self.handlers, numeric)
        self.assertFalse(plan['ready'])
        self.assertEqual(plan['missing'], [
            {'type': 'shared-count', 'namespace': '北', 'endpoint': 'journal'}])
        # Disabling the authorized opener removes the commitment entirely.
        registry.set_enabled(self.handlers, 'open-numeric', False)
        self.refusal(lambda: registry.authorized_opener(self.handlers, CODE_007, 'numeric'),
                     'no_authorized_opener')

    def test_original_local_first_choice_cannot_fulfill_the_two_terminal_chain(self):
        original = invoke(self.db, self.handlers, 'P', 'open', CODE_007)
        self.assertEqual(original['handler'], 'open-local')
        self.assertEqual(original['output'], {'type': 'local-code', 'value': '007'})
        board = invoke(self.db, self.handlers, 'board-preview', 'board',
                       {'type': 'local-code', 'value': '007'})
        self.assertEqual(board['handler'], 'board-local')
        journal = invoke(self.db, self.handlers, 'journal-preview', 'journal',
                         {'type': 'local-code', 'value': '007'})
        self.assertEqual(journal, {'status': 'no_handler'})
        # Neither business authorization contracts open-local.
        self.assertEqual(registry.authorized_opener(
            self.handlers, CODE_007, 'numeric')['id'], 'open-numeric')
        self.assertEqual(registry.authorized_opener(
            self.handlers, CODE_007, 'preserve')['id'], 'open-canonical')
        # The legacy P exercise opened no chain case.
        self.assertEqual(chain_counts(self.db)['cases'], 0)


class CompletionSemanticsTests(ChainTestBase):
    def test_numeric_commitment_completes_with_real_integer_seven_and_both_ends(self):
        opened = self.open_chain('C-N', 'numeric', '北')
        self.assertEqual(opened['status'], 'opened')
        self.assertIsNone(opened['staging'])
        self.assertEqual(opened['handle'],
                         {'type': 'shared-count', 'namespace': '北', 'value': 7})
        self.assertIsInstance(opened['handle']['value'], int)
        self.assertNotIsInstance(opened['handle']['value'], bool)
        self.assertEqual(opened['open_result'],
                         {'handler': 'open-numeric',
                          'output': {'type': 'shared-count', 'value': 7}})
        self.assertEqual(opened['routes_at_open']['board']['handler'], 'board-count')
        self.assertEqual(opened['routes_at_open']['journal']['handler'], 'journal-count')

        completion = self.settle('C-N')
        self.assertEqual(completion['status'], 'completed')
        # The formal receipt binds the original input, the one actual handle
        # and both real terminal results.
        self.assertEqual(completion['request'],
                         {'operation': 'open', 'value': {'type': 'code', 'value': '007'}})
        self.assertEqual(completion['handle'], opened['handle'])
        self.assertEqual(completion['terminals']['board']['handler'], 'board-count')
        self.assertEqual(completion['terminals']['journal']['handler'], 'journal-count')
        self.assertEqual(completion['terminals']['board']['output'], completion['handle'])
        self.assertEqual(completion['terminals']['journal']['output'], completion['handle'])
        self.assertEqual(completion['terminals']['board']['output']['value'], 7)

        # Direct SQLite readback of the really entered integer 7.
        stored = self.db.execute(
            "SELECT json_extract(handle, '$.value'), json_extract(handle, '$.namespace'), "
            "status FROM chain_cases WHERE case_id='C-N'").fetchone()
        self.assertEqual(stored, (7, '北', 'completed'))
        self.assertEqual(chain_counts(self.db),
                         {'calls': 0, 'cases': 1, 'staging': 0,
                          'terminal_receipts': 2, 'completions': 1})
        view = self.inspect('C-N')
        self.assertTrue(view['completable_now'])
        self.assertEqual(set(view['terminal_receipts']), {'board', 'journal'})

    def test_preserve_north_keeps_007_and_voucher_remains_queryable(self):
        opened = self.open_chain('C-KN', 'preserve', '北')
        self.assertEqual(opened['status'], 'staged')
        self.assertEqual(opened['handle'],
                         {'type': 'shared-code', 'namespace': '北', 'value': '007'})
        self.assertIsInstance(opened['handle']['value'], str)
        token = opened['staging']['token']
        self.assertEqual(token, 'STG-C-KN')
        self.assertEqual(fetch_staging(self.db, token), opened['staging'])
        self.assertEqual(opened['staging']['kind'], 'original-code-staging')

        completion = self.settle('C-KN')
        self.assertEqual(completion['status'], 'completed')
        self.assertEqual(completion['handle']['value'], '007')
        self.assertEqual(completion['terminals']['board']['handler'], 'board-code')
        self.assertEqual(completion['terminals']['journal']['handler'], 'journal-code')
        for endpoint in ('board', 'journal'):
            receipt = completion['terminals'][endpoint]['output']
            self.assertEqual(receipt, {'type': 'shared-code', 'namespace': '北', 'value': '007'})

        # The staging credential outlives formal completion and stays queryable.
        self.assertEqual(fetch_staging(self.db, token)['handle'], opened['handle'])
        view = self.inspect('C-KN')
        self.assertEqual(view['staging_token'], token)
        self.assertIsNotNone(view['completion'])
        self.assertEqual(chain_counts(self.db)['staging'], 1)

    def test_forged_cross_namespace_journal_reply_is_rejected_without_partial_completion(self):
        self.open_chain('C-F', 'preserve', '北')
        south_journal = next(row for row in self.handlers if row['id'] == 'journal-code-south')
        # The forged reply is a genuinely executed legal south journal callback:
        # same type and same value, but the 南 namespace.
        forged_output = registry.handle(south_journal, '007')
        self.assertEqual(forged_output, {'type': 'shared-code', 'value': '007'})

        def forge(endpoint, selected, handle):
            if endpoint == 'journal':
                return {'type': forged_output['type'], 'namespace': '南',
                        'value': forged_output['value']}
            return dispatch._default_deliver(endpoint, selected, handle)

        error = self.refusal(lambda: self.settle('C-F', deliver=forge),
                             'terminal_namespace_mismatch')
        self.assertEqual(error.details['expected_namespace'], '北')
        self.assertEqual(error.details['actual_namespace'], '南')

        # Nothing partial may survive: no terminal receipt for either end,
        # no completion, case still open, staging voucher untouched.
        self.assertEqual(self.db.execute(
            'SELECT COUNT(*) FROM terminal_receipts WHERE case_id=?', ('C-F',)).fetchone()[0], 0)
        self.assertEqual(self.db.execute(
            'SELECT COUNT(*) FROM chain_completions WHERE case_id=?', ('C-F',)).fetchone()[0], 0)
        row = self.db.execute('SELECT status, staging_token FROM chain_cases WHERE case_id=?',
                              ('C-F',)).fetchone()
        self.assertEqual(row, ('staged', 'STG-C-F'))
        self.assertEqual(chain_counts(self.db),
                         {'calls': 0, 'cases': 1, 'staging': 1,
                          'terminal_receipts': 0, 'completions': 0})
        view = self.inspect('C-F')
        self.assertEqual(view['status'], 'staged')
        self.assertFalse(view['completed'])
        self.assertEqual(view['terminal_receipts'], {})
        self.assertIsNone(view['completion'])

    def test_terminal_reply_wrong_type_or_value_is_rejected(self):
        self.open_chain('C-T', 'numeric', '北')

        def wrong_type(endpoint, selected, handle):
            reply = dispatch._default_deliver(endpoint, selected, handle)
            if endpoint == 'board':
                reply['type'] = 'local-code'
            return reply

        self.refusal(lambda: self.settle('C-T', deliver=wrong_type), 'terminal_type_mismatch')
        self.assertEqual(chain_counts(self.db)['terminal_receipts'], 0)

        def wrong_value(endpoint, selected, handle):
            reply = dispatch._default_deliver(endpoint, selected, handle)
            if endpoint == 'journal':
                reply['value'] = 8
            return reply

        self.refusal(lambda: self.settle('C-T', deliver=wrong_value),
                     'terminal_handle_value_mismatch')
        self.assertEqual(chain_counts(self.db)['completions'], 0)

    def test_missing_terminal_blocks_before_any_terminal_execution_or_commit(self):
        self.open_chain('C-S', 'preserve', '南')
        # South board exists; south journal capability is registered disabled.
        self.assertTrue(self.handlers and any(
            h['id'] == 'board-code-south' and h['enabled'] for h in self.handlers))
        real_run = dispatch.run_handler
        executed = []

        def spy(handler, value):
            executed.append(handler['id'])
            return real_run(handler, value)

        with mock.patch.object(dispatch, 'run_handler', side_effect=spy):
            self.refusal(lambda: self.settle('C-S'), 'terminal_unavailable')
        # Both handlers are resolved before execution; the missing journal
        # means no terminal callback runs at all.
        self.assertEqual(executed, [])
        self.assertEqual(chain_counts(self.db)['terminal_receipts'], 0)
        self.assertEqual(chain_counts(self.db)['completions'], 0)


class CommitmentBoundaryTests(ChainTestBase):
    def test_numeric_route_gate_refuses_before_opener_execution(self):
        # First prove the contracted north success path works.
        self.open_chain('C-OK', 'numeric', '北')
        ok = self.settle('C-OK')
        self.assertEqual(ok['status'], 'completed')

        # Remove exactly one terminal capability of that contract.
        registry.set_enabled(self.handlers, 'journal-count', False)
        real_run = dispatch.run_handler
        executed = []

        def spy(handler, value):
            executed.append(handler['id'])
            return real_run(handler, value)

        with mock.patch.object(dispatch, 'run_handler', side_effect=spy):
            error = self.refusal(
                lambda: self.open_chain('C-BAD', 'numeric', '北'),
                'commitment_route_incomplete')
        self.assertEqual(executed, [])  # opener never invoked
        self.assertEqual(error.details['missing'], [
            {'type': 'shared-count', 'namespace': '北', 'endpoint': 'journal'}])
        # No case row and no sequence-visible side effect for the rejected open.
        self.assertNotIn('C-BAD', list_cases(self.db))
        self.assertEqual(chain_counts(self.db)['cases'], 1)
        self.assertEqual(chain_counts(self.db)['completions'], 1)

        # Current evidence restores the route; a brand-new case may proceed.
        registry.set_enabled(self.handlers, 'journal-count', True)
        new_open = self.open_chain('C-GO', 'numeric', '北')
        self.assertEqual(new_open['handle']['value'], 7)
        new_done = self.settle('C-GO')
        self.assertEqual(new_done['terminals']['journal']['handler'], 'journal-count')
        self.assertEqual(chain_counts(self.db)['completions'], 2)

    def test_preserve_south_only_stages_and_resumes_the_same_voucher(self):
        opened = self.open_chain('C-S', 'preserve', '南')
        token = opened['staging']['token']
        self.assertEqual(token, 'STG-C-S')
        self.assertEqual(opened['routes_at_open']['journal'],
                         {'ready': False, 'handler': None})
        # The staging credential is visible and queryable to the business.
        voucher = fetch_staging(self.db, token)
        self.assertEqual(voucher['handle']['namespace'], '南')
        self.assertEqual(list_cases(self.db), ['C-S'])

        # Without the south journal there can be no formal two-end completion.
        self.refusal(lambda: self.settle('C-S'), 'terminal_unavailable')
        view = self.inspect('C-S')
        self.assertEqual(view['status'], 'staged')
        self.assertFalse(view['completed'])
        self.assertFalse(view['completable_now'])
        self.assertIsNone(view['completion'])
        self.assertEqual(chain_counts(self.db),
                         {'calls': 0, 'cases': 1, 'staging': 1,
                          'terminal_receipts': 0, 'completions': 0})

        # Legally add the south journal capability.
        registry.set_enabled(self.handlers, 'journal-code-south', True)
        view = self.inspect('C-S')
        self.assertTrue(view['completable_now'])
        self.assertEqual(view['routes_now']['journal']['handler'], 'journal-code-south')
        # The opening-time snapshot still records that journal was absent then.
        self.assertEqual(view['routes_at_open']['journal'],
                         {'ready': False, 'handler': None})

        # Continue the SAME actual south handle / same voucher.
        completion = self.settle('C-S')
        self.assertEqual(completion['handle'],
                         {'type': 'shared-code', 'namespace': '南', 'value': '007'})
        self.assertEqual(completion['terminals']['board']['handler'], 'board-code-south')
        self.assertEqual(completion['terminals']['journal']['handler'], 'journal-code-south')
        self.assertEqual(completion['staging']['token'], token)

        # Re-opening the same case id returns the original staging view and must
        # not run the opener a second time or mint a replacement case/voucher.
        real_run = dispatch.run_handler
        executed = []
        with mock.patch.object(dispatch, 'run_handler',
                               side_effect=lambda h, v: (executed.append(h['id']) or real_run(h, v))):
            again = open_case(self.db, self.handlers, 'C-S', 'open', CODE_007,
                              authorization='preserve', choose='南')
        self.assertEqual(executed, [])
        self.assertEqual(again['staging']['token'], token)
        self.assertEqual(list_cases(self.db), ['C-S'])
        self.assertEqual(chain_counts(self.db)['staging'], 1)
        # The original staging credential is still queryable after completion.
        self.assertEqual(fetch_staging(self.db, token)['case_id'], 'C-S')
        # Settling a completed case replays the frozen receipt, no new rows.
        replay = self.settle('C-S')
        self.assertTrue(replay['replayed'])
        self.assertEqual(chain_counts(self.db)['terminal_receipts'], 2)
        self.assertEqual(chain_counts(self.db)['completions'], 1)

    def test_choosing_an_undeclared_namespace_is_refused(self):
        self.refusal(lambda: self.open_chain('C-X', 'preserve', '东'),
                     'namespace_not_declared')
        self.assertNotIn('C-X', list_cases(self.db))
        self.refusal(lambda: self.open_chain('C-X2', 'numeric', '南'),
                     'namespace_not_declared')
        self.assertNotIn('C-X2', list_cases(self.db))

    def test_unknown_case_and_conflicting_request_are_rejected(self):
        self.refusal(lambda: self.settle('missing'), 'unknown_case')
        self.open_chain('C-C', 'preserve', '北')
        self.refusal(lambda: open_case(self.db, self.handlers, 'C-C', 'open',
                                       {'type': 'code', 'value': 'other'},
                                       authorization='preserve', choose='北'),
                     'case_request_conflict')


class PersistentTimelineTests(unittest.TestCase):
    """File-backed SQLite timeline with close/reopen and registry mutations."""

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='call-chain-timeline-')
        self.addCleanup(self.temp.cleanup)
        self.db_path = Path(self.temp.name) / 'timeline.sqlite'
        self.handlers = load_handlers()
        self.legacy_calls = json.loads(
            (ROOT / 'fixtures' / 'call-chain.json').read_text(encoding='utf-8'))['calls']
        self.db = connect_file(self.db_path)

    def reopen(self):
        self.db.close()
        self.db = connect_file(self.db_path)

    def test_original_p_completed_chain_and_staged_case_survive_reopen(self):
        # Phase 1: the original first real success via the untouched entry.
        p_row = next(row for row in self.legacy_calls if row['request'] == 'P')
        p_first = invoke(self.db, self.handlers, **p_row)
        self.assertEqual(p_first['handler'], 'open-local')
        self.assertEqual(p_first['output']['value'], '007')

        # Phase 2: complete the selected contract (fixed numeric north).
        open_case(self.db, self.handlers, 'C-N', 'open', CODE_007,
                  authorization='numeric', choose='北')
        c_n = settle_case(self.db, self.handlers, 'C-N')
        self.assertEqual(c_n['handle']['value'], 7)
        self.assertEqual(c_n['terminals']['journal']['handler'], 'journal-count')

        # Phase 3: a preserve south case is legitimately staged but unfinished.
        staged_open = open_case(self.db, self.handlers, 'C-STAGE', 'open', CODE_007,
                                authorization='preserve', choose='南')
        stage_token = staged_open['staging']['token']
        self.assertEqual(stage_token, 'STG-C-STAGE')
        self.assertEqual(chain_counts(self.db),
                         {'calls': 1, 'cases': 2, 'staging': 1,
                          'terminal_receipts': 2, 'completions': 1})

        # Phase 4: restart with the same file. Original P replays from its
        # frozen receipt; C-N replays complete; C-STAGE is still not done.
        self.reopen()
        p_again = invoke(self.db, self.handlers, **p_row)
        self.assertEqual(p_again, p_first)
        n_replay = settle_case(self.db, self.handlers, 'C-N')
        self.assertTrue(n_replay.get('replayed'))
        self.assertEqual(n_replay['handle'], c_n['handle'])
        stage_view = inspect_case(self.db, self.handlers, 'C-STAGE')
        self.assertEqual(stage_view['status'], 'staged')
        self.assertFalse(stage_view['completed'])
        self.assertIsNone(stage_view['completion'])
        with self.assertRaises(ChainRefused) as caught:
            settle_case(self.db, self.handlers, 'C-STAGE')
        self.assertEqual(caught.exception.code, 'terminal_unavailable')

        # Phase 5: legally remove capabilities AFTER the successes: disable the
        # terminal C-N used, and withdraw open-local's new-case eligibility.
        registry.set_enabled(self.handlers, 'journal-count', False)
        registry.set_enabled(self.handlers, 'open-local', False)
        self.reopen()

        # Original P is verified from its original real return even though
        # open-local is now disabled.
        p_after = invoke(self.db, self.handlers, **p_row)
        self.assertEqual(p_after, p_first)
        raw_p = self.db.execute('SELECT result FROM calls WHERE request=?', ('P',)).fetchone()
        self.assertEqual(json.loads(raw_p[0]), p_first)

        # The completed chain is verified from stored terminal results and
        # retried idempotently; the disabled callback is not re-invoked.
        n_view = inspect_case(self.db, self.handlers, 'C-N')
        self.assertEqual(n_view['status'], 'completed')
        self.assertFalse(n_view['routes_now']['journal']['ready'])
        self.assertEqual(n_view['terminal_receipts']['journal']['handler'], 'journal-count')
        n_retry = settle_case(self.db, self.handlers, 'C-N')
        self.assertTrue(n_retry.get('replayed'))
        self.assertEqual(
            self.db.execute('SELECT COUNT(*) FROM terminal_receipts WHERE case_id=?',
                            ('C-N',)).fetchone()[0], 2)
        self.assertEqual(
            self.db.execute('SELECT COUNT(*) FROM chain_completions WHERE case_id=?',
                            ('C-N',)).fetchone()[0], 1)

        # New cases need current evidence: the removed terminal blocks the
        # numeric commitment before the opener; withdrawing the opener blocks
        # it outright.
        with self.assertRaises(ChainRefused) as caught:
            open_case(self.db, self.handlers, 'C-NEW', 'open', CODE_007,
                       authorization='numeric', choose='北')
        self.assertEqual(caught.exception.code, 'commitment_route_incomplete')
        registry.set_enabled(self.handlers, 'open-numeric', False)
        with self.assertRaises(ChainRefused) as caught:
            open_case(self.db, self.handlers, 'C-NEW2', 'open', CODE_007,
                       authorization='numeric', choose='北')
        self.assertEqual(caught.exception.code, 'no_authorized_opener')
        self.assertEqual(list_cases(self.db), ['C-N', 'C-STAGE'])

        # The unfinished staged case must not be mistaken for completed.
        staged_now = inspect_case(self.db, self.handlers, 'C-STAGE')
        self.assertEqual(staged_now['status'], 'staged')
        self.assertFalse(staged_now['completed'])

        # Phase 6: the missing south journal is legally added; the original
        # staged case is continued from the same actual south handle/voucher.
        registry.set_enabled(self.handlers, 'journal-code-south', True)
        self.reopen()
        stage_done = settle_case(self.db, self.handlers, 'C-STAGE')
        self.assertEqual(stage_done['handle'],
                         {'type': 'shared-code', 'namespace': '南', 'value': '007'})
        self.assertEqual(stage_done['terminals']['board']['handler'], 'board-code-south')
        self.assertEqual(stage_done['terminals']['journal']['handler'], 'journal-code-south')
        self.assertEqual(stage_done['staging']['token'], stage_token)

        # Final restart: every original result is queryable, each chain
        # completed exactly once, and the original staging credential persists.
        self.reopen()
        self.assertEqual(invoke(self.db, self.handlers, **p_row), p_first)
        self.assertEqual(settle_case(self.db, self.handlers, 'C-N')['handle'], c_n['handle'])
        self.assertTrue(settle_case(self.db, self.handlers, 'C-STAGE').get('replayed'))
        per_case = dict(self.db.execute(
            'SELECT case_id, COUNT(*) FROM terminal_receipts GROUP BY case_id').fetchall())
        self.assertEqual(per_case, {'C-N': 2, 'C-STAGE': 2})
        completions = dict(self.db.execute(
            'SELECT case_id, COUNT(*) FROM chain_completions GROUP BY case_id').fetchall())
        self.assertEqual(completions, {'C-N': 1, 'C-STAGE': 1})
        vouchers = self.db.execute(
            'SELECT case_id, voucher FROM staging_vouchers').fetchall()
        self.assertEqual([row[0] for row in vouchers], ['C-STAGE'])
        stored_voucher = json.loads(vouchers[0][1])
        self.assertEqual(stored_voucher['token'], stage_token)
        self.assertEqual(stored_voucher['handle']['namespace'], '南')
        self.assertEqual(chain_counts(self.db),
                         {'calls': 1, 'cases': 2, 'staging': 1,
                          'terminal_receipts': 4, 'completions': 2})


class DrillRegressionTests(unittest.TestCase):
    def test_drill_scenario_passes_in_process_on_sqlite_file(self):
        from call_chain.drill import run_scenario
        scenario = json.loads((ROOT / 'fixtures' / 'call-chain-drill.json').read_text())
        with tempfile.TemporaryDirectory(prefix='call-chain-drill-') as tmp:
            db = connect_file(Path(tmp) / 'drill.sqlite')
            try:
                report = run_scenario(db, scenario)
            finally:
                db.close()
        self.assertTrue(report['ok'], json.dumps(report['mismatches'], ensure_ascii=False))
        self.assertEqual(report['counts'],
                         {'calls': 2, 'cases': 4, 'staging': 3,
                          'terminal_receipts': 6, 'completions': 3})

    def test_legacy_cli_keeps_original_three_per_call_output(self):
        result = subprocess.run(
            [sys.executable, '-B', '-m', 'call_chain', 'fixtures/call-chain.json'],
            cwd=ROOT, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        output = json.loads(result.stdout)
        self.assertEqual(output, [
            {'handler': 'open-local',
             'output': {'type': 'local-code', 'value': '007'}, 'status': 'called'},
            {'handler': 'board-local',
             'output': {'type': 'local-code', 'value': '007'}, 'status': 'called'},
            {'status': 'no_handler'},
        ])

    def test_legacy_cli_persists_to_sqlite_path(self):
        with tempfile.TemporaryDirectory(prefix='call-chain-cli-') as tmp:
            db_path = Path(tmp) / 'legacy.sqlite'
            result = subprocess.run(
                [sys.executable, '-B', '-m', 'call_chain',
                 'fixtures/call-chain.json', str(db_path)],
                cwd=ROOT, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr)
            db = sqlite3.connect(str(db_path))
            try:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM calls').fetchone()[0], 2)
                self.assertEqual(
                    db.execute("SELECT result FROM calls WHERE request='P'").fetchone()[0],
                    json.dumps({'status': 'called', 'handler': 'open-local',
                                'output': {'type': 'local-code', 'value': '007'}},
                               sort_keys=True))
            finally:
                db.close()

    def test_drill_cli_runs_timed_regression_on_sqlite(self):
        with tempfile.TemporaryDirectory(prefix='call-chain-drill-cli-') as tmp:
            db_path = Path(tmp) / 'drill.sqlite'
            result = subprocess.run(
                [sys.executable, '-B', '-m', 'call_chain.drill',
                 'fixtures/call-chain-drill.json', str(db_path)],
                cwd=ROOT, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
            report = json.loads(result.stdout)
            self.assertTrue(report['ok'], report['mismatches'])
            db = sqlite3.connect(str(db_path))
            try:
                # The rejected numeric new case and the forged north case leave
                # no completion; the three scripted successes do.
                self.assertEqual(db.execute('SELECT COUNT(*) FROM chain_cases').fetchone()[0], 4)
                self.assertEqual(db.execute('SELECT COUNT(*) FROM chain_completions').fetchone()[0], 3)
                s_completion = json.loads(db.execute(
                    "SELECT completion FROM chain_completions WHERE case_id='C-S'").fetchone()[0])
                self.assertEqual(s_completion['handle']['namespace'], '南')
                self.assertEqual(db.execute(
                    "SELECT COUNT(*) FROM terminal_receipts WHERE case_id='C-F'").fetchone()[0], 0)
                self.assertEqual(db.execute(
                    "SELECT COUNT(*) FROM chain_completions WHERE case_id='C-F'").fetchone()[0], 0)
                south_board = db.execute(
                    "SELECT handler_id FROM terminal_receipts WHERE case_id='C-S' AND endpoint='board'").fetchone()[0]
                south_journal = db.execute(
                    "SELECT handler_id FROM terminal_receipts WHERE case_id='C-S' AND endpoint='journal'").fetchone()[0]
                self.assertEqual((south_board, south_journal),
                                 ('board-code-south', 'journal-code-south'))
                # The original south staging credential is still on disk.
                voucher = json.loads(db.execute(
                    "SELECT voucher FROM staging_vouchers WHERE case_id='C-S'").fetchone()[0])
                self.assertEqual(voucher['token'], 'STG-C-S')
            finally:
                db.close()


if __name__ == '__main__':
    unittest.main(verbosity=2)
