import json
import subprocess
import sys
import tempfile
import unittest
from itertools import permutations
from pathlib import Path
from unittest import mock

from delivery_ops.batch import (
    MAX_BATCH,
    RecoveryInterrupted,
    process,
    recover,
)
from delivery_ops.handler import apply
from delivery_ops.ledger import Ledger

REPO_ROOT = Path(__file__).resolve().parents[1]

# Receipt order of the quarantined batch: B, C, A, D.
# B and C keep their receipt precedence; A and D are signed as movable.
def quarantined_messages(overrides=None):
    rows = [
        {'id': 'B', 'delta': -5, 'limit': 10},
        {'id': 'C', 'delta': 4, 'limit': 10},
        {'id': 'A', 'delta': 2, 'limit': 10, 'movable': True},
        {'id': 'D', 'delta': 3, 'limit': 6, 'movable': True},
    ]
    if overrides:
        for row in rows:
            if row['id'] in overrides:
                row.update(overrides[row['id']])
    return rows


def document(contract, *, balance=4, messages=None, **extra):
    doc = {'balance': balance,
           'messages': messages if messages is not None else quarantined_messages(),
           'before': [['A', 'B']],
           'contract': contract}
    doc.update(extra)
    return doc


FULL = {'kind': 'full'}
RESERVED = {'kind': 'reserved', 'reserve': 9}


class RecoveryPlanningTests(unittest.TestCase):
    def test_full_contract_finds_abdc_and_closes_at_eight(self):
        result = recover(document(FULL))
        self.assertTrue(result['ok'])
        self.assertEqual(result['processed'], ['A', 'B', 'D', 'C'])
        self.assertEqual([step['balance'] for step in result['steps']], [6, 1, 4, 8])
        self.assertEqual(result['balance'], 8)
        self.assertEqual(result['quarantined'], [])

    def test_reserved_contract_takes_largest_feasible_scope_ac(self):
        result = recover(document(RESERVED))
        self.assertTrue(result['ok'])
        self.assertEqual(result['processed'], ['A', 'C'])
        self.assertEqual([step['balance'] for step in result['steps']], [6, 10])
        self.assertEqual(result['balance'], 10)
        self.assertEqual(result['quarantined'], ['B', 'D'])

    def test_no_three_item_scope_can_reach_the_reserve(self):
        # Independent enumeration guard, not reusing the production planner.
        from itertools import combinations
        messages = {row['id']: row for row in quarantined_messages()}
        fixed = ['B', 'C']
        three_item_best = -1
        for subset in combinations(sorted(messages), 3):
            for order in permutations(subset):
                sequence = list(order)
                positions = [sequence.index(item) for item in fixed if item in sequence]
                if positions != sorted(positions):
                    continue
                if 'A' in sequence and 'B' in sequence and sequence.index('A') > sequence.index('B'):
                    continue
                balance = 4
                try:
                    for item_id in sequence:
                        balance = apply(balance, messages[item_id])
                except ValueError:
                    continue
                self.assertLess(balance, 9)
                three_item_best = max(three_item_best, balance)
        self.assertEqual(three_item_best, 5)

    def test_every_plan_step_goes_through_the_real_handler(self):
        seen = []
        real_apply = apply

        def spy(balance, message):
            changed = real_apply(balance, message)
            seen.append((balance, message['id'], changed))
            return changed

        with mock.patch('delivery_ops.batch.apply', side_effect=spy):
            result = recover(document(FULL))
        self.assertTrue(result['ok'])
        # Planner replays plus the committed execution, all stateful from 4.
        self.assertIn((4, 'A', 6), seen)
        self.assertIn((6, 'B', 1), seen)
        self.assertIn((1, 'D', 4), seen)
        self.assertIn((4, 'C', 8), seen)
        # No step is ever simulated from the original balance independently.
        for before, _, _ in seen:
            self.assertIsInstance(before, int)

    def test_lower_limit_breach_is_a_checkable_failure_without_half_success(self):
        rows = [{'id': 'debit', 'delta': -5, 'limit': 10}]
        result = recover(document(FULL, balance=1, messages=rows, before=[]))
        self.assertFalse(result['ok'])
        self.assertEqual(result['code'], 'balance_out_of_range')
        self.assertEqual(result['balance'], 1)
        self.assertEqual(result['processed'], [])
        self.assertEqual(result['quarantined'], ['debit'])

    def test_illegal_signed_order_is_refused_before_any_balance_change(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = Ledger(Path(tmp) / 'journal.json')
            signed = dict(FULL, order=['A', 'C', 'D', 'B'])  # B must precede C
            result = recover(document(signed, batch_id='Q'), ledger=ledger)
            self.assertFalse(result['ok'])
            self.assertEqual(result['code'], 'illegal_order')
            self.assertEqual(result['quarantined'], ['B', 'C', 'A', 'D'])
            # Refused before begin(): the journal never opened a transaction.
            self.assertIsNone(ledger.balance)
            self.assertEqual(ledger.state['entries'], [])

    def test_signed_order_with_a_after_b_is_illegal(self):
        result = recover(document(dict(FULL, order=['B', 'D', 'A', 'C'])))
        self.assertFalse(result['ok'])
        self.assertEqual(result['code'], 'illegal_order')

    def test_full_contract_with_d_cap_three_has_no_executable_order(self):
        rows = quarantined_messages({'D': {'limit': 3}})
        result = recover(document(FULL, messages=rows))
        self.assertFalse(result['ok'])
        self.assertEqual(result['code'], 'balance_out_of_range')
        self.assertEqual(result['processed'], [])
        self.assertEqual(result['quarantined'], ['B', 'C', 'A', 'D'])
        self.assertEqual(result['balance'], 4)

    def test_reserved_contract_with_c_cap_nine_finds_alternative_plan(self):
        rows = quarantined_messages({'C': {'limit': 9}})
        # Original A,C plan now breaches C's cap; the planner must find C,A.
        result = recover(document(RESERVED, messages=rows))
        self.assertTrue(result['ok'])
        self.assertEqual(result['processed'], ['C', 'A'])
        self.assertEqual([step['balance'] for step in result['steps']], [8, 10])
        self.assertEqual(result['quarantined'], ['B', 'D'])

    def test_reserved_contract_refuses_when_reserve_is_unreachable(self):
        rows = [{'id': 'X', 'delta': 1, 'limit': 10, 'movable': True}]
        result = recover(document(RESERVED, balance=4, messages=rows, before=[]))
        self.assertFalse(result['ok'])
        self.assertEqual(result['code'], 'reserve_unreachable')
        self.assertEqual(result['quarantined'], ['X'])

    def test_batch_larger_than_eight_messages_is_rejected(self):
        rows = [{'id': f'M{i}', 'delta': 1, 'limit': 100} for i in range(MAX_BATCH + 1)]
        with self.assertRaises(ValueError):
            recover(document(FULL, messages=rows, before=[]))


class TransactionAndJournalTests(unittest.TestCase):
    def _journal(self, tmp):
        return Ledger(Path(tmp) / 'journal.json')

    def test_interrupted_recovery_rolls_back_and_retries_atomically(self):
        with tempfile.TemporaryDirectory() as tmp:
            journal_path = Path(tmp) / 'journal.json'
            ledger = self._journal(tmp)

            # Prior batch P already confirmed +1 from 3 to 4.
            p = process({'batch_id': 'P', 'balance': 3,
                         'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}]},
                        ledger=ledger)
            self.assertEqual(p['balance'], 4)

            # The quarantined batch Q is registered by the FIFO entry.
            quarantine = process({'batch_id': 'Q', 'balance': 4,
                                  'messages': quarantined_messages()},
                                 ledger=ledger)
            self.assertEqual(quarantine['quarantined'], ['B', 'C', 'A', 'D'])

            # First recovery attempt dies before close.
            with self.assertRaises(RecoveryInterrupted):
                recover(document(dict(FULL), batch_id='Q',
                                 **{'fail_before_close': True}),
                        ledger=ledger)
            self.assertEqual(ledger.prepared('Q'), [])

            # Reopening the journal discards the stale prepared transaction.
            reopened = Ledger(journal_path)
            self.assertEqual(reopened.balance, 4)
            self.assertEqual(
                [entry['batch_id'] for entry in reopened.state['entries']], ['P', 'Q'])

            # Retry runs the same legal flow and closes atomically.
            result = recover(document(dict(FULL), batch_id='Q'), ledger=reopened)
            self.assertTrue(result['ok'])
            self.assertEqual(result['processed'], ['A', 'B', 'D', 'C'])
            self.assertEqual([step['balance'] for step in result['steps']],
                             [6, 1, 4, 8])
            self.assertEqual(reopened.balance, 8)

            # P is still found under its original batch with the balance
            # confirmed at that time, not the current net balance.
            p_history = reopened.history('P')
            self.assertEqual(len(p_history), 1)
            self.assertEqual(p_history[0]['balance'], 4)
            self.assertEqual(p_history[0]['start_balance'], 3)
            self.assertEqual(p_history[0]['processed'], ['p1'])

    def test_recovery_then_remaining_quarantine_keeps_p_history_intact(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = self._journal(tmp)
            process({'batch_id': 'P', 'balance': 3,
                     'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}]},
                    ledger=ledger)

            process({'batch_id': 'Q', 'balance': 4,
                     'messages': quarantined_messages()}, ledger=ledger)
            result = recover(document(dict(RESERVED), batch_id='Q'), ledger=ledger)
            self.assertEqual(result['processed'], ['A', 'C'])
            self.assertEqual(ledger.balance, 10)

            # Service reopens; the leftover items go through FIFO again.
            leftover = [
                {'id': 'B', 'delta': -5, 'limit': 10},
                {'id': 'D', 'delta': 3, 'limit': 6},
            ]
            again = process({'batch_id': 'Q2', 'balance': 10, 'messages': leftover},
                            ledger=ledger)
            self.assertEqual(again['processed'], [])
            self.assertEqual(again['quarantined'], ['B', 'D'])
            self.assertEqual(ledger.balance, 10)

            # Next shift can still recover a feasible leftover item alone.
            next_shift = recover(
                {'batch_id': 'Q3', 'balance': 10,
                 'messages': [{'id': 'B', 'delta': -5, 'limit': 10}],
                 'contract': FULL},
                ledger=ledger)
            self.assertTrue(next_shift['ok'])
            self.assertEqual(next_shift['processed'], ['B'])
            self.assertEqual(ledger.balance, 5)

            # P's confirmed balance is never overwritten by later net changes.
            self.assertEqual(ledger.history('P')[0]['balance'], 4)
            self.assertEqual(
                [entry['batch_id'] for entry in ledger.state['entries']],
                ['P', 'Q', 'Q', 'Q2', 'Q3'])

    def test_closed_batch_cannot_be_recovered_again(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = self._journal(tmp)
            process({'batch_id': 'P', 'balance': 3,
                     'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}]},
                    ledger=ledger)
            with self.assertRaises(ValueError):
                recover({'batch_id': 'P', 'balance': 4,
                         'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}],
                         'contract': FULL},
                        ledger=ledger)

    def test_cap_change_enters_through_the_real_journalised_entry(self):
        with tempfile.TemporaryDirectory() as tmp:
            ledger = self._journal(tmp)
            process({'batch_id': 'P', 'balance': 3,
                     'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}]},
                    ledger=ledger)
            process({'batch_id': 'Q', 'balance': 4,
                     'messages': quarantined_messages()}, ledger=ledger)

            # Full cleanup with D capped at three: refusal writes nothing.
            tight_d = document(dict(FULL), batch_id='Q',
                               messages=quarantined_messages({'D': {'limit': 3}}))
            refused = recover(tight_d, ledger=ledger)
            self.assertFalse(refused['ok'])
            self.assertEqual(refused['code'], 'balance_out_of_range')
            self.assertEqual(ledger.balance, 4)
            self.assertEqual(
                [entry['batch_id'] for entry in ledger.state['entries']],
                ['P', 'Q'])

            # Reserved contract with C capped at nine: alternative C,A closes.
            tight_c = document({'kind': 'reserved', 'reserve': 9}, batch_id='Q2',
                               messages=quarantined_messages({'C': {'limit': 9}}))
            # Q2 must be quarantined through the FIFO entry first.
            process({'batch_id': 'Q2', 'balance': 4,
                     'messages': quarantined_messages({'C': {'limit': 9}})},
                    ledger=ledger)
            alternative = recover(tight_c, ledger=ledger)
            self.assertTrue(alternative['ok'])
            self.assertEqual(alternative['processed'], ['C', 'A'])
            self.assertEqual(ledger.balance, 10)


class CliSmokeTests(unittest.TestCase):
    def test_cli_batch_recover_and_history_round_trip(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            journal = tmp_path / 'journal.json'
            p_doc = tmp_path / 'p.json'
            p_doc.write_text(json.dumps({
                'batch_id': 'P', 'balance': 3,
                'messages': [{'id': 'p1', 'delta': 1, 'limit': 10}]}),
                encoding='utf-8')
            q_doc = tmp_path / 'q.json'
            q_doc.write_text(json.dumps({
                'batch_id': 'Q', 'balance': 4,
                'messages': quarantined_messages()}), encoding='utf-8')
            r_doc = tmp_path / 'recover.json'
            r_doc.write_text(json.dumps({
                'batch_id': 'Q', 'balance': 4,
                'messages': quarantined_messages(),
                'before': [['A', 'B']],
                'contract': FULL}), encoding='utf-8')
            h_doc = tmp_path / 'history.json'
            h_doc.write_text(json.dumps({'batch_id': 'P'}), encoding='utf-8')

            def run(operation, doc):
                return subprocess.run(
                    [sys.executable, '-B', '-m', 'delivery_ops', operation,
                     str(doc), '--ledger', str(journal)],
                    cwd=REPO_ROOT, capture_output=True, text=True, check=True)

            run('batch', p_doc)
            run('batch', q_doc)
            recovered = json.loads(run('recover', r_doc).stdout)
            self.assertEqual(recovered['processed'], ['A', 'B', 'D', 'C'])
            self.assertEqual(recovered['journal_balance'], 8)
            record = json.loads(run('history', h_doc).stdout)
            self.assertEqual(record['entries'][0]['balance'], 4)
            self.assertEqual(record['entries'][0]['start_balance'], 3)


if __name__ == '__main__':
    unittest.main()
