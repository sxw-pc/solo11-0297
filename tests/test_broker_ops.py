import json
import unittest
from pathlib import Path

from broker_ops.assignment import assign
from broker_ops.backpressure import allow
from broker_ops.compaction import compact
from broker_ops.promotion import Session, promote, session


def records(*pairs, term=1):
    return [{'sequence': seq, 'value': value, 'term': term} for seq, value in pairs]


def proof(sequence, value, term=1, receipt=None):
    return {'sequence': sequence, 'value': value, 'term': term,
            'receipt': receipt if receipt is not None else f'a:{sequence}'}


def wire(sequence):
    return 'booked' if sequence == 9 else f'booked-{sequence}'


def promised(first, through):
    return [{'sequence': seq, 'value': wire(seq), 'term': 1,
             'receipt': f'a:{seq}', 'producer': 'yard', 'token': f't{seq}'}
            for seq in range(first, through + 1)]


def log(first, through, term=1):
    return records(*[(seq, wire(seq)) for seq in range(first, through + 1)], term=term)


class BrokerOperationsTests(unittest.TestCase):
    def test_compaction_keeps_latest_record_and_tombstone(self):
        rows = [{'offset': 0, 'key': 'a', 'value': 1}, {'offset': 2, 'key': 'a', 'value': None},
                {'offset': 1, 'key': 'b', 'value': 3}]
        self.assertEqual(compact({'records': rows})['records'], [rows[2], rows[1]])

    def test_group_assigns_only_to_subscribers(self):
        document = {'members': [{'member': 'a', 'topics': ['red', 'blue']}, {'member': 'b', 'topics': ['red']}],
                    'partitions': [{'topic': 'red', 'partition': 0}, {'topic': 'blue', 'partition': 0},
                                   {'topic': 'green', 'partition': 0}]}
        self.assertEqual(assign(document), {'members': {'a': [['blue', 0]], 'b': [['red', 0]]},
                                            'unassigned': [['green', 0]]})

    def test_promotion_uses_freshest_attested_ready_replica(self):
        a = {'replica': 'a', 'ready': True,
             'records': [{'sequence': 0, 'value': 'sent'}],
             'commitments': [proof(0, 'sent')]}
        b = {'replica': 'b', 'ready': False,
             'records': [{'sequence': 0, 'value': 'sent'}, {'sequence': 1, 'value': 'staged'}],
             'commitments': [proof(0, 'sent'), proof(1, 'staged')]}
        document = {'replicas': [a, b], 'acknowledged': [
            {'sequence': 0, 'value': 'sent', 'term': 1, 'receipt': 'a:0'}]}
        self.assertEqual(promote(document)['leader'], 'a')
        b['ready'] = True
        report = promote(document)
        self.assertEqual(report['leader'], 'b')
        # Only the acknowledged prefix is exposed; b's staged tail is not.
        self.assertEqual(report['read_prefix'], [[0, 'sent']])
        self.assertEqual(report['next_sequence'], 1)

    def test_send_allowance_is_debited_once_per_accepted_message(self):
        document = {'credits': {'a': 4}, 'messages': [{'producer': 'a', 'units': 3, 'id': 'first'},
                                                     {'producer': 'a', 'units': 2, 'id': 'held'}]}
        self.assertEqual(allow(document), {'results': [{'message': 'first', 'accepted': True},
                                                       {'message': 'held', 'accepted': False}], 'left': {'a': 1}})


class PromotionEvidenceTests(unittest.TestCase):
    def document(self, a, b, c, acknowledged=(), barrier=None, confirmations=None):
        return {'acknowledged': list(acknowledged), 'replicas': [a, b, c],
                'barrier': barrier, 'confirmations': list(confirmations or [])}

    def assertReadOnly(self, report):
        self.assertIsNone(report['leader'])
        self.assertFalse(report['writable'])
        self.assertEqual(report['read_prefix'], [])
        self.assertIsNone(report['next_sequence'])

    def scenario(self):
        a = {'replica': 'a', 'ready': False, 'records': log(7, 9)}
        b = {'replica': 'b', 'ready': True, 'records': log(7, 9),
             'commitments': [proof(9, 'booked')]}
        c = {'replica': 'c', 'ready': True,
             'records': records((7, 'draft-7'), (8, 'draft-8'), (9, 'draft'),
                                (10, 'draft-10'), (11, 'draft-11'), term=2)}
        return a, b, c

    def test_longer_diverging_log_cannot_replace_the_promised_prefix(self):
        a, b, c = self.scenario()
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertEqual(report['leader'], 'b')
        self.assertTrue(report['writable'])
        # Neither the draft value nor C's longer tail is handed to a reader.
        self.assertEqual(report['read_prefix'], [[seq, wire(seq)] for seq in range(7, 10)])
        self.assertEqual(report['next_sequence'], 10)
        reasons = {item['replica']: item['reason'] for item in report['candidates']}
        self.assertEqual(reasons['b'], 'prefix_verified')
        self.assertEqual(reasons['c'], 'prefix_mismatch')

    def test_presence_of_every_position_on_some_replica_is_not_enough(self):
        # C holds 9,10,11 but its 9 disagrees; B holds the promise but no tail.
        # No log jointly establishes the promised order, so no write position.
        a = {'replica': 'a', 'ready': False, 'records': records((9, 'booked'))}
        b = {'replica': 'b', 'ready': True, 'records': records((9, 'booked')),
             'commitments': [proof(9, 'booked')]}
        c = {'replica': 'c', 'ready': True,
             'records': records((9, 'draft'), (10, 'draft-10'), (11, 'draft-11'), term=2)}
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertReadOnly(report)

    def test_replica_missing_the_acknowledged_head_stays_read_only(self):
        a = {'replica': 'a', 'ready': False, 'records': log(7, 9)}
        b = {'replica': 'b', 'ready': True, 'records': log(7, 8),
             'commitments': [proof(8, 'booked-8')]}
        c = {'replica': 'c', 'ready': True, 'records': records(
            (7, 'booked-7'), (8, 'booked-8'), (9, 'draft'), (10, 'draft-10'), term=2)}
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertReadOnly(report)
        reasons = {item['replica']: item['reason'] for item in report['candidates']}
        self.assertEqual(reasons['b'], 'prefix_gap')
        self.assertEqual(reasons['c'], 'prefix_mismatch')

    def test_caught_up_replica_with_wrong_term_proof_waits_for_correct_proof(self):
        a, b, c = self.scenario()
        b['commitments'] = [proof(9, 'booked', term=2)]
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertReadOnly(report)
        self.assertEqual(next(item for item in report['candidates']
                              if item['replica'] == 'b')['reason'], 'commitment_term_mismatch')
        b['commitments'] = [proof(9, 'booked', term=1)]
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertEqual(report['leader'], 'b')
        self.assertEqual(report['next_sequence'], 10)

    def test_commitment_receipt_must_match_the_saved_acknowledgment(self):
        a, b, c = self.scenario()
        b['commitments'] = [proof(9, 'booked', receipt='b:9')]
        report = promote(self.document(a, b, c, promised(7, 9)))
        self.assertReadOnly(report)
        self.assertEqual(next(item for item in report['candidates']
                              if item['replica'] == 'b')['reason'], 'commitment_receipt_mismatch')

    def test_barrier_stays_read_only_until_another_replica_confirms_same_prefix(self):
        a, b, c = self.scenario()
        barrier = {'head': 9, 'value': 'booked', 'term': 1, 'quorum': ['b', 'c']}
        report = promote(self.document(a, b, c, barrier=barrier))
        self.assertReadOnly(report)
        self.assertEqual({item['reason'] for item in report['candidates']}, {'barrier_pending'})
        # C confirms the original commitment, not its own draft.
        report = promote(self.document(a, b, c, barrier=barrier,
                                       confirmations=[{'replica': 'c', 'head': 9, 'value': 'booked'}]))
        self.assertEqual(report['leader'], 'b')
        self.assertEqual(report['read_prefix'][-1], [9, 'booked'])
        self.assertEqual(report['next_sequence'], 10)
        self.assertNotIn('draft', [value for _, value in report['read_prefix']])

    def test_barrier_quorum_writes_after_the_confirmed_boundary(self):
        # No saved receipts at all: the barrier itself is the only evidence,
        # and C confirms B's boundary rather than contributing its own draft.
        a = {'replica': 'a', 'ready': False, 'records': records((9, 'booked'))}
        b = {'replica': 'b', 'ready': True, 'records': records((9, 'booked'))}
        c = {'replica': 'c', 'ready': True,
             'records': records((9, 'draft'), (10, 'draft-10'), term=2)}
        barrier = {'head': 9, 'value': 'booked', 'term': 1, 'quorum': ['b', 'c']}
        report = promote(self.document(a, b, c, barrier=barrier,
                                       confirmations=[{'replica': 'c', 'head': 9, 'value': 'booked'}]))
        self.assertEqual(report['leader'], 'b')
        self.assertEqual(report['read_prefix'], [[9, 'booked']])
        self.assertEqual(report['next_sequence'], 10)

    def test_barrier_without_confirmation_from_the_other_holder_stays_read_only(self):
        a = {'replica': 'a', 'ready': False, 'records': records((9, 'booked'))}
        b = {'replica': 'b', 'ready': True, 'records': records((9, 'booked'))}
        c = {'replica': 'c', 'ready': True,
             'records': records((9, 'draft'), (10, 'draft-10'), term=2)}
        barrier = {'head': 9, 'value': 'booked', 'term': 1, 'quorum': ['b', 'c']}
        report = promote(self.document(a, b, c, barrier=barrier))
        self.assertReadOnly(report)
        self.assertEqual({item['reason'] for item in report['candidates']}, {'barrier_pending'})


class SessionTests(unittest.TestCase):
    def base(self):
        a = {'replica': 'a', 'ready': False, 'term': 1, 'records': log(7, 9)}
        b = {'replica': 'b', 'ready': True, 'term': 1, 'records': log(7, 9),
             'commitments': [proof(9, 'booked', receipt='a:9')]}
        c = {'replica': 'c', 'ready': True, 'term': 2,
             'records': records((7, 'draft-7'), (8, 'draft-8'), (9, 'draft'),
                                (10, 'draft-10'), (11, 'draft-11'), term=2)}
        return {'replicas': [a, b, c], 'acknowledged': promised(7, 9),
                'delivered': [[seq, wire(seq)] for seq in range(7, 10)]}

    def test_new_term_writes_ten_and_old_leader_cannot_replace_it(self):
        broker = Session(self.base())
        promotion = broker.observe({'op': 'promote'})
        self.assertEqual((promotion['leader'], promotion['term']), ('b', 2))
        self.assertEqual(promotion['read_prefix'][-1], [9, 'booked'])
        self.assertEqual(promotion['next_sequence'], 10)
        write = broker.observe({'op': 'publish', 'producer': 'yard', 'token': 't10',
                                'value': 'boarded', 'sequence': 10})
        self.assertTrue(write['accepted'])
        self.assertEqual(write['receipt']['sequence'], 10)

        # The old leader returns with an unacknowledged tail and tries again.
        reconnect = broker.observe({'op': 'reconnect', 'replica': 'a',
                                    'records': log(7, 9) + records((10, 'staged-10'))})
        self.assertEqual(reconnect['leader'], 'b')
        self.assertEqual(reconnect['synced_through'], 10)
        self.assertEqual(reconnect['discarded'], [[10, 'staged-10']])
        self.assertEqual(broker.observe({'op': 'promote'})['leader'], 'b')

        retry = broker.observe({'op': 'retry', 'message': {'producer': 'yard', 'token': 't10',
                                                           'value': 'boarded', 'sequence': 10}})
        self.assertTrue(retry['accepted'])
        self.assertTrue(retry['duplicate'])
        self.assertEqual(retry['receipt']['receipt'], write['receipt']['receipt'])

        read = broker.observe({'op': 'read'})
        self.assertEqual(read['read_prefix'], [[7, 'booked-7'], [8, 'booked-8'], [9, 'booked'],
                                               [10, 'boarded']])
        self.assertEqual([seq for seq, _ in read['delivered']], [7, 8, 9, 10])
        self.assertEqual([r['receipt'] for r in read['receipts']], ['a:7', 'a:8', 'a:9', 'b:10'])

    def test_retry_of_a_delivered_message_is_not_appended_twice(self):
        broker = Session(self.base())
        broker.observe({'op': 'promote'})
        broker.observe({'op': 'publish', 'producer': 'yard', 'token': 't10', 'value': 'boarded'})
        first = broker.observe({'op': 'read'})
        broker.observe({'op': 'retry', 'message': {'producer': 'yard', 'token': 't9', 'value': 'booked'}})
        second = broker.observe({'op': 'read'})
        self.assertEqual(first['delivered'], second['delivered'])
        self.assertEqual(first['receipts'], second['receipts'])

    def test_retry_that_would_reorder_a_confirmed_sequence_is_refused(self):
        broker = Session(self.base())
        broker.observe({'op': 'promote'})
        retry = broker.observe({'op': 'retry', 'message': {'producer': 'yard', 'token': 'fresh',
                                                           'value': 'other', 'sequence': 9}})
        self.assertEqual(retry, {'op': 'retry', 'accepted': False, 'reason': 'sequence_conflict'})
        read = broker.observe({'op': 'read'})
        self.assertEqual(read['read_prefix'][-1], [9, 'booked'])
        self.assertNotIn('other', [value for _, value in read['read_prefix']])

    def test_session_restart_keeps_receipts_for_nine_and_ten(self):
        broker = Session(self.base())
        broker.observe({'op': 'promote'})
        broker.observe({'op': 'publish', 'producer': 'yard', 'token': 't10', 'value': 'boarded'})
        saved = broker.snapshot()
        # A restarted controller receives the saved state and replays both the
        # old leader's reconnect and the producer's duplicate request.
        resumed = Session(saved)
        resumed.observe({'op': 'reconnect', 'replica': 'a',
                         'records': log(7, 9) + records((10, 'staged-10'))})
        retry = resumed.observe({'op': 'retry', 'message': {'producer': 'yard', 'token': 't10',
                                                            'value': 'boarded'}})
        self.assertTrue(retry['duplicate'])
        read = resumed.observe({'op': 'read'})
        self.assertEqual((read['leader'], read['term']), ('b', 2))
        self.assertEqual([value for _, value in read['read_prefix']],
                         ['booked-7', 'booked-8', 'booked', 'boarded'])
        self.assertEqual([r['receipt'] for r in read['receipts']], ['a:7', 'a:8', 'a:9', 'b:10'])
        self.assertEqual(resumed.observe({'op': 'promote'})['leader'], 'b')

    def test_old_leader_alone_cannot_retake_the_term(self):
        broker = Session(self.base())
        broker.observe({'op': 'promote'})
        a = next(row for row in broker.replicas if row['replica'] == 'a')
        a['ready'] = True
        a['records'] += records((10, 'staged-10'))
        a['commitments'] = [proof(9, 'booked', receipt='a:9')]
        promotion = broker.observe({'op': 'promote'})
        self.assertEqual(promotion['leader'], 'b')
        self.assertTrue(broker.observe({'op': 'publish', 'producer': 'yard',
                                        'token': 't10', 'value': 'boarded'})['accepted'])

    def test_broker_stays_read_only_without_a_recoverable_prefix(self):
        broker = Session(self.base())
        b = next(row for row in broker.replicas if row['replica'] == 'b')
        b['commitments'] = [proof(9, 'booked', term=2)]
        broker.observe({'op': 'promote'})
        write = broker.observe({'op': 'publish', 'producer': 'yard', 'token': 't10',
                                'value': 'boarded'})
        self.assertEqual(write, {'op': 'publish', 'accepted': False, 'reason': 'read_only'})
        read = broker.observe({'op': 'read'})
        self.assertIsNone(read['leader'])
        self.assertEqual(read['read_prefix'], [])
        self.assertIsNone(read['next_sequence'])

    def test_session_document_runs_the_term_change_fixture(self):
        fixture = Path(__file__).resolve().parent.parent / 'fixtures' / 'broker-promote-session.json'
        result = session(json.loads(fixture.read_text(encoding='utf-8')))
        self.assertEqual(result['results'][0]['leader'], 'b')
        self.assertEqual(result['results'][1]['receipt']['sequence'], 10)
        read = result['results'][-1]
        self.assertEqual([value for _, value in read['read_prefix']],
                         ['booked-7', 'booked-8', 'booked', 'boarded'])
        self.assertEqual(result['leader'], 'b')


if __name__ == '__main__':
    unittest.main()
