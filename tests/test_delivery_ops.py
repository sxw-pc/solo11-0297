import unittest
from delivery_ops.batch import process
from delivery_ops.delays import due
from delivery_ops.dispatch import dispatch


class DeliveryOperationsTests(unittest.TestCase):
    def test_revision_changes_due_set(self):
        earlier = {'message': 'r1', 'revision': 1, 'due': 2, 'expires': 6}
        later = dict(earlier, revision=2, due=4)
        self.assertEqual(due({'schedule': [earlier], 'at': 3})['eligible'], ['r1'])
        self.assertEqual(due({'schedule': [later, earlier], 'at': 3})['eligible'], [])
        self.assertEqual(due({'schedule': [earlier, later], 'at': 4})['eligible'], ['r1'])

    def test_failed_batch_leaves_balance_unchanged(self):
        rows = [{'id': 'debit', 'delta': -3, 'limit': 10}, {'id': 'larger', 'delta': -5, 'limit': 10}]
        self.assertEqual(process({'balance': 7, 'messages': rows}),
                         {'balance': 7, 'processed': [], 'quarantined': ['debit', 'larger']})

    def test_dispatch_uses_subscriptions_as_of_emission(self):
        subscriptions = [{'recipient': 'A', 'channel': 'feed', 'start': 1, 'stop': 3}]
        messages = [{'id': 'first', 'channel': 'feed', 'tick': 2, 'payload': 'ready'},
                    {'id': 'late', 'channel': 'feed', 'tick': 3, 'payload': 'later'}]
        self.assertEqual(dispatch({'subscriptions': subscriptions, 'messages': messages})['envelopes'],
                         [{'message': 'first', 'recipient': 'A', 'payload': 'ready'}])
