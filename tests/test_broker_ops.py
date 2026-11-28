import unittest

from broker_ops.assignment import assign
from broker_ops.backpressure import allow
from broker_ops.compaction import compact
from broker_ops.promotion import promote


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

    def test_promotion_uses_freshest_ready_replica(self):
        a = {'replica': 'a', 'ready': True, 'records': [{'sequence': 0, 'value': 'sent'}]}
        b = {'replica': 'b', 'ready': False, 'records': [{'sequence': 1, 'value': 'staged'}]}
        document = {'replicas': [a, b]}
        self.assertEqual(promote(document)['leader'], 'a')
        b['ready'] = True
        self.assertEqual(promote(document), {'leader': 'b', 'records': [[1, 'staged']]})

    def test_send_allowance_is_debited_once_per_accepted_message(self):
        document = {'credits': {'a': 4}, 'messages': [{'producer': 'a', 'units': 3, 'id': 'first'},
                                                     {'producer': 'a', 'units': 2, 'id': 'held'}]}
        self.assertEqual(allow(document), {'results': [{'message': 'first', 'accepted': True},
                                                       {'message': 'held', 'accepted': False}], 'left': {'a': 1}})
