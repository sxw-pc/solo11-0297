import json
from pathlib import Path
import sqlite3
import unittest
from call_chain.dispatch import initialize, invoke


class CallChainTests(unittest.TestCase):
    def setUp(self):
        self.fixture = json.loads(Path('fixtures/call-chain.json').read_text())
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        initialize(self.db)

    def test_single_callbacks_can_have_incompatible_results(self):
        results = [invoke(self.db, self.fixture['handlers'], **row) for row in self.fixture['calls']]
        self.assertEqual(results[0]['handler'], 'open-local')
        self.assertEqual(results[1]['output']['type'], 'local-code')
        self.assertEqual(results[2], {'status': 'no_handler'})

    def test_original_single_response_is_frozen(self):
        request = self.fixture['calls'][0]
        original = invoke(self.db, self.fixture['handlers'], **request)
        self.fixture['handlers'][0]['enabled'] = False
        self.assertEqual(invoke(self.db, self.fixture['handlers'], **request), original)
        new = invoke(self.db, self.fixture['handlers'], **{**request, 'request': 'Q'})
        self.assertEqual(new['handler'], 'open-canonical')
