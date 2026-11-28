from hashlib import sha256
import json
from pathlib import Path
import unittest
from message_wire.subscriber import Subscriber, exercise


class MessageWireTests(unittest.TestCase):
    def test_transmitted_bytes_and_payload(self):
        document = json.loads(Path('fixtures/message-wire.json').read_text())
        result = exercise(document)
        self.assertEqual(result['wire_bytes'], 85)
        self.assertEqual(list(result['delivered']), list('ABCDE'))
        self.assertEqual(result['anchor'], 'E')

    def test_wrong_payload_does_not_replace_anchor(self):
        reader = Subscriber()
        reader.accept('A', b'La', sha256(b'a').hexdigest())
        with self.assertRaisesRegex(ValueError, 'digest'):
            reader.accept('B', b'Lb', sha256(b'c').hexdigest())
        self.assertEqual(reader.anchor, ('A', b'a'))
        self.assertNotIn('B', reader.delivered)
