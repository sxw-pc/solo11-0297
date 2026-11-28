"""Decode actual record bytes and keep one local reconstruction anchor."""
from hashlib import sha256
from .publisher import plans


class Subscriber:
    def __init__(self):
        self.anchor = None
        self.delivered = {}

    def accept(self, key, frame, expected_digest):
        if not frame or frame[0] != ord('L'):
            raise ValueError('unknown frame command')
        payload = frame[1:]
        if sha256(payload).hexdigest() != expected_digest:
            raise ValueError('payload digest mismatch')
        if key in self.delivered and self.delivered[key] != payload:
            raise ValueError('message identity changed')
        self.anchor = key, payload
        self.delivered[key] = payload
        return payload


def exercise(document):
    messages = [(item['key'], bytes.fromhex(item['hex'])) for item in document['messages']]
    expected = {key: sha256(payload).hexdigest() for key, payload in messages}
    reader = Subscriber()
    transmitted = plans(messages)
    for key, frame in transmitted:
        reader.accept(key, frame, expected[key])
    return {'wire_bytes': sum(len(frame) for _, frame in transmitted),
            'frames': {key: frame.hex() for key, frame in transmitted},
            'delivered': {key: value.hex() for key, value in reader.delivered.items()},
            'anchor': reader.anchor[0] if reader.anchor else None}
