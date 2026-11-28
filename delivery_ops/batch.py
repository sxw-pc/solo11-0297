"""Apply a FIFO message batch or quarantine it as one unit."""
from .handler import apply


def process(document):
    original = document['balance']
    current = original
    queue = document['messages']
    try:
        for item in queue:
            current = apply(current, item)
    except ValueError:
        return {'balance': original, 'processed': [], 'quarantined': [item['id'] for item in queue]}
    return {'balance': current, 'processed': [item['id'] for item in queue], 'quarantined': []}
