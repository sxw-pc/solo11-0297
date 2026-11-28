"""Apply a fixed per-producer send allowance to a synthetic input batch."""
from .credits import charge


def allow(document):
    left = dict(document['credits'])
    results = []
    for message in document['messages']:
        name = message['producer']
        cost = charge(message)
        accepted = left.get(name, 0) >= cost
        if accepted:
            left[name] -= cost
        results.append({'message': message['id'], 'accepted': accepted})
    return {'results': results, 'left': left}
