"""Choose a replica and emit its ordered retained checkpoint."""
from .replica import checkpoints


def promote(document):
    candidates = [(row['replica'], checkpoints(row['records'])) for row in document['replicas'] if row['ready']]
    if not candidates:
        return {'leader': None, 'records': []}
    name, head = min(candidates, key=lambda item: (-max(item[1], default=-1), item[0]))
    return {'leader': name, 'records': [[seq, head[seq]] for seq in sorted(head)]}
