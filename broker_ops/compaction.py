"""Retain the most recent record for each key."""
from .segments import records


def compact(document):
    latest = {}
    for row in records(document['records']):
        latest[row['key']] = row
    return {'records': sorted(latest.values(), key=lambda row: row['offset'])}
