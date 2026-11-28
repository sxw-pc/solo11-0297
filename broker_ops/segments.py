"""Validate ordered synthetic broker segments before range operations."""


def records(rows):
    indexed = {}
    for row in rows:
        offset = row['offset']
        if type(offset) is not int or offset < 0 or offset in indexed:
            raise ValueError('invalid or duplicate offset')
        indexed[offset] = row
    return [indexed[offset] for offset in sorted(indexed)]
