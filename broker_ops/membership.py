"""Validate partition membership changes for a local consumer group."""


def members(rows):
    result = {}
    for row in rows:
        if not row['member'] or row['member'] in result or not row['topics']:
            raise ValueError('invalid or duplicate member')
        result[row['member']] = frozenset(row['topics'])
    return result
