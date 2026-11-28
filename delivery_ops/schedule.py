"""Resolve the current scheduled release interval for a synthetic message."""


def schedule(rows):
    current = {}
    for row in rows:
        key = row['message']
        if row['due'] >= row['expires'] or row['revision'] < 1:
            raise ValueError('invalid release interval')
        if key not in current or current[key]['revision'] < row['revision']:
            current[key] = row
        elif current[key]['revision'] == row['revision'] and current[key] != row:
            raise ValueError('schedule revision collision')
    return list(current.values())
