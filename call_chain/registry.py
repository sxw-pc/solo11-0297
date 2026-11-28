"""Exact type and provider matching for a single callback."""


def resolve(handlers, operation, value):
    return sorted((row for row in handlers if row['operation'] == operation
                   and row['input'] == value['type'] and row['enabled']),
                  key=lambda row: (row['rank'], row['id']))


def handle(handler, value):
    command = handler['behavior']
    if command == 'integer':
        value = int(value)
    elif command == 'text':
        value = str(value)
    elif command != 'preserve':
        raise ValueError('unknown callback behavior')
    return {'type': handler['output'], 'value': value}
