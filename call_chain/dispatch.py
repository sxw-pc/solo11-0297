"""Invoke one real synthetic handler and preserve its first response."""
import json
from .registry import handle, resolve


def initialize(db):
    db.execute('CREATE TABLE IF NOT EXISTS calls (request TEXT PRIMARY KEY, input TEXT NOT NULL, result TEXT NOT NULL)')


def invoke(db, handlers, request, operation, value):
    current = json.dumps({'operation': operation, 'value': value}, sort_keys=True)
    prior = db.execute('SELECT input, result FROM calls WHERE request=?', (request,)).fetchone()
    if prior:
        if prior[0] != current:
            raise ValueError('request changed')
        return json.loads(prior[1])
    candidates = resolve(handlers, operation, value)
    if not candidates:
        return {'status': 'no_handler'}
    handler = candidates[0]
    result = {'status': 'called', 'handler': handler['id'], 'output': handle(handler, value['value'])}
    with db:
        db.execute('INSERT INTO calls VALUES (?,?,?)', (request, current, json.dumps(result, sort_keys=True)))
    return result
