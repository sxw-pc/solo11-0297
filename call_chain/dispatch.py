"""Invoke one real synthetic handler and preserve its first response.

Two layers live here:

* :func:`invoke` is the original single-request entry.  It runs the first
  matching :func:`call_chain.registry.resolve` callback and freezes the first
  successful receipt in the ``calls`` table; its wire behaviour is unchanged.
* the open-chain layer (``open_case`` / ``settle_case`` / ``inspect_case``)
  wires one real opener execution to two real terminal executions through one
  shared actual handle.  All chain state lives in local SQLite and every
  formal completion is an atomic, idempotent receipt binding the original
  input, the actual handle and both terminal results.
"""

import json

from . import registry
from .registry import (
    AUTH_NUMERIC,
    AUTH_PRESERVE,
    ChainRefused,
    announce_openers,
    authorized_opener,
    handle as run_handler,
    preflight,
    route_status,
    terminal_handler,
)

# Endpoints that must each genuinely办理 once for a formal completion.
ENDPOINTS = registry.ENDPOINTS


def initialize(db):
    db.execute('CREATE TABLE IF NOT EXISTS calls ('
                'request TEXT PRIMARY KEY, input TEXT NOT NULL, result TEXT NOT NULL)')
    db.executescript(
        """
        CREATE TABLE IF NOT EXISTS chain_cases (
            case_id TEXT PRIMARY KEY,
            request TEXT NOT NULL,
            authorization TEXT NOT NULL,
            opener_id TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'open',
            handle TEXT NOT NULL,
            announced TEXT NOT NULL,
            routes_at_open TEXT NOT NULL,
            open_result TEXT NOT NULL,
            open_view TEXT NOT NULL,
            staging_token TEXT,
            created_seq INTEGER NOT NULL,
            completed_seq INTEGER
        );
        CREATE TABLE IF NOT EXISTS staging_vouchers (
            token TEXT PRIMARY KEY,
            case_id TEXT NOT NULL UNIQUE,
            authorization TEXT NOT NULL,
            voucher TEXT NOT NULL,
            created_seq INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS terminal_receipts (
            case_id TEXT NOT NULL,
            endpoint TEXT NOT NULL,
            handler_id TEXT NOT NULL,
            receipt TEXT NOT NULL,
            created_seq INTEGER NOT NULL,
            PRIMARY KEY (case_id, endpoint)
        );
        CREATE TABLE IF NOT EXISTS chain_completions (
            case_id TEXT PRIMARY KEY,
            completion TEXT NOT NULL,
            created_seq INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS chain_seq (
            name TEXT PRIMARY KEY,
            next_value INTEGER NOT NULL
        );
        """
    )


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'))


def _next_seq(db, name='chain'):
    db.execute(
        'INSERT INTO chain_seq(name, next_value) VALUES (?, 1) '
        'ON CONFLICT(name) DO UPDATE SET next_value = next_value + 1',
        (name,))
    return db.execute('SELECT next_value FROM chain_seq WHERE name=?', (name,)).fetchone()[0]


# ---------------------------------------------------------------------------
# Original single-call path (behaviour preserved)
# ---------------------------------------------------------------------------

def invoke(db, handlers, request, operation, value):
    current = json.dumps({'operation': operation, 'value': value}, sort_keys=True)
    prior = db.execute('SELECT input, result FROM calls WHERE request=?', (request,)).fetchone()
    if prior:
        if prior[0] != current:
            raise ValueError('request changed')
        return json.loads(prior[1])
    candidates = registry.resolve(handlers, operation, value)
    if not candidates:
        return {'status': 'no_handler'}
    handler = candidates[0]
    result = {'status': 'called', 'handler': handler['id'],
              'output': run_handler(handler, value['value'])}
    with db:
        db.execute('INSERT INTO calls VALUES (?,?,?)', (request, current, json.dumps(result, sort_keys=True)))
    return result


# ---------------------------------------------------------------------------
# Open chain: declaration, opening under an authorization, settlement
# ---------------------------------------------------------------------------

def declare_open(handlers, operation='open', value=None):
    """Publish the possible handles before accepting an open request.

    This is a pure announcement read: it executes nothing and persists
    nothing.  The result is what the registry currently promises; later
    registration changes do not rewrite a case's stored announcement.
    """
    if value is None:
        value = {'type': 'code', 'value': '007'}
    if operation != 'open':
        raise ChainRefused('unsupported_declaration_operation', operation=operation)
    return announce_openers(handlers, value)


def _staging_voucher(case_id, authorization, opener_id, request, handle):
    token = f'STG-{case_id}'
    voucher = {
        'token': token,
        'kind': 'original-code-staging',
        'case_id': case_id,
        'authorization': authorization,
        'opener': opener_id,
        'request': request,
        'handle': handle,
        'meaning': 'Only proves that the original-code handle was actually obtained; '
                   'it is not a terminal completion and must not be reported as one.',
    }
    return token, voucher


def open_case(db, handlers, case_id, operation, value, *, authorization, choose):
    """Run one real opener under a business authorization.

    ``choose`` is the namespace the synthetic business party selects while
    the opener executes; it must be one of the namespaces the opener announced
    before acceptance.  The scheduler never sees this choice early.

    Idempotent per ``case_id``: a repeated open with the same original request
    returns the first open view (and the same staging voucher) instead of
    running the opener or minting a replacement case.
    """
    if not isinstance(case_id, str) or not case_id.strip():
        raise ChainRefused('invalid_case_id')
    if authorization not in (AUTH_NUMERIC, AUTH_PRESERVE):
        raise ChainRefused('unknown_authorization', authorization=authorization)
    request = {'operation': operation, 'value': value}
    request_json = encode(request)

    existing = db.execute('SELECT request, authorization, open_view FROM chain_cases '
                          'WHERE case_id=?', (case_id,)).fetchone()
    if existing is not None:
        if existing[0] != request_json or existing[1] != authorization:
            raise ChainRefused('case_request_conflict', case_id=case_id)
        return json.loads(existing[2])

    if operation != 'open':
        raise ChainRefused('unsupported_operation', operation=operation)

    opener = authorized_opener(handlers, value, authorization)
    announced = announce_openers(handlers, value)
    my_announcement = next(item for item in announced if item['handler'] == opener['id'])
    possible = my_announcement['possible']
    declared_namespaces = [item['namespace'] for item in possible]

    if choose not in declared_namespaces:
        # The business cannot pick a namespace the callback never announced.
        raise ChainRefused('namespace_not_declared', case_id=case_id, opener=opener['id'],
                           chosen=choose, declared=declared_namespaces)

    # Commitment boundary 1 - fixed numeric report: every announced branch
    # must already have both terminal routes.  This check (and its refusal)
    # happens before the opener callback is invoked and before any row exists.
    if authorization == AUTH_NUMERIC:
        plan = preflight(handlers, opener)
        if not plan['ready']:
            raise ChainRefused('commitment_route_incomplete', case_id=case_id,
                               authorization=authorization, opener=opener['id'],
                               missing=plan['missing'], branches=plan['branches'])

    # The synthetic business chooses the concrete namespace at execution time;
    # only now does the scheduler learn the actual handle.
    output = run_handler(opener, value['value'])
    actual = {'type': output['type'], 'namespace': choose, 'value': output['value']}
    if actual['type'] not in {item['type'] for item in possible}:
        raise ChainRefused('opener_returned_undeclared_type', case_id=case_id,
                          opener=opener['id'], actual_type=actual['type'])

    routes_at_open = route_status(handlers, actual)

    staged = authorization == AUTH_PRESERVE
    status = 'staged' if staged else 'opened'
    view = {
        'status': status,
        'case_id': case_id,
        'authorization': authorization,
        'opener': opener['id'],
        'announced': possible,
        'handle': actual,
        'open_result': {'handler': opener['id'], 'output': output},
        'routes_at_open': routes_at_open,
        'staging': None,
    }

    with db:
        seq = _next_seq(db)
        token = None
        voucher = None
        if staged:
            token, voucher = _staging_voucher(
                case_id, authorization, opener['id'], request, actual)
            view['staging'] = voucher
        db.execute(
            'INSERT INTO chain_cases (case_id, request, authorization, opener_id, status, '
            'handle, announced, routes_at_open, open_result, open_view, staging_token, '
            'created_seq) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)',
            (case_id, request_json, authorization, opener['id'], view['status'],
             encode(actual), encode(possible), encode(routes_at_open),
             encode({'handler': opener['id'], 'output': output}),
             encode(view), token, seq))
        if voucher is not None:
            db.execute(
                'INSERT INTO staging_vouchers (token, case_id, authorization, voucher, created_seq) '
                'VALUES (?,?,?,?,?)',
                (token, case_id, authorization, encode(voucher), seq))
    return view


def _default_deliver(endpoint, handler, handle):
    """Real terminal callback execution; the reply carries the handle namespace."""
    output = run_handler(handler, handle['value'])
    return {'type': output['type'], 'namespace': handle['namespace'], 'value': output['value']}


def _validate_terminal_reply(handle, endpoint, reply):
    if not isinstance(reply, dict):
        raise ChainRefused('invalid_terminal_reply', endpoint=endpoint, reply=repr(reply))
    if reply.get('type') != handle['type']:
        raise ChainRefused('terminal_type_mismatch', endpoint=endpoint,
                          expected_type=handle['type'], actual_type=reply.get('type'))
    if reply.get('namespace') != handle['namespace']:
        # Same type and value across 北/南 is exactly the forbidden merge.
        raise ChainRefused('terminal_namespace_mismatch', endpoint=endpoint,
                           expected_namespace=handle['namespace'],
                           actual_namespace=reply.get('namespace'),
                           type=handle['type'], value=handle['value'])
    actual_value = reply.get('value')
    if actual_value != handle['value'] or type(actual_value) is not type(handle['value']):
        raise ChainRefused('terminal_handle_value_mismatch', endpoint=endpoint,
                           expected_value=handle['value'], actual_value=actual_value)
    return True


def settle_case(db, handlers, case_id, deliver=None):
    """Honestly run both terminals against the case's one actual handle.

    Both current terminal handlers are resolved before either runs; every
    reply is checked against the actual handle's type/namespace/value; the
    two receipts and the formal completion are committed in one transaction.
    A refusal leaves no terminal receipt and no completion (no partial
    completion, no board-first/journal-failed ordering).

    A completed case replays its frozen completion without re-running any
    callback, so later registry changes cannot alter the original verdict.
    """
    row = db.execute(
        'SELECT request, authorization, opener_id, handle, open_result, open_view '
        'FROM chain_cases WHERE case_id=?', (case_id,)).fetchone()
    if row is None:
        raise ChainRefused('unknown_case', case_id=case_id)

    prior_completion = db.execute(
        'SELECT completion FROM chain_completions WHERE case_id=?', (case_id,)).fetchone()
    if prior_completion is not None:
        completion = json.loads(prior_completion[0])
        completion['replayed'] = True
        return completion

    request = json.loads(row[0])
    authorization = row[1]
    opener_id = row[2]
    handle = json.loads(row[3])
    open_result = json.loads(row[4])

    # Resolve both endpoints against the CURRENT registry first.  A missing
    # capability blocks submission before any terminal callback executes.
    chosen = {}
    for endpoint in ENDPOINTS:
        handler = terminal_handler(handlers, endpoint, handle)
        if handler is None:
            raise ChainRefused('terminal_unavailable', case_id=case_id, endpoint=endpoint,
                               handle=handle)
        chosen[endpoint] = handler

    deliver = deliver or _default_deliver
    terminal_results = {}
    receipts = {}
    for endpoint in ENDPOINTS:
        handler = chosen[endpoint]
        reply = deliver(endpoint, handler, handle)
        _validate_terminal_reply(handle, endpoint, reply)
        receipt = {'type': reply['type'], 'namespace': reply['namespace'], 'value': reply['value']}
        receipts[endpoint] = {'handler': handler['id'], 'receipt': receipt}
        terminal_results[endpoint] = {'handler': handler['id'], 'output': receipt}

    voucher_row = db.execute(
        'SELECT voucher FROM staging_vouchers WHERE case_id=?', (case_id,)).fetchone()
    staging = json.loads(voucher_row[0]) if voucher_row is not None else None

    completion = {
        'status': 'completed',
        'case_id': case_id,
        'authorization': authorization,
        'request': request,
        'opener': opener_id,
        'handle': handle,
        'open_result': open_result,
        'terminals': terminal_results,
        'staging': staging,
    }

    with db:
        for endpoint in ENDPOINTS:
            item = receipts[endpoint]
            db.execute(
                'INSERT INTO terminal_receipts (case_id, endpoint, handler_id, receipt, created_seq) '
                'VALUES (?,?,?,?,?)',
                (case_id, endpoint, item['handler'], encode(item['receipt']), _next_seq(db)))
        completion_seq = _next_seq(db)
        db.execute('INSERT INTO chain_completions (case_id, completion, created_seq) VALUES (?,?,?)',
                   (case_id, encode(completion), completion_seq))
        db.execute('UPDATE chain_cases SET status=?, completed_seq=? WHERE case_id=?',
                   ('completed', completion_seq, case_id))
    return completion


def inspect_case(db, handlers, case_id):
    """Read back one case with both the opening-time and current feasibility.

    ``routes_at_open`` is the immutable snapshot taken when the opener really
    ran; ``routes_now`` is what the current registry can actually办理.  The
    two must not be conflated when callbacks are later disabled or added.
    """
    row = db.execute(
        'SELECT case_id, request, authorization, opener_id, status, handle, announced, '
        'routes_at_open, open_result, staging_token, created_seq, completed_seq, open_view '
        'FROM chain_cases WHERE case_id=?', (case_id,)).fetchone()
    if row is None:
        raise ChainRefused('unknown_case', case_id=case_id)
    (case_id, request_json, authorization, opener_id, status, handle_json, announced_json,
     routes_open_json, open_result_json, token, created_seq, completed_seq,
     open_view_json) = row

    terminal_rows = db.execute(
        'SELECT endpoint, handler_id, receipt FROM terminal_receipts WHERE case_id=? '
        'ORDER BY endpoint', (case_id,)).fetchall()
    terminals = {endpoint: {'handler': handler_id, 'receipt': json.loads(receipt)}
                 for endpoint, handler_id, receipt in terminal_rows}

    completion_row = db.execute(
        'SELECT completion FROM chain_completions WHERE case_id=?', (case_id,)).fetchone()
    completion = json.loads(completion_row[0]) if completion_row else None

    voucher = None
    if token is not None:
        voucher_row = db.execute('SELECT voucher FROM staging_vouchers WHERE token=?',
                                 (token,)).fetchone()
        voucher = json.loads(voucher_row[0]) if voucher_row else None

    handle = json.loads(handle_json)
    routes_now = route_status(handlers, handle)
    return {
        'case_id': case_id,
        'status': status,
        'completed': completion is not None,
        'authorization': authorization,
        'request': json.loads(request_json),
        'opener': opener_id,
        'announced': json.loads(announced_json),
        'handle': handle,
        'open_result': json.loads(open_result_json),
        'routes_at_open': json.loads(routes_open_json),
        'routes_now': routes_now,
        'completable_now': all(routes_now[endpoint]['ready'] for endpoint in ENDPOINTS),
        'staging': voucher,
        'staging_token': token,
        'terminal_receipts': terminals,
        'completion': completion,
        'created_seq': created_seq,
        'completed_seq': completed_seq,
        'open_view': json.loads(open_view_json),
    }


def fetch_staging(db, token):
    row = db.execute('SELECT voucher FROM staging_vouchers WHERE token=?', (token,)).fetchone()
    if row is None:
        raise ChainRefused('unknown_staging', token=token)
    return json.loads(row[0])


def list_cases(db):
    return [row[0] for row in db.execute(
        'SELECT case_id FROM chain_cases ORDER BY created_seq, case_id')]


def chain_counts(db):
    return {
        'calls': db.execute('SELECT COUNT(*) FROM calls').fetchone()[0],
        'cases': db.execute('SELECT COUNT(*) FROM chain_cases').fetchone()[0],
        'staging': db.execute('SELECT COUNT(*) FROM staging_vouchers').fetchone()[0],
        'terminal_receipts': db.execute('SELECT COUNT(*) FROM terminal_receipts').fetchone()[0],
        'completions': db.execute('SELECT COUNT(*) FROM chain_completions').fetchone()[0],
    }
