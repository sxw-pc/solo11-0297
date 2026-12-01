"""Exact type and provider matching for a single callback.

The legacy :func:`resolve` / :func:`handle` pair serves one request at a
time: operation + input type + enabled flag, ordered by ``(rank, id)``.  That
behaviour is frozen because the original per-call fixture and its receipts
depend on it.

The open-chain layer adds the dimensions the full 开单链 needs:

* an opener *announces* every ``(type, namespace)`` handle it may return
  before the request is accepted (a declaration, never a receipt);
* the synthetic business party picks the concrete namespace while the opener
  is actually executed;
* terminal callbacks (看板 ``board`` / 记载 ``journal``) are matched by the
  *actual* handle's type **and** namespace, so a 北 receipt can never be
  joined to a 南 handle even when the JSON type and value are identical;
* registry availability decides the commitment a whole case can be given
  before the opener is ever called.
"""


ENDPOINTS = ("board", "journal")

# Two independent business authorizations over the same initial registry and
# the same ``007`` input.  A chain open must name exactly one.
AUTH_NUMERIC = "numeric"      # 班组实数报工: fixed integer handle, full route pre-covered
AUTH_PRESERVE = "preserve"    # 票据岗原码保留: original code may be staged as a voucher


class ChainRefused(ValueError):
    """A chain commitment or terminal binding cannot be honoured.

    ``code`` is a stable machine-readable refusal code; ``details`` carry the
    evidence.  Raising it never leaves a partial chain committed: callers
    validate before the transaction and roll back on failure.
    """

    def __init__(self, code, **details):
        super().__init__(code)
        self.code = code
        self.details = details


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


# ---------------------------------------------------------------------------
# Namespace and declaration support
# ---------------------------------------------------------------------------

def namespaces(handler):
    """Namespaces a handler can serve/return.

    Handlers without an explicit ``namespaces`` list are namespace-agnostic
    (the legacy single-call world).  Chain handlers always declare theirs.
    """
    declared = handler.get('namespaces')
    if declared is None:
        return [None]
    if not isinstance(declared, list) or not declared or not all(
            isinstance(ns, str) and ns for ns in declared):
        raise ChainRefused('invalid_namespace_declaration', handler=handler.get('id'))
    return list(declared)


def branch(handler, namespace):
    """One possible actual handle shape an opener may publish."""
    return {'type': handler['output'], 'namespace': namespace}


def announce_openers(handlers, value):
    """Publish the possible return types/namespaces for an open request.

    Pure selection over the current registry: no callback is executed and no
    receipt is written.  The scheduler therefore learns the *set* of possible
    handles but not the namespace the synthetic business will choose at
    execution time.
    """
    announcement = []
    for row in resolve(handlers, 'open', value):
        announcement.append({
            'handler': row['id'],
            'rank': row['rank'],
            'authorization': row.get('authorization'),
            'possible': [branch(row, ns) for ns in namespaces(row)],
        })
    return announcement


def authorized_opener(handlers, value, authorization):
    """Select the single opener contracted by a business authorization."""
    if authorization not in (AUTH_NUMERIC, AUTH_PRESERVE):
        raise ChainRefused('unknown_authorization', authorization=authorization)
    matches = [row for row in resolve(handlers, 'open', value)
               if row.get('authorization') == authorization]
    if not matches:
        raise ChainRefused('no_authorized_opener',
                           authorization=authorization, input=value.get('type'))
    return matches[0]


def terminal_handler(handlers, endpoint, handle):
    """Find the current enabled terminal callback for an actual handle.

    Matching is exact on operation, input type (the handle's declared type)
    and namespace.  Type-only matching is deliberately insufficient.
    """
    candidates = [
        row for row in resolve(handlers, endpoint,
                               {'type': handle['type'], 'value': handle.get('value')})
        if handle.get('namespace') in namespaces(row)
    ]
    return candidates[0] if candidates else None


def route_status(handlers, handle):
    """Current feasibility of both terminal endpoints for one handle."""
    routes = {}
    for endpoint in ENDPOINTS:
        chosen = terminal_handler(handlers, endpoint, handle)
        routes[endpoint] = {
            'ready': chosen is not None,
            'handler': chosen['id'] if chosen is not None else None,
        }
    return routes


def route_for_branch(handlers, candidate):
    """Check the two terminal routes for one announced branch."""
    routes = route_status(handlers, candidate)
    return {
        'branch': {'type': candidate['type'], 'namespace': candidate['namespace']},
        'routes': routes,
        'complete': all(routes[endpoint]['ready'] for endpoint in ENDPOINTS),
    }


def preflight(handlers, opener):
    """Cover every result the opener announced.

    The fixed numeric commitment may only be signed when *every* branch the
    opener is allowed to return already has both terminal routes ready.  A
    single uncovered branch refuses the whole case before the opener runs.
    """
    checked = [route_for_branch(handlers, branch(opener, ns))
               for ns in namespaces(opener)]
    missing = [
        {'type': item['branch']['type'], 'namespace': item['branch']['namespace'],
         'endpoint': endpoint}
        for item in checked for endpoint in ENDPOINTS
        if not item['routes'][endpoint]['ready']
    ]
    return {
        'opener': opener['id'],
        'authorization': opener.get('authorization'),
        'branches': checked,
        'missing': missing,
        'ready': not missing,
    }


def set_enabled(handlers, handler_id, enabled):
    """Legally change callback registration; returns the mutated row."""
    for row in handlers:
        if row.get('id') == handler_id:
            row['enabled'] = bool(enabled)
            return row
    raise ChainRefused('unknown_handler', handler=handler_id)
