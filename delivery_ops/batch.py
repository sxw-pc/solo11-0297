"""FIFO whole-batch processing and duty-signed partial recovery.

Two entry points share the same real balance path (:func:`delivery_ops.handler.apply`):

* :func:`process` keeps the original FIFO semantics: every message is applied in
  receipt order and, if a single step is impossible, the whole batch is
  quarantined with the balance untouched.
* :func:`recover` runs a recovery contract against a quarantined batch.  The
  flow duty may sign a full cleanup contract (all items must run in one atomic
  transaction); the balance-protection lead may sign a reserved-balance
  contract (largest feasible subset whose closing balance reaches the reserve).

Plans are never approved from per-item trial runs against the original balance
or from the final net delta: every candidate sequence is replayed step by step
through the real handler, and only a fully executable sequence is committed.
"""
from itertools import combinations, permutations

from .handler import apply

MAX_BATCH = 8
CONTRACT_KINDS = ('full', 'reserved')


class RecoveryInterrupted(RuntimeError):
    """Raised by a test/operator hook that kills the run before close."""


def _validate(document):
    messages = document['messages']
    if len(messages) > MAX_BATCH:
        raise ValueError(f'a quarantined batch holds at most {MAX_BATCH} messages')
    ids = [item['id'] for item in messages]
    if len(ids) != len(set(ids)):
        raise ValueError('quarantined message ids must be unique')
    by_id = {item['id']: item for item in messages}
    fixed = [item['id'] for item in messages if not item.get('movable')]
    precedence = []
    for pair in document.get('before', []):
        if len(pair) != 2 or pair[0] not in by_id or pair[1] not in by_id:
            raise ValueError(f'unknown precedence pair {pair!r}')
        precedence.append(tuple(pair))
    contract = document.get('contract') or {}
    kind = contract.get('kind', 'full')
    if kind not in CONTRACT_KINDS:
        raise ValueError(f'unknown recovery contract kind {kind!r}')
    reserve = contract.get('reserve')
    if kind == 'reserved' and not isinstance(reserve, int):
        raise ValueError('reserved contract requires an integer reserve balance')
    return messages, ids, by_id, fixed, precedence, kind, reserve


def _is_legal(sequence, fixed, precedence):
    """Movable messages may be inserted anywhere; fixed messages keep order.

    Explicit precedence pairs remain binding whenever both endpoints are
    selected, including pairs involving movable messages (e.g. A before B).
    """
    positions = [sequence.index(item_id) for item_id in fixed if item_id in sequence]
    if positions != sorted(positions):
        return False
    index = {item_id: pos for pos, item_id in enumerate(sequence)}
    return all(
        index[earlier] < index[later]
        for earlier, later in precedence
        if earlier in index and later in index
    )


def _run(sequence, by_id, start_balance):
    """Replay a candidate through the real handler; None means infeasible."""
    current = start_balance
    steps = []
    for item_id in sequence:
        try:
            current = apply(current, by_id[item_id])
        except ValueError:
            return None
        steps.append({'id': item_id, 'balance': current})
    return steps


def _iter_candidates(ids, signed):
    if signed is not None:
        if set(signed) != set(ids) or len(signed) != len(ids):
            raise ValueError('signed order must name every quarantined message once')
        yield list(signed)
    for candidate in permutations(sorted(ids)):
        yield list(candidate)


def _plan_full(ids, fixed, precedence, by_id, start_balance, signed):
    saw_infeasible_legal_order = False
    for sequence in _iter_candidates(ids, signed):
        if not _is_legal(sequence, fixed, precedence):
            if signed is not None:
                return {'ok': False, 'code': 'illegal_order',
                        'reason': 'signed order breaks a surviving precedence'}
            continue
        steps = _run(sequence, by_id, start_balance)
        if steps is not None:
            return {'ok': True, 'order': sequence, 'steps': steps,
                    'balance': steps[-1]['balance'] if steps else start_balance}
        saw_infeasible_legal_order = True
    if saw_infeasible_legal_order:
        return {'ok': False, 'code': 'balance_out_of_range',
                'reason': 'no legal order keeps the balance inside every step limit'}
    return {'ok': False, 'code': 'illegal_order',
            'reason': 'no legal order satisfies the surviving precedence relations'}


def _ordered_candidates(selected, signed, fixed, precedence):
    if signed is None:
        return [list(order) for order in permutations(sorted(selected))]
    signed_subset = [item_id for item_id in signed if item_id in selected]
    if set(signed_subset) != set(selected) or not _is_legal(signed_subset, fixed, precedence):
        return None
    candidates = [signed_subset]
    candidates += [
        list(order)
        for order in permutations(sorted(selected))
        if list(order) != signed_subset
    ]
    return candidates


def _plan_reserved(ids, fixed, precedence, by_id, start_balance, reserve, signed):
    saw_legal_order = False
    # Largest feasible scope first; within a size, subsets are tried by id.
    for size in range(len(ids), 0, -1):
        for subset in combinations(sorted(ids), size):
            candidates = _ordered_candidates(list(subset), signed, fixed, precedence)
            if candidates is None:
                if size == len(ids):
                    return {'ok': False, 'code': 'illegal_order',
                            'reason': 'signed order breaks a surviving precedence'}
                continue
            for sequence in candidates:
                if not _is_legal(sequence, fixed, precedence):
                    continue
                saw_legal_order = True
                steps = _run(sequence, by_id, start_balance)
                if steps is None:
                    continue
                if steps[-1]['balance'] >= reserve:
                    return {'ok': True, 'order': sequence, 'steps': steps,
                            'balance': steps[-1]['balance']}
    if saw_legal_order:
        return {'ok': False, 'code': 'reserve_unreachable',
                'reason': 'no feasible scope reaches the reserved closing balance'}
    return {'ok': False, 'code': 'illegal_order',
            'reason': 'no legal order satisfies the surviving precedence relations'}


def _failure(document, plan, ledger, batch_id, kind, reserve):
    result = {
        'ok': False,
        'code': plan['code'],
        'reason': plan['reason'],
        'balance': document['balance'],
        'processed': [],
        'quarantined': [item['id'] for item in document['messages']],
        'contract': {'kind': kind},
        'batch_id': batch_id,
    }
    if kind == 'reserved':
        result['contract']['reserve'] = reserve
    if ledger is not None:
        # No begin() happened for a refused contract: the journal is untouched.
        result['journal_balance'] = (
            ledger.balance if ledger.balance is not None else document['balance']
        )
    return result


def _success(current, executed, quarantined, steps, kind, reserve, batch_id, journal_balance=None):
    result = {
        'ok': True,
        'balance': current,
        'processed': executed,
        'quarantined': quarantined,
        'steps': steps,
        'contract': {'kind': kind},
        'batch_id': batch_id,
    }
    if kind == 'reserved':
        result['contract']['reserve'] = reserve
    if journal_balance is not None:
        result['journal_balance'] = journal_balance
    return result


def recover(document, ledger=None):
    """Find and execute one recovery flow permitted by the signed contract."""
    messages, ids, by_id, fixed, precedence, kind, reserve = _validate(document)
    start_balance = document['balance']
    signed = (document.get('contract') or {}).get('order')
    batch_id = document.get('batch_id')

    if kind == 'full':
        plan = _plan_full(ids, fixed, precedence, by_id, start_balance, signed)
    else:
        plan = _plan_reserved(ids, fixed, precedence, by_id, start_balance, reserve, signed)
    if not plan['ok']:
        return _failure(document, plan, ledger, batch_id, kind, reserve)

    order = plan['order']
    quarantined = [item_id for item_id in ids if item_id not in order]
    if ledger is not None:
        if batch_id is None:
            raise ValueError('ledger recovery requires a batch_id')
        ledger.begin(batch_id, f'recover:{kind}', start_balance, order)

    # Re-execute every step through the real handler and journal it at once,
    # so a handler limit change cannot be hidden by the precomputed plan.
    current = start_balance
    executed = []
    try:
        for item_id in order:
            current = apply(current, by_id[item_id])
            executed.append(item_id)
            if ledger is not None:
                ledger.step(batch_id, item_id, current)
        if document.get('fail_before_close'):
            raise RecoveryInterrupted('injected outage before the recovery could close')
    except RecoveryInterrupted:
        if ledger is not None:
            ledger.rollback(batch_id)
        raise
    except ValueError as error:
        # Live handler refused a step the replay accepted: leave no
        # half-success and report the contract as unsatisfiable this shift.
        if ledger is not None:
            ledger.rollback(batch_id)
        return _failure(document, {'code': 'balance_out_of_range', 'reason': str(error)},
                        ledger, batch_id, kind, reserve)

    if ledger is None:
        return _success(current, executed, quarantined, plan['steps'], kind, reserve, batch_id)
    closed = ledger.close(batch_id, current, executed, quarantined)
    return _success(current, executed, quarantined, closed['steps'], kind, reserve,
                    batch_id, journal_balance=current)


def process(document, ledger=None):
    """Original FIFO whole-batch entry; quarantine everything on first failure."""
    original = document['balance']
    current = original
    queue = document['messages']
    try:
        for item in queue:
            current = apply(current, item)
    except ValueError:
        if ledger is not None:
            batch_id = document.get('batch_id')
            if batch_id is None:
                raise ValueError('ledger processing requires a batch_id')
            ledger.begin(batch_id, 'fifo', original, [])
            ledger.close(batch_id, original, [], [item['id'] for item in queue])
        return {'balance': original, 'processed': [],
                'quarantined': [item['id'] for item in queue]}
    if ledger is None:
        return {'balance': current, 'processed': [item['id'] for item in queue],
                'quarantined': []}
    batch_id = document.get('batch_id')
    if batch_id is None:
        raise ValueError('ledger processing requires a batch_id')
    ledger.begin(batch_id, 'fifo', original, [item['id'] for item in queue])
    running = original
    for item in queue:
        running = apply(running, item)
        ledger.step(batch_id, item['id'], running)
    ledger.close(batch_id, current, [item['id'] for item in queue], [])
    return {'balance': current, 'journal_balance': current,
            'processed': [item['id'] for item in queue], 'quarantined': []}


def history(document, ledger):
    """Return the committed journal records of a batch, balances as confirmed."""
    return {'batch_id': document['batch_id'], 'entries': ledger.history(document['batch_id'])}
