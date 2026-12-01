"""Scripted timed drill for the full open-chain commitment timeline.

Runs a JSON scenario (handlers + ordered steps) through the real
:mod:`call_chain.dispatch` entry points against a local SQLite database and
checks every step's expected outcome.  It is the executable companion to
``tests/test_call_chain_chain.py``:

    python -B -m call_chain.drill fixtures/call-chain-drill.json drill.sqlite

Exit code 0 means every expectation held; the printed JSON report carries the
per-step trace and final table counts for inspection.
"""

import copy
import json
import sqlite3
import sys
from pathlib import Path

from . import registry
from .dispatch import (
    ChainRefused,
    chain_counts,
    initialize,
    inspect_case,
    invoke,
    open_case,
    settle_case,
)


def _navigate(value, path):
    current = value
    for part in path.split('.'):
        if isinstance(current, dict) and part in current:
            current = current[part]
        elif isinstance(current, list) and part.isdigit() and int(part) < len(current):
            current = current[int(part)]
        else:
            return (False, None)
    return (True, current)


def match_expect(envelope, expect):
    """Return a list of mismatches (empty when the expectation holds)."""
    if expect is None:
        return []
    if isinstance(expect, str):
        if expect.startswith('refused:'):
            wanted = {'ok': False, 'code': expect.split(':', 1)[1]}
        else:
            wanted = {'ok': True, 'result.status': expect}
        expect = wanted
    mismatches = []
    for path, wanted in expect.items():
        found, actual = _navigate(envelope, path)
        if not found or actual != wanted:
            mismatches.append({'path': path, 'wanted': wanted, 'actual': actual if found else '<missing>'})
    return mismatches


def _forge_deliver(handlers, forge):
    """Replace one endpoint's reply with a *real* callback receipt from the
    namespace named in the forge plan (the 南北拼用 attack)."""
    endpoint = forge['endpoint']
    namespace = forge['namespace']

    def deliver(call_endpoint, selected, handle):
        if call_endpoint == endpoint:
            forged_handle = {'type': handle['type'], 'namespace': namespace,
                            'value': handle['value']}
            source = registry.terminal_handler(handlers, endpoint, forged_handle)
            if source is None:
                raise ChainRefused('forge_source_unavailable', endpoint=endpoint,
                                    namespace=namespace, type=handle['type'])
            output = registry.handle(source, handle['value'])
            return {'type': output['type'], 'namespace': namespace, 'value': output['value']}
        from .dispatch import _default_deliver
        return _default_deliver(call_endpoint, selected, handle)

    return deliver


def run_step(db, handlers, step):
    op = step['op']
    if op == 'declare':
        announcement = registry.announce_openers(
            handlers, step.get('value') or {'type': 'code', 'value': '007'})
        result = {
            'openers': len(announcement),
            'branches': sum(len(item['possible']) for item in announcement),
            'announcement': announcement,
        }
        return {'ok': True, 'result': result}
    if op == 'legacy':
        return {'ok': True, 'result': invoke(db, handlers, **step['call'])}
    if op == 'set_enabled':
        row = registry.set_enabled(handlers, step['id'], step['enabled'])
        return {'ok': True, 'result': {'id': row['id'], 'enabled': row['enabled']}}
    if op == 'open':
        view = open_case(db, handlers, step['case'], 'open',
                         step.get('value') or {'type': 'code', 'value': '007'},
                         authorization=step['authorization'], choose=step['choose'])
        return {'ok': True, 'result': view}
    if op == 'settle':
        deliver = _forge_deliver(handlers, step['forge']) if step.get('forge') else None
        completion = settle_case(db, handlers, step['case'], deliver=deliver)
        return {'ok': True, 'result': completion}
    if op == 'inspect':
        return {'ok': True, 'result': inspect_case(db, handlers, step['case'])}
    raise ValueError(f"unknown drill op: {op}")


def run_scenario(db, scenario):
    handlers = copy.deepcopy(scenario['handlers'])
    trace = []
    all_mismatches = []
    for index, step in enumerate(scenario['steps']):
        entry = {'index': index, 'op': step['op']}
        try:
            envelope = run_step(db, handlers, step)
        except ChainRefused as error:
            envelope = {'ok': False, 'code': error.code, 'details': error.details}
        except Exception as error:  # a real defect must surface in the report
            entry.update(outcome='error', error=f'{type(error).__name__}: {error}')
            trace.append(entry)
            all_mismatches.append({'step': index, 'error': entry['error']})
            continue
        mismatches = match_expect(envelope, step.get('expect'))
        entry['outcome'] = 'matched' if not mismatches else 'expectation_mismatch'
        if not envelope.get('ok', True):
            entry['refused'] = envelope.get('code')
        if mismatches:
            entry['mismatches'] = mismatches
            all_mismatches.append({'step': index, 'mismatches': mismatches})
        # Keep the trace readable: full envelopes live in the in-process API.
        if envelope.get('ok'):
            result = envelope['result']
            if step['op'] == 'inspect':
                entry['summary'] = {
                    'case_id': result['case_id'], 'status': result['status'],
                    'handle': result['handle'], 'completable_now': result['completable_now'],
                    'routes_now': result['routes_now'],
                    'terminal_handlers': {ep: item['handler']
                                          for ep, item in result['terminal_receipts'].items()},
                    'staging_token': result['staging_token'],
                }
            elif step['op'] == 'declare':
                entry['summary'] = {'openers': result['openers'], 'branches': result['branches']}
            else:
                entry['summary'] = _compact(result)
        else:
            entry['summary'] = {'code': envelope.get('code'), 'details': envelope.get('details')}
        trace.append(entry)
    return {
        'name': scenario.get('name', 'call-chain-drill'),
        'ok': not all_mismatches,
        'mismatches': all_mismatches,
        'steps': trace,
        'counts': chain_counts(db),
    }


def _compact(value):
    if isinstance(value, dict):
        return {key: _compact(item) for key, item in value.items()
                if key not in ('announced', 'open_result', 'open_view', 'request')}
    if isinstance(value, list):
        return [_compact(item) for item in value]
    return value


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv:
        print('usage: python -B -m call_chain.drill FIXTURE [DB_SQLITE]', file=sys.stderr)
        return 2
    scenario_path = Path(argv[0])
    db_path = argv[1] if len(argv) > 1 else ':memory:'
    scenario = json.loads(scenario_path.read_text(encoding='utf-8'))
    connect = sqlite3.connect(db_path) if db_path != ':memory:' else sqlite3.connect(':memory:')
    try:
        initialize(connect)
        report = run_scenario(connect, scenario)
    finally:
        connect.close()
    print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    return 0 if report['ok'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
