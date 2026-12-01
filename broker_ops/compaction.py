"""Keyed compaction and deletion-barrier partition rebuilds.

``compact`` keeps the most recent record for each key; a row whose ``value`` is
``None`` is a deletion tombstone and is retained as the deletion barrier.

The rebuild layer adds the machinery needed by the stale S1 read ticket and the
S2/S3 lifecycle::

    S1: K=booked@10, J=ready@11      (old ticket T-OLD claimed at cut 12)
    S2: K deleted (tombstone) @14    (new dashboard completed through 14)
    S3: K=reopened@19                (downstream applies 19 later)

A rebuild always produces one *complete coherent section* at an offset cut: the
terminal record of every key among records at or below the cut, tombstones
included.  A reader is bound to exactly one such section, so the old segment's
``booked`` can never be spliced together with the post-deletion watermark.

Replacement segments are staged and validated from the segment members and
positions read by :mod:`broker_ops.segments`; only a complete, usable
replacement is installed by one atomic manifest switch, and only then may the
source whole segments be reclaimed.  A prepared switch whose commit never
happens is rolled back on restart (no half switch).
"""
from copy import deepcopy
import json

from .segments import records, read_segments, segment_members


def compact(document):
    latest = {}
    for row in records(document['records']):
        latest[row['key']] = row
    return {'records': sorted(latest.values(), key=lambda row: row['offset'])}


class RebuildError(ValueError):
    """The rebuild case document is malformed (the CLI exits with code 2)."""


def is_tombstone(row):
    """A ``None`` value is the synthetic deletion barrier."""
    return row is not None and row.get('value') is None


def brief(row):
    """JSON-safe, comparison-relevant view of a record."""
    return {'offset': row['offset'], 'key': row['key'], 'value': row.get('value')}


def build_section(segments, cut, section_id=None):
    """Materialize the complete rebuild section at offset boundary ``cut``.

    Every record with ``offset <= cut`` is merged in offset order and reduced
    to the terminal record per key.  A terminal tombstone stays in the section
    as the deletion barrier.  The result is self-contained: reading it never
    needs the source segments again.
    """
    if type(cut) is not int or cut < 0:
        raise RebuildError('invalid rebuild cut')
    members = read_segments(segments)
    chosen = [row for member in members for row in member['records'] if row['offset'] <= cut]
    # Merged offsets must be unique across the physical segments.
    ordered = records(chosen)
    terminal = {}
    for row in ordered:
        terminal[row['key']] = row
    section_records = sorted(terminal.values(), key=lambda row: row['offset'])
    return {
        'id': section_id or f'SEC-{cut}',
        'cut': cut,
        'records': section_records,
        'barriers': sorted(key for key, row in terminal.items() if is_tombstone(row)),
        'source_segments': [member['id'] for member in members
                            if any(position <= cut for position in member['positions'])],
    }


def read_key(section, key):
    """Read one key from a complete section.

    Returns ``present`` with the terminal value, ``deleted`` when the terminal
    record is a tombstone (the deletion barrier), or ``missing`` when the key
    has no record in the section.
    """
    match = None
    for row in section['records']:
        if row['key'] == key:
            match = row
    if match is None:
        return {'key': key, 'state': 'missing'}
    if is_tombstone(match):
        return {'key': key, 'state': 'deleted', 'offset': match['offset'],
                'value': None, 'barrier': True}
    return {'key': key, 'state': 'present', 'offset': match['offset'],
            'value': match['value']}


def read_keys(section, keys):
    return {key: read_key(section, key) for key in keys}


def validate_replacement(candidate, source_segments, cut):
    """Validate a staged replacement against the complete section it must carry.

    The segment members and their overwritable positions come from
    :func:`broker_ops.segments.read_segments`.  The candidate is usable only if
    it is a valid ordered segment whose terminal state is exactly the complete
    rebuild at ``cut`` over the source segments and every source position is
    within the rebuild frontier.  A replacement carrying only K's tombstone and
    missing J fails with ``incomplete_replacement``; a candidate splicing the
    old ``booked`` value with the cut-14 deletion fails with
    ``stale_replacement``.
    """
    if not isinstance(candidate, dict):
        return {'ok': False, 'code': 'invalid_replacement', 'reason': 'replacement must be an object'}
    try:
        candidate_rows = records(candidate.get('records', []))
    except ValueError as error:
        return {'ok': False, 'code': 'invalid_replacement', 'reason': str(error)}
    if type(cut) is not int or cut < 0:
        raise RebuildError('invalid rebuild cut')

    expected = build_section(source_segments, cut)
    expected_terminal = {row['key']: row for row in expected['records']}
    candidate_terminal = {}
    for row in candidate_rows:
        candidate_terminal[row['key']] = row

    missing_keys = sorted(set(expected_terminal) - set(candidate_terminal))
    extra_keys = sorted(set(candidate_terminal) - set(expected_terminal))
    mismatches = []
    for key in sorted(set(expected_terminal) & set(candidate_terminal)):
        expected_row = expected_terminal[key]
        actual_row = candidate_terminal[key]
        if expected_row['offset'] != actual_row['offset'] or expected_row.get('value') != actual_row.get('value'):
            mismatches.append({'key': key, 'expected': brief(expected_row), 'actual': brief(actual_row)})

    members = read_segments(source_segments)
    uncovered_positions = [
        {'segment': member['id'], 'position': position}
        for member in members for position in member['positions'] if position > cut
    ]

    if not (missing_keys or extra_keys or mismatches or uncovered_positions):
        return {
            'ok': True,
            'code': 'complete',
            'replacement': candidate.get('id'),
            'cut': cut,
            'covered_segments': [member['id'] for member in members],
            'covered_positions': sorted(position for member in members for position in member['positions']),
            'barriers': expected['barriers'],
            'terminal': {key: brief(row) for key, row in expected_terminal.items()},
        }
    if missing_keys:
        code = 'incomplete_replacement'
    elif mismatches:
        code = 'stale_replacement'
    else:
        code = 'replacement_mismatch'
    return {
        'ok': False,
        'code': code,
        'replacement': candidate.get('id'),
        'cut': cut,
        'missing_keys': missing_keys,
        'extra_keys': extra_keys,
        'mismatches': mismatches,
        'uncovered_positions': uncovered_positions,
        'expected_terminal': {key: brief(row) for key, row in expected_terminal.items()},
    }


def reclaim_decision(member, verdict):
    """Decide whether one whole source segment may be reclaimed.

    The decision consumes the member record/position data produced by
    ``broker_ops.segments`` and the validation verdict of the installed
    replacement.  Deleting a whole segment is allowed only when the replacement
    is verified complete and covers every position the segment owns.
    """
    result = {'segment': member['id'], 'positions': list(member['positions']),
              'keys': list(member['keys'])}
    if not verdict.get('ok'):
        result.update({'reclaimable': False,
                       'reason': 'replacement_verdict_not_complete',
                       'uncovered_positions': list(member['positions'])})
        return result
    covered = set(verdict.get('covered_positions', []))
    uncovered = [position for position in member['positions'] if position not in covered]
    frontier = verdict.get('cut')
    if member['max_position'] is not None and (type(frontier) is not int or member['max_position'] > frontier):
        uncovered.extend(position for position in member['positions'] if position not in uncovered)
    uncovered = sorted(set(uncovered))
    if uncovered:
        result.update({'reclaimable': False,
                       'reason': 'segment_positions_not_covered_by_replacement',
                       'uncovered_positions': uncovered})
        return result
    result.update({
        'reclaimable': True,
        'reason': (f"all {len(member['positions'])} positions {member['positions']} of "
                   f"{member['id']} are carried by replacement {verdict.get('replacement')} "
                   f"at cut {frontier}"),
        'uncovered_positions': [],
    })
    return result


class PartitionRebuild:
    """Document-driven partition rebuild with a switch journal.

    The state is a plain JSON-serializable document so an exit/restart can be
    simulated by serializing it and constructing a fresh store with
    :meth:`from_document`.  All operations are deterministic and leave an
    event trail.
    """

    def __init__(self, state):
        self.state = state

    @classmethod
    def from_case(cls, case):
        segments = case.get('segments', [])
        state = {
            'generation': 1,
            'segments': {segment['id']: deepcopy(segment) for segment in segments},
            'active': [segment['id'] for segment in segments],
            'sections': {},
            'tickets': {ticket['id']: deepcopy(ticket) for ticket in case.get('tickets', [])},
            'grants': {grant['id']: deepcopy(grant) for grant in case.get('grants', [])},
            'readers': {reader['id']: deepcopy(reader) for reader in case.get('readers', [])},
            'staging': {},
            'pending': None,
            'rollbacks': [],
            'reclaimed': [],
            'events': [],
            'service_open': False,
            'seq': 0,
        }
        return cls(state)

    @classmethod
    def from_document(cls, document):
        if not isinstance(document, dict) or not isinstance(document.get('segments'), dict):
            raise RebuildError('invalid rebuild state document')
        state = deepcopy(document)
        state.setdefault('sections', {})
        state.setdefault('tickets', {})
        state.setdefault('grants', {})
        state.setdefault('readers', {})
        state.setdefault('staging', {})
        state.setdefault('rollbacks', [])
        state.setdefault('reclaimed', [])
        state.setdefault('events', [])
        state.setdefault('pending', None)
        state.setdefault('service_open', False)
        state.setdefault('seq', 0)
        return cls(state)

    def to_document(self):
        return deepcopy(self.state)

    def _event(self, op, **detail):
        self.state['seq'] += 1
        event = {'seq': self.state['seq'], 'op': op}
        event.update(detail)
        self.state['events'].append(event)
        return event

    def live_segments(self):
        """Physical segment documents currently reachable through the manifest."""
        return [self.state['segments'][sid] for sid in self.state['active']
                if sid in self.state['segments']]

    # ---- ticket entries (the actually usable read entry for the old ticket) ----

    def redeem_ticket(self, ticket_id, requested_by=None):
        """Contract A: honor the board owner's demand to redeem the old claim.

        The ticket is bound to a complete section pinned at its claimed tick
        (12), where K=booked@10 and J=ready@11 are readable.  The binding is
        durable and survives later whole-segment reclamation.
        """
        ticket = self.state['tickets'].get(ticket_id)
        if ticket is None:
            return {'ok': False, 'code': 'unknown_ticket', 'ticket': ticket_id}
        if ticket.get('binding'):
            entry = ticket['binding']
            return {'ok': True, 'idempotent': True, 'ticket': ticket_id,
                    'entry': entry, 'cut': self.state['sections'][entry]['cut'],
                    'section': self.state['sections'][entry]}
        cut = ticket.get('claimed_at', ticket.get('claim_cut'))
        if type(cut) is not int:
            return {'ok': False, 'code': 'ticket_without_claim', 'ticket': ticket_id}
        section_id = f"SEC-{ticket_id}-CUT-{cut}"
        section = build_section(self.live_segments(), cut, section_id=section_id)
        self.state['sections'][section_id] = section
        ticket['status'] = 'redeemed'
        ticket['binding'] = section_id
        ticket['position'] = cut
        ticket['redeemed_by'] = requested_by or ticket.get('holder') or 'board-owner'
        ticket.setdefault('history', []).append(
            {'action': 'redeem', 'cut': cut, 'entry': section_id,
             'requested_by': ticket['redeemed_by']})
        self._event('ticket_redeemed', ticket=ticket_id, cut=cut, entry=section_id,
                    requested_by=ticket['redeemed_by'])
        return {'ok': True, 'ticket': ticket_id, 'entry': section_id, 'cut': cut,
                'section': section}

    def read_ticket(self, ticket_id, keys):
        """Read through the ticket's single bound complete section."""
        ticket = self.state['tickets'].get(ticket_id)
        if ticket is None:
            return {'ok': False, 'code': 'unknown_ticket', 'ticket': ticket_id}
        entry = ticket.get('binding')
        section = self.state['sections'].get(entry) if entry else None
        if section is None:
            return {'ok': False, 'code': 'ticket_without_entry', 'ticket': ticket_id}
        return {'ok': True, 'ticket': ticket_id, 'entry': entry, 'cut': section['cut'],
                'reads': read_keys(section, keys)}

    def advance_ticket(self, ticket_id, through, keys):
        """Explicitly apply newer records and move the ticket to a new section.

        Committing a new watermark is never implicit: the records between the
        current cut and ``through`` (including the S2 deletion barrier) are
        applied first and recorded.
        """
        ticket = self.state['tickets'].get(ticket_id)
        if ticket is None:
            return {'ok': False, 'code': 'unknown_ticket', 'ticket': ticket_id}
        entry = ticket.get('binding')
        current = self.state['sections'].get(entry) if entry else None
        if current is None:
            return {'ok': False, 'code': 'ticket_without_entry', 'ticket': ticket_id}
        current_cut = current['cut']
        if type(through) is not int or through < current_cut:
            return {'ok': False, 'code': 'watermark_rewind',
                    'from_cut': current_cut, 'to_cut': through}
        if through == current_cut:
            return {'ok': True, 'ticket': ticket_id, 'entry': entry, 'cut': through,
                    'applied': [], 'reads': read_keys(current, keys)}
        applied = [brief(row) for member in read_segments(self.live_segments())
                   for row in member['records']
                   if current_cut < row['offset'] <= through]
        applied = sorted(applied, key=lambda row: row['offset'])
        section_id = f"SEC-{ticket_id}-CUT-{through}"
        section = build_section(self.live_segments(), through, section_id=section_id)
        self.state['sections'][section_id] = section
        ticket['binding'] = section_id
        ticket['position'] = through
        ticket.setdefault('history', []).append(
            {'action': 'advance', 'from_cut': current_cut, 'to_cut': through, 'applied': applied})
        self._event('ticket_advanced', ticket=ticket_id, **{'from': current_cut, 'to': through},
                    applied=applied)
        return {'ok': True, 'ticket': ticket_id, 'entry': section_id, 'cut': through,
                'applied': applied, 'reads': read_keys(section, keys)}

    def reconnect(self, ticket_id, target_cut=None, grant_id=None):
        """Ordinary reconnection.

        A plain reconnect only re-enters the ticket's existing complete entry.
        Moving the original ticket forward across a deletion barrier to a new
        baseline is a rebuild and requires an explicit data-owner grant; a
        bare reconnect is refused with ``rebuild_authorization_required``.
        """
        ticket = self.state['tickets'].get(ticket_id)
        if ticket is None:
            return {'ok': False, 'code': 'unknown_ticket', 'ticket': ticket_id}
        if target_cut is None:
            entry = ticket.get('binding')
            if entry is None:
                return {'ok': False, 'code': 'ticket_not_recovered', 'ticket': ticket_id,
                        'hint': 'redeem the claimed ticket or present a rebuild grant'}
            section = self.state['sections'][entry]
            self._event('ticket_reconnected', ticket=ticket_id, entry=entry, cut=section['cut'])
            return {'ok': True, 'mode': 'reconnect_existing_entry', 'ticket': ticket_id,
                    'entry': entry, 'cut': section['cut']}
        claim_cut = ticket.get('claimed_at', ticket.get('claim_cut'))
        if type(target_cut) is int and type(claim_cut) is int and target_cut > claim_cut:
            if not grant_id:
                self._event('reconnect_refused', ticket=ticket_id, target_cut=target_cut)
                return {'ok': False, 'code': 'rebuild_authorization_required',
                        'ticket': ticket_id, 'from_cut': claim_cut, 'to_cut': target_cut,
                        'hint': 'crossing a deletion baseline needs an explicit data-owner '
                                'rebuild grant; ordinary reconnect only re-enters the bound section'}
            return self.migrate_with_grant(ticket_id, grant_id)
        return self.reconnect(ticket_id)

    def migrate_with_grant(self, ticket_id, grant_id):
        """Contract B: use an explicit data-owner rebuild authorization.

        The grant must name the original ticket, carry the explicit
        ``migrate_ticket_across_deletion`` scope and an authorized flag, and
        target a cut that actually contains the named deletion barrier.  The
        original ticket id is rebound to the cross-deletion complete section;
        its pre-deletion ``booked`` value is not visible on that entry.
        """
        ticket = self.state['tickets'].get(ticket_id)
        if ticket is None:
            return {'ok': False, 'code': 'unknown_ticket', 'ticket': ticket_id}
        grant = self.state['grants'].get(grant_id)
        if grant is None:
            return {'ok': False, 'code': 'invalid_rebuild_grant', 'reason': 'unknown grant',
                    'grant': grant_id}
        if grant.get('authorized') is not True:
            return {'ok': False, 'code': 'grant_not_authorized', 'grant': grant_id}
        if grant.get('scope') != 'migrate_ticket_across_deletion':
            return {'ok': False, 'code': 'grant_scope_mismatch', 'grant': grant_id,
                    'scope': grant.get('scope')}
        if grant.get('ticket') != ticket_id:
            return {'ok': False, 'code': 'grant_ticket_mismatch', 'grant': grant_id,
                    'grant_ticket': grant.get('ticket'), 'ticket': ticket_id}
        if not grant.get('granted_by'):
            return {'ok': False, 'code': 'grant_without_owner', 'grant': grant_id}
        cut = grant.get('target_cut')
        if type(cut) is not int:
            return {'ok': False, 'code': 'grant_without_target_cut', 'grant': grant_id}
        claim_cut = ticket.get('claimed_at', ticket.get('claim_cut'))
        if type(claim_cut) is int and cut <= claim_cut:
            return {'ok': False, 'code': 'grant_does_not_move_ticket', 'grant': grant_id,
                    'claim_cut': claim_cut, 'target_cut': cut}
        crosses = grant.get('crosses') or {}
        barrier_offset = crosses.get('barrier_offset')
        if type(barrier_offset) is int and cut < barrier_offset:
            return {'ok': False, 'code': 'grant_target_does_not_cross_barrier',
                    'grant': grant_id, 'barrier_offset': barrier_offset, 'target_cut': cut}
        section_id = f"SEC-{ticket_id}-MIGRATED-{cut}"
        section = build_section(self.live_segments(), cut, section_id=section_id)
        barrier_key = crosses.get('key')
        if barrier_key and barrier_key not in section['barriers']:
            return {'ok': False, 'code': 'deletion_barrier_missing', 'grant': grant_id,
                    'key': barrier_key, 'barriers': section['barriers']}
        self.state['sections'][section_id] = section
        ticket['status'] = 'migrated'
        ticket['binding'] = section_id
        ticket['position'] = cut
        ticket['migrated_from'] = claim_cut
        ticket['grant'] = grant_id
        ticket.setdefault('history', []).append(
            {'action': 'migrate_across_deletion', 'from_cut': claim_cut, 'to_cut': cut,
             'grant': grant_id, 'entry': section_id})
        self._event('ticket_migrated_with_grant', ticket=ticket_id, grant=grant_id, cut=cut,
                    entry=section_id, barriers=section['barriers'])
        return {'ok': True, 'ticket': ticket_id, 'grant': grant_id, 'entry': section_id,
                'cut': cut, 'section': section, 'migrated_from': claim_cut}

    # ---- staged replacement, atomic switch journal, recovery, reclaim ----

    def stage_replacement(self, replacement, cut, source_ids):
        """Stage a candidate replacement and validate it against the sources."""
        for sid in source_ids:
            if sid not in self.state['segments']:
                return {'ok': False, 'code': 'unknown_source_segment', 'segment': sid}
        source_segments = [self.state['segments'][sid] for sid in source_ids]
        verdict = validate_replacement(replacement, source_segments, cut)
        rid = replacement.get('id') or f'R-{cut}-{len(self.state["staging"]) + 1}'
        staged_doc = deepcopy(replacement)
        staged_doc['id'] = rid
        self.state['staging'][rid] = {
            'replacement': staged_doc, 'verdict': verdict,
            'usable': bool(verdict.get('ok')), 'cut': cut,
            'source_ids': list(source_ids),
        }
        self._event('replacement_staged', replacement=rid, usable=bool(verdict.get('ok')),
                    code=verdict.get('code'), missing=verdict.get('missing_keys', []))
        return {'ok': bool(verdict.get('ok')), 'replacement': rid, 'verdict': verdict}

    def prepare_switch(self, replacement_id, reclaim_ids=None):
        """Open a prepared switch transaction; the commit point is later."""
        staged = self.state['staging'].get(replacement_id)
        if staged is None:
            return {'ok': False, 'code': 'replacement_not_staged', 'replacement': replacement_id}
        if not staged.get('usable') or not staged['verdict'].get('ok'):
            return {'ok': False, 'code': 'replacement_not_complete',
                    'replacement': replacement_id, 'verdict': staged['verdict']}
        if self.state['pending'] is not None:
            return {'ok': False, 'code': 'pending_switch_exists', 'pending': self.state['pending']}
        reclaim_ids = list(reclaim_ids if reclaim_ids is not None else staged['source_ids'])
        for sid in reclaim_ids:
            if sid not in self.state['segments']:
                return {'ok': False, 'code': 'unknown_reclaim_segment', 'segment': sid}
        txn = f"TXN-{len(self.state['events']) + 1:03d}"
        pending = {
            'txn': txn, 'phase': 'prepared', 'replacement': replacement_id,
            'cut': staged['cut'], 'reclaim_ids': reclaim_ids,
            'base_generation': self.state['generation'], 'base_active': list(self.state['active']),
        }
        self.state['pending'] = pending
        self._event('switch_prepared', txn=txn, replacement=replacement_id, reclaim=reclaim_ids)
        return {'ok': True, 'pending': deepcopy(pending)}

    def recover(self):
        """Recover after a process exit.

        A switch left in ``prepared`` (commit never executed) is rolled back:
        the active manifest and generation are untouched and the staged
        replacement remains available for a fresh attempt.  There is no
        half-switched state to expose.
        """
        pending = self.state['pending']
        if pending is None:
            return {'ok': True, 'recovered': False, 'generation': self.state['generation'],
                    'active': list(self.state['active'])}
        if pending.get('phase') == 'prepared':
            self.state['pending'] = None
            self.state['rollbacks'].append(
                {'txn': pending['txn'], 'replacement': pending['replacement'],
                 'reason': 'exit_before_commit', 'base_active': pending['base_active'],
                 'base_generation': pending['base_generation']})
            self._event('switch_rolled_back', txn=pending['txn'],
                        replacement=pending['replacement'])
            return {'ok': True, 'recovered': True, 'rolled_back_txn': pending['txn'],
                    'half_switch': False, 'generation': self.state['generation'],
                    'active': list(self.state['active']),
                    'staging_available': sorted(self.state['staging'])}
        # Defensive: an installed-but-not-finalized journal is completed by the
        # commit path itself in one synchronous step; here report it honestly.
        return {'ok': False, 'code': 'unknown_pending_phase', 'pending': deepcopy(pending)}

    def commit_switch(self):
        """Atomically install the verified replacement, then reclaim sources."""
        pending = self.state['pending']
        if pending is None:
            return {'ok': False, 'code': 'no_prepared_switch'}
        if pending.get('phase') != 'prepared':
            return {'ok': False, 'code': 'switch_not_prepared', 'pending': deepcopy(pending)}
        rid = pending['replacement']
        staged = self.state['staging'].get(rid)
        if staged is None:
            return {'ok': False, 'code': 'replacement_stage_missing', 'replacement': rid}
        source_segments = [self.state['segments'][sid] for sid in pending['reclaim_ids']]
        verdict = validate_replacement(staged['replacement'], source_segments, pending['cut'])
        if not verdict.get('ok'):
            return {'ok': False, 'code': 'replacement_no_longer_usable', 'verdict': verdict}

        # Single installation step: publish the new manifest with the
        # replacement in place of the reclaimed source segments.
        replacement_doc = deepcopy(staged['replacement'])
        self.state['segments'][rid] = replacement_doc
        new_active = []
        inserted = False
        for sid in self.state['active']:
            if sid in pending['reclaim_ids']:
                if not inserted:
                    new_active.append(rid)
                    inserted = True
                continue
            new_active.append(sid)
        if not inserted:
            new_active.append(rid)
        self.state['generation'] += 1
        self.state['active'] = new_active
        self.state['installed'] = {'replacement': rid, 'generation': self.state['generation'],
                                    'txn': pending['txn']}
        self._event('switch_installed', txn=pending['txn'], replacement=rid,
                    generation=self.state['generation'], active=list(new_active))

        # Reclaim whole source segments only now, and only where the segments
        # inventory + coverage verdict says it is safe.
        decisions = []
        reclaimed = []
        blocked = []
        for sid in pending['reclaim_ids']:
            member = segment_members(self.state['segments'][sid])
            decision = reclaim_decision(member, verdict)
            decisions.append(decision)
            if decision['reclaimable']:
                del self.state['segments'][sid]
                entry = {'segment': sid, 'replaced_by': rid,
                         'generation': self.state['generation'],
                         'positions': member['positions'], 'keys': member['keys'],
                         'reason': decision['reason']}
                self.state['reclaimed'].append(entry)
                reclaimed.append(sid)
                self._event('segment_reclaimed', segment=sid, replaced_by=rid,
                            positions=member['positions'])
            else:
                blocked.append(sid)
                self._event('segment_reclaim_blocked', segment=sid,
                            reason=decision['reason'])

        self.state['pending'] = None
        self.state['staging'].pop(rid, None)
        self._event('switch_committed', txn=pending['txn'], installed=rid,
                    reclaimed=reclaimed, reclaim_blocked=blocked)
        return {'ok': True, 'generation': self.state['generation'],
                'active': list(new_active), 'installed': rid,
                'reclaimed': reclaimed, 'reclaim_blocked': blocked,
                'decisions': decisions}

    def open_service(self):
        self.state['service_open'] = True
        self._event('service_opened')
        return {'ok': True, 'service': 'open', 'generation': self.state['generation'],
                'active': list(self.state['active'])}

    def read_at_cut(self, cut, keys):
        """Read a fresh complete rebuild section at a watermark cut."""
        section = build_section(self.live_segments(), cut, section_id=f'VIEW-CUT-{cut}')
        return {'ok': True, 'cut': cut, 'section': section['id'],
                'records': section['records'], 'barriers': section['barriers'],
                'reads': read_keys(section, keys)}


# ---------------------------------------------------------------------------
# CLI / fixture-driven operations
# ---------------------------------------------------------------------------

def _switch_spine(store, ticket_id):
    """Shared compaction sequence for a scripted contract.

    Returns ``(observations, store)``; the store may be a restarted instance
    after the simulated exit.  The deliberate incomplete replacement (K
    tombstone only, J missing) is rejected before any switch; the complete
    cut-14 replacement then goes through prepare -> exit/recover -> commit.
    """
    observations = {}

    bad_replacement = {'id': 'R-BAD', 'cut': 14,
                       'records': [{'offset': 14, 'key': 'K', 'value': None}]}
    bad_stage = store.stage_replacement(bad_replacement, 14, ['S1', 'S2'])
    observations['incomplete_stage'] = {
        'stage_result': bad_stage,
        'switch_attempted': False,
        'source_segments_unchanged': list(store.state['active']),
        'note': 'replacement carries only the K tombstone and drops J=ready@11',
    }

    good_section = build_section(
        [store.state['segments']['S1'], store.state['segments']['S2']], 14,
        section_id='R-14')
    good_replacement = {'id': 'R-14', 'cut': 14, 'records': good_section['records']}
    good_stage = store.stage_replacement(good_replacement, 14, ['S1', 'S2'])
    observations['complete_stage'] = good_stage

    prepared = store.prepare_switch('R-14', ['S1', 'S2'])
    observations['prepared'] = {'ok': prepared['ok'],
                                'txn': prepared.get('pending', {}).get('txn')}

    # Simulate a process exit between prepare and commit: persist the journal
    # as JSON (the boundary a durable state file crosses) and bring up a fresh
    # store from it, exactly as a restarted broker would.
    journal = json.loads(json.dumps(store.to_document()))
    restarted = PartitionRebuild.from_document(journal)
    recovery = restarted.recover()
    observations['crash_before_commit'] = {
        'simulation': 'json_journal_roundtrip_then_fresh_store',
        'recovery': recovery,
        'ticket_reads_after_recovery': restarted.read_ticket(ticket_id, ['K', 'J']),
        'board_reads_after_recovery_at_14': restarted.read_at_cut(14, ['K', 'J']),
        'active_after_recovery': list(restarted.state['active']),
        'generation_after_recovery': restarted.state['generation'],
    }

    reprepared = restarted.prepare_switch('R-14', ['S1', 'S2'])
    observations['reprepared'] = {'ok': reprepared['ok'],
                                  'txn': reprepared.get('pending', {}).get('txn')}
    committed = restarted.commit_switch()
    observations['committed'] = committed
    observations['service_open'] = restarted.open_service()
    observations['post_switch_new_board_at_14'] = restarted.read_at_cut(14, ['K', 'J'])
    observations['post_switch_ticket'] = restarted.read_ticket(ticket_id, ['K', 'J'])
    observations['reclaimed_ledger'] = restarted.state['reclaimed']
    observations['final_segments'] = sorted(restarted.state['segments'])
    return observations, restarted


def _flatten_reads(result):
    return {key: read for key, read in result['reads'].items()}


def script_redeem_contract(case):
    """Contract 1: the board owner's demand redeems the old S1 ticket at 12."""
    store = PartitionRebuild.from_case(case)
    observations = {'contract': 'redeem_ticket',
                    'authority': 'board-owner redemption demand honoring claimed ticket T-OLD at cut 12',
                    'steps': []}

    new_board_14 = store.read_at_cut(14, ['K', 'J'])
    observations['steps'].append({'step': 'new_board_completed_through_14',
                                  'watermark': 14, 'reads': _flatten_reads(new_board_14)})

    redemption = store.redeem_ticket('T-OLD', requested_by='board-owner')
    ticket_12 = store.read_ticket('T-OLD', ['K', 'J'])
    observations['steps'].append({'step': 'board_owner_demands_redemption',
                                   'entry': redemption['entry'], 'cut': 12,
                                   'reads': _flatten_reads(ticket_12)})

    compaction, store = _switch_spine(store, 'T-OLD')
    observations['compaction'] = compaction

    new_board_after = store.read_at_cut(14, ['K', 'J'])
    observations['steps'].append({'step': 'new_board_still_reads_watermark_14_after_switch',
                                  'service_open': store.state['service_open'],
                                  'reads': _flatten_reads(new_board_after)})

    applied_14 = store.advance_ticket('T-OLD', 14, ['K', 'J'])
    observations['steps'].append({'step': 'old_ticket_reapplies_deletion_before_new_watermark',
                                  'applied': applied_14['applied'],
                                  'reads': _flatten_reads(applied_14)})

    applied_19 = store.advance_ticket('T-OLD', 19, ['K', 'J'])
    section_19 = store.read_at_cut(19, ['K', 'J'])
    observations['steps'].append({'step': 'downstream_formally_reaches_19',
                                  'applied': applied_19['applied'],
                                  'ticket_reads': _flatten_reads(applied_19),
                                  'section_reads': _flatten_reads(section_19)})

    observations['readbacks'] = {
        'old_ticket_at_claim_12': _flatten_reads(ticket_12),
        'old_ticket_after_deletion_14': _flatten_reads(applied_14),
        'old_ticket_after_19': _flatten_reads(applied_19),
        'new_board_at_14_before': _flatten_reads(new_board_14),
        'new_board_at_14_after_switch': _flatten_reads(new_board_after),
        'section_at_19': _flatten_reads(section_19),
        'crash_recovery_ticket': _flatten_reads(
            compaction['crash_before_commit']['ticket_reads_after_recovery']),
    }
    return observations


def script_authorized_contract(case):
    """Contract 2: explicit data-owner grant migrates T-OLD across the deletion."""
    store = PartitionRebuild.from_case(case)
    observations = {'contract': 'authorized_rebuild',
                    'authority': 'explicit data-owner rebuild grant GRANT-DATA-01',
                    'steps': []}

    new_board_14 = store.read_at_cut(14, ['K', 'J'])
    observations['steps'].append({'step': 'new_board_completed_through_14',
                                  'watermark': 14, 'reads': _flatten_reads(new_board_14)})

    plain_cross = store.reconnect('T-OLD', target_cut=14)
    observations['steps'].append({'step': 'ordinary_reconnect_crossing_deletion_refused',
                                  'result': plain_cross})
    plain_same = store.reconnect('T-OLD')
    observations['steps'].append({'step': 'ordinary_reconnect_without_bound_entry',
                                  'result': plain_same})

    migration = store.migrate_with_grant('T-OLD', 'GRANT-DATA-01')
    migrated_reads = store.read_ticket('T-OLD', ['K', 'J'])
    migrated_section = store.state['sections'][migration['entry']]
    booked_in_baseline = any(row['key'] == 'K' and row.get('value') == 'booked'
                             for row in migrated_section['records'])
    observations['steps'].append({'step': 'data_owner_authorized_ticket_migration',
                                  'grant': store.state['grants']['GRANT-DATA-01'],
                                  'entry': migration['entry'], 'cut': 14,
                                  'reads': _flatten_reads(migrated_reads),
                                  'booked_visible_on_migrated_entry': booked_in_baseline})

    compaction, store = _switch_spine(store, 'T-OLD')
    observations['compaction'] = compaction

    ticket_after_switch = store.read_ticket('T-OLD', ['K', 'J'])
    new_board_after = store.read_at_cut(14, ['K', 'J'])
    observations['steps'].append({'step': 'service_reopened_reads_after_switch',
                                  'service_open': store.state['service_open'],
                                  'migrated_ticket_reads': _flatten_reads(ticket_after_switch),
                                  'new_board_reads_at_14': _flatten_reads(new_board_after)})

    applied_19 = store.advance_ticket('T-OLD', 19, ['K', 'J'])
    section_19 = store.read_at_cut(19, ['K', 'J'])
    observations['steps'].append({'step': 'downstream_formally_reaches_19',
                                  'applied': applied_19['applied'],
                                  'ticket_reads': _flatten_reads(applied_19),
                                  'section_reads': _flatten_reads(section_19)})

    observations['readbacks'] = {
        'ordinary_reconnect_refusal_code': plain_cross.get('code'),
        'migrated_ticket_at_baseline_14': _flatten_reads(migrated_reads),
        'booked_visible_at_baseline_14': booked_in_baseline,
        'migrated_ticket_after_switch_14': _flatten_reads(ticket_after_switch),
        'new_board_at_14_after_switch': _flatten_reads(new_board_after),
        'old_ticket_after_19': _flatten_reads(applied_19),
        'section_at_19': _flatten_reads(section_19),
        'crash_recovery_ticket': _flatten_reads(
            compaction['crash_before_commit']['ticket_reads_after_recovery']),
    }
    return observations


def run_rebuild(document):
    """CLI ``rebuild``: run the synthetic S1-S3 rebuild under the chosen contracts."""
    contracts = document.get('contracts', ['redeem', 'authorized_rebuild'])
    if not isinstance(contracts, list) or not contracts:
        raise RebuildError('contracts must be a non-empty list')
    runners = {'redeem': script_redeem_contract,
               'authorized_rebuild': script_authorized_contract}
    unknown = [name for name in contracts if name not in runners]
    if unknown:
        raise RebuildError(f'unknown contract: {unknown[0]}')
    return {
        'ok': True,
        'case': document.get('id', 'broker-rebuild'),
        'segments': [segment_members(segment) for segment in document.get('segments', [])],
        'contracts': {name: runners[name](document) for name in contracts},
    }


def read_views(document):
    """CLI ``read``: actual key read-back from complete sections of a case."""
    segments = document['segments']
    views = document.get('views')
    if views is None:
        views = [{'id': document.get('id', 'view'), 'cut': document.get('cut'),
                  'ticket': document.get('ticket'), 'keys': document.get('keys', ['K', 'J'])}]
    result_views = []
    for view in views:
        keys = view.get('keys', ['K', 'J'])
        if view.get('ticket'):
            ticket = view['ticket']
            cut = ticket['claimed_at']
            section = build_section(segments, cut,
                                    section_id=f"VIEW-TICKET-{ticket['id']}-CUT-{cut}")
            entry = {'kind': 'ticket_claim', 'ticket': ticket['id'], 'cut': cut}
            view_id = view.get('id', f"ticket-{ticket['id']}-{cut}")
        else:
            cut = view['cut']
            section = build_section(segments, cut, section_id=view.get('id', f'VIEW-CUT-{cut}'))
            entry = {'kind': 'cut', 'cut': cut}
            view_id = view.get('id', f'cut-{cut}')
        result_views.append({'id': view_id, 'entry': entry,
                             'records': section['records'], 'barriers': section['barriers'],
                             'reads': read_keys(section, keys)})
    return {'ok': True, 'views': result_views}


def reclaim_plan(document):
    """CLI ``reclaim``: segment-member/position-driven whole-segment reclaim plan."""
    cases = document.get('cases')
    if cases is None:
        cases = [document]
    shared_segments = document.get('segments')
    plans = []
    for case in cases:
        segments = shared_segments if shared_segments is not None else case.get('segments')
        if segments is None:
            raise RebuildError('reclaim case requires segments')
        source_ids = case['source_ids']
        by_id = {segment['id']: segment for segment in segments}
        missing = [sid for sid in source_ids if sid not in by_id]
        if missing:
            raise RebuildError(f'unknown source segments: {missing}')
        source_segments = [by_id[sid] for sid in source_ids]
        verdict = validate_replacement(case['replacement'], source_segments, case['cut'])
        decisions = [reclaim_decision(member, verdict)
                     for member in read_segments(source_segments)]
        plans.append({
            'id': case.get('id'),
            'cut': case['cut'],
            'replacement': case['replacement'].get('id'),
            'verdict': verdict,
            'reclaim_decisions': decisions,
            'reclaimable_whole_segments': [d['segment'] for d in decisions if d['reclaimable']],
            'blocked_segments': [d['segment'] for d in decisions if not d['reclaimable']],
        })
    return {'ok': True, 'plans': plans}
