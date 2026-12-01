"""Pick a safe leader and expose readable/writable positions and query results.

``promote`` judges every ready replica against the acknowledged prefix.  A
replica whose log is longer but diverges inside that prefix cannot lead, and
a replica that covers the prefix but cannot prove its head stays read-only.
The result reports the readable prefix and the first sequence that may be
written; ``next_sequence`` is null whenever the broker is read-only.

``Session`` runs one leadership term of a small offline broker:

* ``promote`` installs a leader from the current replica states.
* ``reconnect`` lets an old leader rejoin.  It syncs to the current leader's
  committed prefix and its unacknowledged tail is discarded, never used to
  replace the current term.  Once a leader is installed it is sticky: a
  rejoining old leader cannot take the term back.
* ``retry`` replays a producer request the new leader already answered.  The
  broker matches it on (producer, token) and returns the same receipt without
  appending a second entry or reordering acknowledged sequences.
* ``publish`` appends to the current term and records a success receipt.
* ``confirm`` records a replica's confirmation of a takeover barrier value.
* ``read`` returns the committed prefix, the delivery of each sequence and
  the saved receipts.

Final receipts for sequences 9 and 10 survive a controller restart because
the caller hands the session back its saved document; the old leader's
reconnect cannot overwrite either entry.
"""

from .replica import acknowledged_prefix, checkpoints, prefix_matches, same_value, verify_commitment


def _judge(replica, acknowledged, barrier):
    """Return one ready replica's head and whether it may lead."""
    head = checkpoints(replica['records'])
    if acknowledged:
        ok, detail = prefix_matches(head, acknowledged)
        if not ok:
            return head, {'eligible': False, 'reason': detail['code'], 'sequence': detail['sequence']}
        witness = acknowledged[-1]
        proof, detail = verify_commitment(replica.get('commitments', []), witness)
        if proof is None:
            return head, {'eligible': False, 'reason': detail['code'], 'sequence': witness['sequence']}
        return head, {'eligible': True, 'reason': 'prefix_verified'}
    if barrier is None:
        return head, {'eligible': False, 'reason': 'no_prefix_evidence'}
    if type(barrier.get('head')) is not int or barrier['head'] < 0:
        raise ValueError('invalid barrier')
    # A takeover barrier fixes the boundary the quorum re-established.  The
    # replica must hold that boundary value and a contiguous run forward from
    # it; sequences before the boundary are outside what this barrier attests.
    cut = barrier['head']
    missing = next((seq for seq in range(cut, max(head, default=cut - 1) + 1) if seq not in head), None)
    if missing is not None:
        return head, {'eligible': False, 'reason': 'prefix_gap', 'sequence': missing}
    if not same_value(head[cut], barrier['value']):
        return head, {'eligible': False, 'reason': 'prefix_mismatch', 'sequence': cut}
    # The takeover barrier carries the original commitment itself.
    return head, {'eligible': True, 'reason': 'barrier_confirmed'}


def _confirmed(document, barrier):
    """Return names that confirmed the barrier value independently."""
    result = set()
    for row in document.get('confirmations', []):
        if not isinstance(row, dict):
            raise ValueError('invalid confirmation')
        if row.get('head') == barrier['head'] and same_value(row.get('value'), barrier['value']):
            result.add(row.get('replica'))
    return result


def _barrier_ready(document):
    """Check that a majority holds or confirmed the original commitment."""
    barrier = document.get('barrier')
    if barrier is None:
        return True
    if not isinstance(barrier, dict) or not isinstance(barrier.get('quorum'), list) or not barrier['quorum']:
        raise ValueError('invalid barrier')
    if type(barrier.get('head')) is not int or barrier['head'] < 0:
        raise ValueError('invalid barrier')
    replicas = document['replicas']
    quorum = list(dict.fromkeys(barrier['quorum']))
    if len(quorum) < len(replicas) // 2 + 1:
        return False
    confirmations = _confirmed(document, barrier)
    for name in quorum:
        holder = next((row for row in replicas if row['replica'] == name), None)
        if holder is None:
            return False
        if holder.get('ready'):
            head = checkpoints(holder['records'])
            if barrier['head'] in head and same_value(head[barrier['head']], barrier['value']):
                continue
        if name not in confirmations:
            return False
    return True


def promote(document):
    """Return the chosen leader, readable prefix and first writable sequence."""
    acknowledged = acknowledged_prefix(document['acknowledged']) if document.get('acknowledged') else []
    barrier = document.get('barrier')
    barrier_ok = _barrier_ready(document)
    evaluated = []
    for row in document['replicas']:
        if not row.get('ready'):
            continue
        head, verdict = _judge(row, acknowledged, barrier)
        evaluated.append({'replica': row['replica'], 'head': head, **verdict})
    if barrier is not None and not barrier_ok:
        for item in evaluated:
            item.update(eligible=False, reason='barrier_pending')
    eligible = [item for item in evaluated if item['eligible']]
    if not eligible:
        return {'leader': None, 'writable': False, 'read_prefix': [], 'next_sequence': None,
                'candidates': evaluated}
    preferred = document.get('leader')
    winner = next((item for item in eligible if item['replica'] == preferred), None)
    if winner is None:
        winner = min(eligible, key=lambda item: (-max(item['head'], default=-1), item['replica']))
    if acknowledged:
        # Only the promised order is readable.  Anything past the last saved
        # receipt is an uncommitted tail and is never served to a consumer.
        prefix = [[receipt['sequence'], receipt['value']] for receipt in acknowledged]
        next_sequence = acknowledged[-1]['sequence'] + 1
    else:
        cut = barrier['head'] if barrier is not None else (min(winner['head']) if winner['head'] else 0)
        sequences = sorted(seq for seq in winner['head'] if seq >= cut)
        prefix = [[seq, winner['head'][seq]] for seq in sequences]
        next_sequence = sequences[-1] + 1 if sequences else cut
    return {'leader': winner['replica'], 'writable': True,
            'read_prefix': prefix, 'next_sequence': next_sequence,
            'candidates': evaluated}


class Session:
    """Stateful view over one broker document for a single term change."""

    COMMANDS = ('promote', 'reconnect', 'retry', 'publish', 'confirm', 'read')

    def __init__(self, document):
        if not isinstance(document, dict):
            raise ValueError('invalid session')
        self.replicas = document.get('replicas', [])
        self.acknowledged = document.get('acknowledged', [])
        self.barrier = document.get('barrier')
        self.confirmations = list(document.get('confirmations', []))
        self.term = document.get('term', 1)
        self.leader = document.get('leader')
        self.delivered = list(document.get('delivered', []))
        self._validate()

    def _validate(self):
        if type(self.term) is not int or self.term < 1:
            raise ValueError('invalid term')
        names = set()
        for row in self.replicas:
            if not isinstance(row, dict) or not isinstance(row.get('replica'), str) or not row['replica']:
                raise ValueError('invalid replica')
            if row['replica'] in names:
                raise ValueError('duplicate replica')
            names.add(row['replica'])
            checkpoints(row.get('records', []))
        for row in self.confirmations:
            if not isinstance(row, dict) or not isinstance(row.get('replica'), str):
                raise ValueError('invalid confirmation')
        if self.acknowledged:
            acknowledged_prefix(self.acknowledged)

    def _document(self):
        return {'replicas': self.replicas, 'acknowledged': self.acknowledged,
                'barrier': self.barrier, 'confirmations': self.confirmations,
                'leader': self.leader}

    def _find(self, name):
        return next((row for row in self.replicas if row['replica'] == name), None)

    def _head(self):
        row = self._find(self.leader) if self.leader is not None else None
        return checkpoints(row['records']) if row is not None else {}

    def _writable(self):
        if self.leader is None:
            return False
        report = promote(self._document())
        return report['writable'] and report['leader'] == self.leader

    def query(self):
        """Report the readable prefix and whether writes may proceed."""
        report = promote(self._document())
        if not (report['writable'] and report['leader'] == self.leader):
            return {'leader': None, 'writable': False, 'term': self.term,
                    'read_prefix': [], 'next_sequence': None, 'candidates': report['candidates']}
        return {'leader': self.leader, 'writable': True, 'term': self.term,
                'read_prefix': report['read_prefix'], 'next_sequence': report['next_sequence']}

    def observe(self, command):
        if not isinstance(command, dict) or command.get('op') not in self.COMMANDS:
            raise ValueError('unknown session operation')
        return getattr(self, '_' + command['op'])(command)

    def _promote(self, command):
        report = promote(self._document())
        if not report['writable']:
            return {'op': 'promote', 'leader': None, 'writable': False,
                    'read_prefix': [], 'next_sequence': None, 'candidates': report['candidates']}
        target = report['leader']
        # The installed leader is sticky: a rejoining old leader cannot take over.
        if self.leader is not None and self.leader != target:
            current = next((item for item in report['candidates']
                            if item['replica'] == self.leader), None)
            if current is not None and current['eligible']:
                target = self.leader
        if target != self.leader:
            self.term += 1
            self.leader = target
        return {'op': 'promote', 'leader': self.leader, 'writable': True, 'term': self.term,
                'read_prefix': report['read_prefix'], 'next_sequence': report['next_sequence']}

    def _publish(self, command, *, op='publish'):
        value = command.get('value')
        producer = command.get('producer')
        token = command.get('token')
        if not isinstance(producer, str) or not producer or not isinstance(token, str) or not token:
            raise ValueError('invalid publish')
        if not self._writable():
            return {'op': op, 'accepted': False, 'reason': 'read_only'}
        prior = next((receipt for receipt in self.acknowledged
                      if receipt.get('producer') == producer and receipt.get('token') == token), None)
        if prior is not None:
            return {'op': op, 'accepted': True, 'duplicate': True,
                    'receipt': {key: prior.get(key) for key in
                                ('sequence', 'value', 'producer', 'token', 'term', 'receipt')}}
        head = self._head()
        next_sequence = max(head, default=-1) + 1
        sequence = command.get('sequence')
        if sequence is not None and sequence != next_sequence:
            return {'op': op, 'accepted': False, 'reason': 'sequence_conflict'}
        receipt_id = f'{self.leader}:{next_sequence}'
        row = self._find(self.leader)
        row['records'].append({'sequence': next_sequence, 'value': value, 'term': self.term})
        row.setdefault('commitments', []).append(
            {'sequence': next_sequence, 'value': value, 'term': self.term, 'receipt': receipt_id})
        receipt = {'sequence': next_sequence, 'value': value, 'producer': producer,
                   'token': token, 'term': self.term, 'receipt': receipt_id}
        self.acknowledged.append(receipt)
        self.delivered.append([next_sequence, value])
        return {'op': op, 'accepted': True, 'duplicate': False, 'receipt': receipt,
                'next_sequence': next_sequence + 1}

    def _retry(self, command):
        message = command.get('message')
        if not isinstance(message, dict):
            raise ValueError('invalid retry')
        prior = next((receipt for receipt in self.acknowledged
                      if receipt.get('producer') == message.get('producer')
                      and receipt.get('token') == message.get('token')), None)
        if prior is not None:
            return {'op': 'retry', 'accepted': True, 'duplicate': True,
                    'receipt': {key: prior.get(key) for key in
                                ('sequence', 'value', 'producer', 'token', 'term', 'receipt')}}
        if message.get('sequence') is not None and any(
                receipt['sequence'] == message['sequence'] for receipt in self.acknowledged):
            return {'op': 'retry', 'accepted': False, 'reason': 'sequence_conflict'}
        return self._publish(message, op='retry')

    def _reconnect(self, command):
        name = command.get('replica')
        row = self._find(name)
        if row is None:
            raise ValueError('unknown replica')
        if name == self.leader:
            # The current leader cannot reconnect as its own follower.
            return {'op': 'reconnect', 'replica': name, 'leader': self.leader, 'discarded': []}
        supplied_rows = list(command.get('records', [])) + list(command.get('tail', []))
        supplied = checkpoints(supplied_rows)
        head = self._head()
        leader = self._find(self.leader) if self.leader is not None else None
        discarded = [[seq, supplied[seq]] for seq in sorted(supplied)
                     if seq not in head or not same_value(supplied[seq], head[seq])]
        row['ready'] = True
        if leader is not None:
            terms = {record['sequence']: record.get('term') for record in leader['records']}
            row['records'] = [{'sequence': seq, 'value': head[seq], 'term': terms.get(seq)}
                              for seq in sorted(head)]
            row['commitments'] = [dict(proof) for proof in leader.get('commitments', [])]
        return {'op': 'reconnect', 'replica': name, 'leader': self.leader,
                'synced_through': max(head) if head else None, 'discarded': discarded}

    def _confirm(self, command):
        name = command.get('replica')
        if self._find(name) is None:
            raise ValueError('unknown replica')
        if self.barrier is None:
            return {'op': 'confirm', 'recorded': False, 'reason': 'no_barrier'}
        if not (command.get('head') == self.barrier.get('head')
                and same_value(command.get('value'), self.barrier.get('value'))):
            return {'op': 'confirm', 'recorded': False, 'reason': 'barrier_mismatch'}
        self.confirmations = [row for row in self.confirmations if row.get('replica') != name]
        self.confirmations.append({'replica': name, 'head': command['head'], 'value': command['value']})
        return {'op': 'confirm', 'recorded': True, 'barrier_ready': _barrier_ready(self._document())}

    def _read(self, command):
        state = self.query()
        receipts = [{'sequence': receipt['sequence'], 'value': receipt['value'],
                     'producer': receipt.get('producer'), 'token': receipt.get('token'),
                     'receipt': receipt.get('receipt')}
                    for receipt in sorted(self.acknowledged, key=lambda item: item['sequence'])]
        return {'op': 'read', **state, 'delivered': self.delivered, 'receipts': receipts}

    def snapshot(self):
        return {'term': self.term, 'leader': self.leader, 'replicas': self.replicas,
                'acknowledged': self.acknowledged, 'barrier': self.barrier,
                'confirmations': self.confirmations, 'delivered': self.delivered}


def session(document):
    """Apply an ordered command list and return the results and saved state."""
    if not isinstance(document, dict) or not isinstance(document.get('commands'), list):
        raise ValueError('invalid session document')
    view = Session(document)
    results = [view.observe(command) for command in document['commands']]
    return {**view.snapshot(), 'results': results}
