"""Durable batch journal that makes recovery transactions atomic.

The journal is a single JSON document rewritten atomically (temp file plus
``os.replace``).  A recovery transaction is only visible as a *prepared* entry
while its steps run; the committed balance moves at close time.  Opening a
journal whose process died before closing discards every stale prepared entry,
so retrying the recovery can never apply a step twice.
"""
import json
import os
from pathlib import Path


class Ledger:
    def __init__(self, path):
        self.path = Path(path)
        if self.path.exists():
            self.state = json.loads(self.path.read_text(encoding='utf-8'))
            stale = [entry for entry in self.state['entries'] if entry['status'] == 'prepared']
            if stale:
                # The previous process vanished before close: roll the
                # prepared transaction back before anyone can read it.
                self.state['entries'] = [
                    entry for entry in self.state['entries'] if entry['status'] != 'prepared'
                ]
                self._persist()
        else:
            self.state = {'balance': None, 'entries': []}
            self._persist()

    def _persist(self):
        tmp = self.path.with_name(self.path.name + '.tmp')
        with open(tmp, 'w', encoding='utf-8') as handle:
            json.dump(self.state, handle, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)

    def _prepared_entry(self, batch_id):
        for entry in reversed(self.state['entries']):
            if entry['batch_id'] == batch_id and entry['status'] == 'prepared':
                return entry
        raise KeyError(batch_id)

    def begin(self, batch_id, kind, start_balance, planned):
        for entry in self.state['entries']:
            if entry['batch_id'] == batch_id and entry['status'] == 'committed' and entry['processed']:
                raise ValueError(f'batch {batch_id} is already closed')
        if self.state['balance'] is None:
            self.state['balance'] = start_balance
        elif self.state['balance'] != start_balance:
            raise ValueError('document balance does not match the ledger balance')
        entry = {
            'batch_id': batch_id,
            'kind': kind,
            'status': 'prepared',
            'start_balance': start_balance,
            'planned': list(planned),
            'steps': [],
            'processed': [],
            'quarantined': [],
            'balance': None,
        }
        self.state['entries'].append(entry)
        self._persist()
        return entry

    def step(self, batch_id, message_id, balance):
        entry = self._prepared_entry(batch_id)
        entry['steps'].append({'id': message_id, 'balance': balance})
        self._persist()

    def rollback(self, batch_id):
        self.state['entries'] = [
            entry
            for entry in self.state['entries']
            if not (entry['batch_id'] == batch_id and entry['status'] == 'prepared')
        ]
        self._persist()

    def close(self, batch_id, final_balance, processed, quarantined):
        entry = self._prepared_entry(batch_id)
        entry['status'] = 'committed'
        entry['balance'] = final_balance
        entry['processed'] = list(processed)
        entry['quarantined'] = list(quarantined)
        self.state['balance'] = final_balance
        self._persist()
        return dict(entry)

    @property
    def balance(self):
        return self.state['balance']

    def prepared(self, batch_id):
        return [
            dict(entry)
            for entry in self.state['entries']
            if entry['batch_id'] == batch_id and entry['status'] == 'prepared'
        ]

    def history(self, batch_id):
        entries = [
            dict(entry)
            for entry in self.state['entries']
            if entry['batch_id'] == batch_id and entry['status'] == 'committed'
        ]
        if not entries:
            raise KeyError(batch_id)
        return entries
