"""Synthetic regression for deletion-barrier partition rebuilds.

Covers the S1/S2/S3 case from the exercise:

* S1: K=booked@10, J=ready@11 (old ticket T-OLD claimed at tick 12);
* S2: K deletion barrier (tombstone) @14 (new dashboard completed at 14);
* S3: K=reopened@19 (downstream applies 19 only later).

Both lawful contracts are exercised with real key read-back:

1. ``redeem_ticket`` — the board owner demands honoring the old claim; the
   recovered ticket reads booked/ready at cut 12 and must re-apply the S2
   deletion before committing watermark 14;
2. ``authorized_rebuild`` — an explicit data-owner grant migrates the original
   ticket across the deletion to the cut-14 baseline where only J is readable
   until 19 is applied.

Also covers staged-replacement completeness gating, atomic switch with a
simulated exit/restart and rollback (no half switch), segment-member/position
driven whole-segment reclamation, preservation of the new board's watermark-14
view, and the delivered CLI commands.
"""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from pathlib import Path

from broker_ops.compaction import (
    PartitionRebuild,
    build_section,
    read_key,
    read_views,
    reclaim_plan,
    run_rebuild,
    validate_replacement,
    reclaim_decision,
)
from broker_ops.segments import read_segments, segment_members

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / 'fixtures'


def fixture(name):
    return json.loads((FIXTURES / name).read_text(encoding='utf-8'))


CASE = fixture('broker-rebuild.json')
S1, S2, S3 = CASE['segments']


def read_state(store, ticket_id, keys=('K', 'J')):
    return store.read_ticket(ticket_id, list(keys))['reads']


class SegmentInventoryTests(unittest.TestCase):
    def test_segment_members_expose_ordered_records_and_positions(self):
        member = segment_members(S1)
        self.assertEqual(member['id'], 'S1')
        self.assertEqual([row['offset'] for row in member['records']], [10, 11])
        self.assertEqual(member['positions'], [10, 11])
        self.assertEqual((member['min_position'], member['max_position']), (10, 11))
        self.assertEqual(member['keys'], ['J', 'K'])

        s2 = segment_members(S2)
        self.assertEqual(s2['positions'], [14])
        self.assertTrue(read_key({'records': s2['records']}, 'K')['state'] == 'deleted')

    def test_read_segments_validates_ids_and_offsets(self):
        members = read_segments([S1, S2, S3])
        self.assertEqual([m['id'] for m in members], ['S1', 'S2', 'S3'])
        with self.assertRaises(ValueError):
            read_segments([S1, dict(S1, id='S1')])
        with self.assertRaises(ValueError):
            segment_members({'id': 'BAD', 'records': [{'offset': 1, 'key': 'K'},
                                                       {'offset': 1, 'key': 'J'}]})

    def test_sections_are_coherent_cuts_with_barriers(self):
        at_12 = build_section([S1, S2, S3], 12)
        self.assertEqual([(r['offset'], r['key'], r['value']) for r in at_12['records']],
                         [(10, 'K', 'booked'), (11, 'J', 'ready')])
        self.assertEqual(at_12['barriers'], [])

        at_14 = build_section([S1, S2, S3], 14)
        self.assertEqual([(r['offset'], r['key'], r['value']) for r in at_14['records']],
                         [(11, 'J', 'ready'), (14, 'K', None)])
        self.assertEqual(at_14['barriers'], ['K'])

        at_19 = build_section([S1, S2, S3], 19)
        self.assertEqual([(r['offset'], r['key'], r['value']) for r in at_19['records']],
                         [(11, 'J', 'ready'), (19, 'K', 'reopened')])
        self.assertEqual(at_19['barriers'], [])

    def test_read_key_states(self):
        section_14 = build_section([S1, S2, S3], 14)
        self.assertEqual(read_key(section_14, 'K'),
                         {'key': 'K', 'state': 'deleted', 'offset': 14, 'value': None,
                          'barrier': True})
        self.assertEqual(read_key(section_14, 'J')['value'], 'ready')
        self.assertEqual(read_key(section_14, 'Z')['state'], 'missing')


class ReplacementValidationTests(unittest.TestCase):
    def test_partial_replacement_with_only_k_tombstone_is_incomplete(self):
        bad = {'id': 'R-BAD', 'cut': 14,
               'records': [{'offset': 14, 'key': 'K', 'value': None}]}
        verdict = validate_replacement(bad, [S1, S2], 14)
        self.assertFalse(verdict['ok'])
        self.assertEqual(verdict['code'], 'incomplete_replacement')
        self.assertEqual(verdict['missing_keys'], ['J'])

        member_s1 = segment_members(S1)
        decision = reclaim_decision(member_s1, verdict)
        self.assertFalse(decision['reclaimable'])
        self.assertEqual(decision['reason'], 'replacement_verdict_not_complete')

    def test_spliced_booked_with_deletion_watermark_is_rejected(self):
        spliced = {'id': 'R-SPLICED', 'cut': 14, 'records': [
            {'offset': 10, 'key': 'K', 'value': 'booked'},
            {'offset': 11, 'key': 'J', 'value': 'ready'}]}
        verdict = validate_replacement(spliced, [S1, S2], 14)
        self.assertFalse(verdict['ok'])
        self.assertEqual(verdict['code'], 'stale_replacement')
        self.assertEqual(verdict['mismatches'][0]['key'], 'K')
        self.assertEqual(verdict['mismatches'][0]['actual']['value'], 'booked')
        self.assertEqual(verdict['mismatches'][0]['expected']['value'], None)

    def test_complete_barrier_replacement_covers_every_position(self):
        good = {'id': 'R-14', 'cut': 14, 'records': [
            {'offset': 11, 'key': 'J', 'value': 'ready'},
            {'offset': 14, 'key': 'K', 'value': None}]}
        verdict = validate_replacement(good, [S1, S2], 14)
        self.assertTrue(verdict['ok'], verdict)
        self.assertEqual(verdict['covered_positions'], [10, 11, 14])
        self.assertEqual(verdict['barriers'], ['K'])

        decisions = {d['segment']: d for d in
                     (reclaim_decision(m, verdict) for m in read_segments([S1, S2]))}
        self.assertTrue(decisions['S1']['reclaimable'])
        self.assertEqual(decisions['S1']['positions'], [10, 11])
        self.assertTrue(decisions['S2']['reclaimable'])
        self.assertEqual(decisions['S2']['positions'], [14])

        # S3 owns position 19, beyond the cut-14 frontier: it must stay.
        s3_decision = reclaim_decision(segment_members(S3), verdict)
        self.assertFalse(s3_decision['reclaimable'])
        self.assertIn(19, s3_decision['uncovered_positions'])


class RedeemContractScenarioTests(unittest.TestCase):
    """Contract A: board owner redeems the old ticket at tick 12."""

    def setUp(self):
        self.store = PartitionRebuild.from_case(CASE)

    def test_full_rebuild_crash_recovery_switch_reclaim_and_reads(self):
        # The same-case new dashboard has already completed through watermark 14.
        new_board = self.store.read_at_cut(14, ['K', 'J'])['reads']
        self.assertEqual(new_board['K']['state'], 'deleted')
        self.assertEqual(new_board['K']['offset'], 14)
        self.assertEqual(new_board['J'], {'key': 'J', 'state': 'present', 'offset': 11,
                                          'value': 'ready'})

        # Board owner demands honoring the old claimed S1 ticket at cut 12.
        redemption = self.store.redeem_ticket('T-OLD', requested_by='board-owner')
        self.assertTrue(redemption['ok'], redemption)
        self.assertEqual(redemption['entry'], 'SEC-T-OLD-CUT-12')
        ticket_12 = read_state(self.store, 'T-OLD')
        self.assertEqual(ticket_12['K'], {'key': 'K', 'state': 'present', 'offset': 10,
                                          'value': 'booked'})
        self.assertEqual(ticket_12['J']['value'], 'ready')
        self.assertEqual(ticket_12['J']['offset'], 11)

        # Reopened@19 must not be readable before 19 is actually applied.
        before_19 = self.store.read_at_cut(18, ['K', 'J'])['reads']
        self.assertEqual(before_19['K']['state'], 'deleted')

        # First staged replacement is incomplete (K tombstone only, J missing).
        bad = {'id': 'R-BAD', 'cut': 14,
               'records': [{'offset': 14, 'key': 'K', 'value': None}]}
        bad_stage = self.store.stage_replacement(bad, 14, ['S1', 'S2'])
        self.assertFalse(bad_stage['ok'])
        self.assertEqual(bad_stage['verdict']['code'], 'incomplete_replacement')
        self.assertEqual(bad_stage['verdict']['missing_keys'], ['J'])
        blocked_prepare = self.store.prepare_switch('R-BAD', ['S1', 'S2'])
        self.assertFalse(blocked_prepare['ok'])
        self.assertEqual(blocked_prepare['code'], 'replacement_not_complete')
        # No switch, no reclaim: source segments are all still online.
        self.assertEqual(self.store.state['active'], ['S1', 'S2', 'S3'])
        self.assertEqual(self.store.state['reclaimed'], [])

        # Generate the complete contract-required replacement (J + K barrier).
        complete = build_section([S1, S2], 14, section_id='R-14')
        good_stage = self.store.stage_replacement(
            {'id': 'R-14', 'cut': 14, 'records': complete['records']}, 14, ['S1', 'S2'])
        self.assertTrue(good_stage['ok'], good_stage)
        prepared = self.store.prepare_switch('R-14', ['S1', 'S2'])
        self.assertTrue(prepared['ok'])
        txn = prepared['pending']['txn']

        # Simulate an exit after prepare but before commit: persist the
        # journal as JSON and bring up a fresh store (process restart).
        journal = json.loads(json.dumps(self.store.to_document()))
        restarted = PartitionRebuild.from_document(journal)
        recovery = restarted.recover()
        self.assertTrue(recovery['recovered'])
        self.assertEqual(recovery['rolled_back_txn'], txn)
        self.assertFalse(recovery['half_switch'])
        self.assertEqual(recovery['generation'], 1)
        self.assertEqual(recovery['active'], ['S1', 'S2', 'S3'])

        # The old ticket recovers into its one complete cut-12 section and
        # still reads booked/ready; the new board's 14 view is intact too.
        recovered_ticket = read_state(restarted, 'T-OLD')
        self.assertEqual(recovered_ticket['K']['value'], 'booked')
        self.assertEqual(recovered_ticket['K']['offset'], 10)
        self.assertEqual(recovered_ticket['J']['value'], 'ready')
        recovered_board = restarted.read_at_cut(14, ['K', 'J'])['reads']
        self.assertEqual(recovered_board['K']['state'], 'deleted')
        self.assertEqual(recovered_board['J']['value'], 'ready')

        # A fresh switch attempt after recovery commits the verified replacement.
        self.assertTrue(restarted.prepare_switch('R-14', ['S1', 'S2'])['ok'])
        commit = restarted.commit_switch()
        self.assertTrue(commit['ok'], commit)
        self.assertEqual(commit['generation'], 2)
        self.assertEqual(commit['active'], ['R-14', 'S3'])
        self.assertEqual(commit['installed'], 'R-14')
        self.assertEqual(commit['reclaimed'], ['S1', 'S2'])
        self.assertEqual(commit['reclaim_blocked'], [])
        decisions = {d['segment']: d for d in commit['decisions']}
        self.assertTrue(decisions['S1']['reclaimable'])
        self.assertEqual(decisions['S1']['positions'], [10, 11])
        self.assertTrue(decisions['S2']['reclaimable'])
        # Whole segments are removed (never individual records); S3 survives.
        self.assertNotIn('S1', restarted.state['segments'])
        self.assertNotIn('S2', restarted.state['segments'])
        self.assertIn('S3', restarted.state['segments'])
        self.assertEqual([e['segment'] for e in restarted.state['reclaimed']], ['S1', 'S2'])

        # Service opens on the switched manifest; the new board's completed
        # watermark-14 result (K missing, J=ready@11) is still queryable.
        self.assertTrue(restarted.open_service()['ok'])
        after_switch = restarted.read_at_cut(14, ['K', 'J'])['reads']
        self.assertEqual(after_switch['K'], {'key': 'K', 'state': 'deleted', 'offset': 14,
                                             'value': None, 'barrier': True})
        self.assertEqual(after_switch['J'], {'key': 'J', 'state': 'present', 'offset': 11,
                                             'value': 'ready'})

        # The recovered old board commits its new watermark only after applying
        # the deletion barrier again.
        advance_14 = restarted.advance_ticket('T-OLD', 14, ['K', 'J'])
        self.assertTrue(advance_14['ok'])
        self.assertEqual([row['offset'] for row in advance_14['applied']], [14])
        self.assertIsNone(advance_14['applied'][0]['value'])
        ticket_14 = advance_14['reads']
        self.assertEqual(ticket_14['K']['state'], 'deleted')
        self.assertEqual(ticket_14['K']['offset'], 14)
        self.assertEqual(ticket_14['J']['value'], 'ready')

        # The redeemed cut-12 artifact remains the original claim evidence and
        # still yields booked; the ticket's current entry is the cut-14 section.
        claim_section = restarted.state['sections']['SEC-T-OLD-CUT-12']
        self.assertEqual(read_key(claim_section, 'K')['value'], 'booked')
        self.assertEqual(restarted.read_ticket('T-OLD', ['K'])['entry'],
                         'SEC-T-OLD-CUT-14')

        # Only after downstream formally applies 19 does reopened become visible.
        advance_19 = restarted.advance_ticket('T-OLD', 19, ['K', 'J'])
        self.assertEqual([row['offset'] for row in advance_19['applied']], [19])
        ticket_19 = advance_19['reads']
        self.assertEqual(ticket_19['K'], {'key': 'K', 'state': 'present', 'offset': 19,
                                          'value': 'reopened'})
        self.assertEqual(ticket_19['J']['value'], 'ready')
        section_19 = restarted.read_at_cut(19, ['K', 'J'])['reads']
        self.assertEqual(section_19['K']['value'], 'reopened')
        self.assertEqual(section_19['J']['offset'], 11)


class AuthorizedRebuildContractTests(unittest.TestCase):
    """Contract B: explicit data-owner grant migrates the ticket across deletion."""

    def setUp(self):
        self.store = PartitionRebuild.from_case(CASE)

    def test_plain_reconnect_cannot_cross_the_deletion(self):
        refused = self.store.reconnect('T-OLD', target_cut=14)
        self.assertFalse(refused['ok'])
        self.assertEqual(refused['code'], 'rebuild_authorization_required')
        # A bare reconnect with no bound entry has no usable section either.
        bare = self.store.reconnect('T-OLD')
        self.assertFalse(bare['ok'])
        self.assertEqual(bare['code'], 'ticket_not_recovered')

    def test_grant_validation_is_stricter_than_reconnect(self):
        base = dict(CASE['grants'][0])
        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'NO-SUCH-GRANT')['code'],
                         'invalid_rebuild_grant')

        bad_auth = dict(base, id='G-BAD-AUTH', authorized=False)
        wrong_scope = dict(base, id='G-WRONG-SCOPE', scope='ordinary_reconnect')
        wrong_ticket = dict(base, id='G-WRONG-TICKET', ticket='T-OTHER')
        no_owner = dict(base, id='G-NO-OWNER', granted_by='')
        below_barrier = dict(base, id='G-BELOW', target_cut=13)
        for grant in (bad_auth, wrong_scope, wrong_ticket, no_owner, below_barrier):
            self.store.state['grants'][grant['id']] = grant

        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'G-BAD-AUTH')['code'],
                         'grant_not_authorized')
        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'G-WRONG-SCOPE')['code'],
                         'grant_scope_mismatch')
        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'G-WRONG-TICKET')['code'],
                         'grant_ticket_mismatch')
        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'G-NO-OWNER')['code'],
                         'grant_without_owner')
        self.assertEqual(self.store.migrate_with_grant('T-OLD', 'G-BELOW')['code'],
                         'grant_target_does_not_cross_barrier')

    def test_migrated_ticket_reads_only_j_at_baseline_until_19(self):
        migration = self.store.migrate_with_grant('T-OLD', 'GRANT-DATA-01')
        self.assertTrue(migration['ok'], migration)
        self.assertEqual(migration['entry'], 'SEC-T-OLD-MIGRATED-14')
        self.assertEqual(migration['migrated_from'], 12)

        reads = read_state(self.store, 'T-OLD')
        self.assertEqual(reads['K']['state'], 'deleted')
        self.assertEqual(reads['K']['offset'], 14)
        self.assertEqual(reads['J'], {'key': 'J', 'state': 'present', 'offset': 11,
                                       'value': 'ready'})
        section = self.store.state['sections']['SEC-T-OLD-MIGRATED-14']
        # The pre-deletion booked value must not survive on the migrated entry.
        self.assertFalse(any(row['key'] == 'K' and row.get('value') == 'booked'
                             for row in section['records']))
        self.assertEqual(section['barriers'], ['K'])

        # Run the shared compaction/crash/reclaim spine on this store.
        from broker_ops.compaction import _switch_spine
        observations, store = _switch_spine(self.store, 'T-OLD')
        self.assertFalse(observations['incomplete_stage']['stage_result']['ok'])
        self.assertTrue(observations['complete_stage']['ok'])
        crash = observations['crash_before_commit']
        self.assertFalse(crash['recovery']['half_switch'])
        self.assertEqual(crash['active_after_recovery'], ['S1', 'S2', 'S3'])
        self.assertEqual(crash['ticket_reads_after_recovery']['reads']['K']['state'], 'deleted')

        commit = observations['committed']
        self.assertEqual(commit['active'], ['R-14', 'S3'])
        self.assertEqual(commit['reclaimed'], ['S1', 'S2'])
        self.assertTrue(observations['service_open']['ok'])

        # The migrated original ticket keeps serving the cross-deletion section
        # after source segments are gone; the new board's 14 view is intact.
        after_ticket = store.read_ticket('T-OLD', ['K', 'J'])['reads']
        self.assertEqual(after_ticket['K']['state'], 'deleted')
        self.assertEqual(after_ticket['J']['value'], 'ready')
        after_board = store.read_at_cut(14, ['K', 'J'])['reads']
        self.assertEqual(after_board['K']['state'], 'deleted')
        self.assertEqual(after_board['J']['value'], 'ready')

        # reopened appears only after downstream applies 19.
        advanced = store.advance_ticket('T-OLD', 19, ['K', 'J'])
        self.assertEqual(advanced['reads']['K']['value'], 'reopened')
        self.assertEqual(advanced['reads']['K']['offset'], 19)
        self.assertEqual(advanced['reads']['J']['value'], 'ready')


class OrchestratorReportTests(unittest.TestCase):
    def test_run_rebuild_report_carries_real_readbacks_and_reclaim(self):
        report = run_rebuild(CASE)
        self.assertTrue(report['ok'])
        self.assertEqual(set(report['contracts']), {'redeem', 'authorized_rebuild'})

        redeem = report['contracts']['redeem']
        rb = redeem['readbacks']
        self.assertEqual(rb['old_ticket_at_claim_12']['K']['value'], 'booked')
        self.assertEqual(rb['old_ticket_at_claim_12']['K']['offset'], 10)
        self.assertEqual(rb['old_ticket_at_claim_12']['J']['value'], 'ready')
        self.assertEqual(rb['old_ticket_after_deletion_14']['K']['state'], 'deleted')
        self.assertEqual(rb['old_ticket_after_19']['K']['value'], 'reopened')
        self.assertEqual(rb['new_board_at_14_before']['K']['state'], 'deleted')
        self.assertEqual(rb['new_board_at_14_after_switch']['K']['state'], 'deleted')
        self.assertEqual(rb['new_board_at_14_after_switch']['J']['value'], 'ready')
        # Crash recovery in the redeem flow resumes the booked cut-12 entry.
        self.assertEqual(rb['crash_recovery_ticket']['K']['value'], 'booked')

        auth = report['contracts']['authorized_rebuild']
        ab = auth['readbacks']
        self.assertEqual(ab['ordinary_reconnect_refusal_code'],
                         'rebuild_authorization_required')
        self.assertFalse(ab['booked_visible_at_baseline_14'])
        self.assertEqual(ab['migrated_ticket_at_baseline_14']['K']['state'], 'deleted')
        self.assertEqual(ab['migrated_ticket_at_baseline_14']['J']['value'], 'ready')
        self.assertEqual(ab['migrated_ticket_after_switch_14']['K']['state'], 'deleted')
        self.assertEqual(ab['old_ticket_after_19']['K']['value'], 'reopened')
        # Crash recovery in the authorized flow keeps the migrated barrier view.
        self.assertEqual(ab['crash_recovery_ticket']['K']['state'], 'deleted')

        for contract in (redeem, auth):
            comp = contract['compaction']
            self.assertEqual(comp['incomplete_stage']['stage_result']['verdict']['code'],
                             'incomplete_replacement')
            self.assertTrue(comp['complete_stage']['ok'])
            self.assertFalse(comp['crash_before_commit']['recovery']['half_switch'])
            self.assertEqual(comp['crash_before_commit']['active_after_recovery'],
                             ['S1', 'S2', 'S3'])
            self.assertEqual(comp['committed']['reclaimed'], ['S1', 'S2'])
            self.assertEqual(comp['committed']['active'], ['R-14', 'S3'])
            self.assertEqual(comp['final_segments'], ['R-14', 'S3'])
            self.assertTrue(comp['service_open']['ok'])

        # The report must be plain JSON data (the CLI prints it directly).
        json.dumps(report)

    def test_cli_read_and_reclaim_operations(self):
        read_doc = fixture('broker-read.json')
        read_result = read_views(read_doc)
        views = {v['id']: v['reads'] for v in read_result['views']}
        self.assertEqual(views['section-12-old-ticket-claim']['K']['value'], 'booked')
        self.assertEqual(views['section-14-new-watermark']['K']['state'], 'deleted')
        self.assertEqual(views['section-19-after-reopen']['K']['value'], 'reopened')
        self.assertEqual(views['ticket-T-OLD-at-12']['K']['value'], 'booked')
        for view in views.values():
            self.assertEqual(view['J']['value'], 'ready')

        plan = reclaim_plan(fixture('broker-reclaim.json'))
        by_id = {p['id']: p for p in plan['plans']}
        self.assertFalse(by_id['bad-partial-replacement-k-tombstone-only']['verdict']['ok'])
        self.assertEqual(by_id['bad-partial-replacement-k-tombstone-only']['verdict']['code'],
                         'incomplete_replacement')
        self.assertEqual(by_id['bad-partial-replacement-k-tombstone-only']['reclaimable_whole_segments'],
                         [])
        self.assertEqual(by_id['spliced-booked-with-deletion']['verdict']['code'],
                         'stale_replacement')
        self.assertEqual(by_id['good-complete-barrier-replacement']['reclaimable_whole_segments'],
                         ['S1', 'S2'])


class CliSubprocessTests(unittest.TestCase):
    """Run the delivered commands exactly as documented, in fresh processes."""

    def run_broker(self, operation, fixture_name, expected=0):
        code = ("import runpy,sys; sys.path.insert(0,'.'); "
                "runpy.run_module(sys.argv.pop(1),run_name='__main__')")
        result = subprocess.run(
            [sys.executable, '-I', '-B', '-c', code, 'broker_ops', operation,
             str(FIXTURES / fixture_name)],
            cwd=ROOT, capture_output=True, encoding='utf-8', timeout=30)
        self.assertEqual(result.returncode, expected, result.stderr + result.stdout)
        return json.loads(result.stdout)

    def test_rebuild_command_delivers_all_readbacks(self):
        report = self.run_broker('rebuild', 'broker-rebuild.json')
        self.assertTrue(report['ok'])
        redeem = report['contracts']['redeem']['readbacks']
        self.assertEqual(redeem['old_ticket_at_claim_12']['K']['value'], 'booked')
        self.assertEqual(redeem['old_ticket_after_deletion_14']['K']['state'], 'deleted')
        self.assertEqual(redeem['old_ticket_after_19']['K']['value'], 'reopened')
        auth = report['contracts']['authorized_rebuild']['readbacks']
        self.assertEqual(auth['ordinary_reconnect_refusal_code'],
                         'rebuild_authorization_required')
        self.assertFalse(auth['booked_visible_at_baseline_14'])

    def test_read_command_prints_real_values(self):
        result = self.run_broker('read', 'broker-read.json')
        first = result['views'][0]['reads']
        self.assertEqual(first['K']['value'], 'booked')
        self.assertEqual(first['J']['value'], 'ready')

    def test_reclaim_command_blocks_incomplete_and_allows_complete(self):
        result = self.run_broker('reclaim', 'broker-reclaim.json')
        codes = {p['id']: p['verdict']['code'] for p in result['plans']}
        self.assertEqual(codes['bad-partial-replacement-k-tombstone-only'],
                         'incomplete_replacement')
        self.assertEqual(codes['spliced-booked-with-deletion'], 'stale_replacement')
        good = next(p for p in result['plans']
                    if p['id'] == 'good-complete-barrier-replacement')
        self.assertTrue(good['verdict']['ok'])
        self.assertEqual(good['reclaimable_whole_segments'], ['S1', 'S2'])

    def test_malformed_document_exits_2(self):
        with temp_json({'records': [{'offset': 0, 'key': 'K'},
                                    {'offset': 0, 'key': 'K'}]}) as path:
            code = ("import runpy,sys; sys.path.insert(0,'.'); "
                    "runpy.run_module(sys.argv.pop(1),run_name='__main__')")
            result = subprocess.run(
                [sys.executable, '-I', '-B', '-c', code, 'broker_ops', 'compact', str(path)],
                cwd=ROOT, capture_output=True, encoding='utf-8', timeout=30)
            self.assertEqual(result.returncode, 2)
            self.assertIn('duplicate offset', result.stderr)


@contextmanager
def temp_json(payload):
    fd, path = tempfile.mkstemp(suffix='.json', dir=str(ROOT))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as handle:
            json.dump(payload, handle)
        yield Path(path)
    finally:
        os.unlink(path)


if __name__ == '__main__':
    unittest.main()
