"""Validate replica logs against producer-acknowledged prefix evidence.

A replica's log may be longer than the prefix the broker ever promised to a
producer.  Only the contiguous entries covered by saved success receipts may
be replayed; entries after that head are uncommitted tails.  A replica can
attest the head with a commitment proof supplied by the authorizer.  The proof
must identify the same sequence, value, term and receipt as the
acknowledgment, otherwise it only describes a different term's branch and
cannot stand in for the promised prefix.
"""


def same_value(left, right):
    """Compare JSON values without treating booleans as integers."""
    return type(left) is type(right) and left == right


def checkpoints(rows):
    """Return the visible value for each logical sequence in one replica log."""
    result = {}
    for row in rows:
        seq = row['sequence']
        if type(seq) is not int or seq < 0 or seq in result:
            raise ValueError('invalid or duplicate sequence')
        result[seq] = row['value']
    return result


def acknowledged_prefix(rows):
    """Return the saved success receipts as one contiguous run of sequences."""
    if not isinstance(rows, list) or not rows:
        raise ValueError('missing acknowledged prefix')
    indexed = {}
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError('invalid acknowledged entry')
        seq = row['sequence']
        if type(seq) is not int or seq < 0 or seq in indexed or 'value' not in row:
            raise ValueError('invalid or duplicate acknowledged sequence')
        indexed[seq] = dict(row)
    ordered = [indexed[seq] for seq in sorted(indexed)]
    for previous, row in zip(ordered, ordered[1:]):
        if row['sequence'] != previous['sequence'] + 1:
            raise ValueError('acknowledged prefix is not contiguous')
    return ordered


def prefix_matches(head, acknowledged):
    """Check that a replica log contains the whole promised prefix unchanged."""
    for receipt in acknowledged:
        seq = receipt['sequence']
        if seq not in head:
            return False, {'code': 'prefix_gap', 'sequence': seq}
        if not same_value(head[seq], receipt['value']):
            return False, {'code': 'prefix_mismatch', 'sequence': seq,
                           'expected': receipt['value'], 'actual': head[seq]}
    return True, None


def verify_commitment(commitments, head):
    """Return the proof attesting a head row, or why no usable proof exists."""
    if not isinstance(commitments, list) or not commitments:
        return None, {'code': 'missing_commitment', 'sequence': head['sequence']}
    closest = None
    for proof in commitments:
        if not isinstance(proof, dict):
            continue
        if proof.get('sequence') != head['sequence'] or not same_value(proof.get('value'), head['value']):
            continue
        if 'term' in head and proof.get('term') != head['term']:
            closest = closest or {'code': 'commitment_term_mismatch', 'sequence': head['sequence'],
                                  'expected': head['term'], 'actual': proof.get('term')}
            continue
        if 'receipt' in head and proof.get('receipt') != head['receipt']:
            closest = closest or {'code': 'commitment_receipt_mismatch', 'sequence': head['sequence'],
                                  'expected': head['receipt'], 'actual': proof.get('receipt')}
            continue
        return proof, None
    return None, closest or {'code': 'missing_commitment', 'sequence': head['sequence']}
