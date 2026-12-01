"""Validate ordered synthetic broker segments before range operations.

A physical segment is a JSON object with an ``id`` and a list of records.
``records`` validates one flat, offset-ordered log.  The rebuild machinery uses
``segment_members`` / ``read_segments`` to learn exactly which members (keys and
records) and which concrete positions (offsets) a physical segment owns; those
facts decide whether whole-segment reclamation is safe after a replacement has
been installed.
"""


def records(rows):
    indexed = {}
    for row in rows:
        offset = row['offset']
        if type(offset) is not int or offset < 0 or offset in indexed:
            raise ValueError('invalid or duplicate offset')
        indexed[offset] = row
    return [indexed[offset] for offset in sorted(indexed)]


def segment_members(segment):
    """Read one physical segment into its validated ordered members.

    Returns the segment id, its ordered records, the concrete log positions
    (offsets) it occupies, its min/max position and the keys it carries.
    """
    segment_id = segment.get('id')
    if not isinstance(segment_id, str) or not segment_id:
        raise ValueError('invalid segment id')
    rows = records(segment.get('records', []))
    positions = [row['offset'] for row in rows]
    return {
        'id': segment_id,
        'records': rows,
        'positions': positions,
        'min_position': positions[0] if positions else None,
        'max_position': positions[-1] if positions else None,
        'keys': sorted({row['key'] for row in rows}),
    }


def read_segments(segments):
    """Validate and read every physical segment in a partition.

    Segment ids must be unique; offsets are validated per segment (the rebuild
    layer merges segments and rejects cross-segment offset collisions).
    """
    members = [segment_members(segment) for segment in segments]
    ids = [member['id'] for member in members]
    if len(set(ids)) != len(ids):
        raise ValueError('duplicate segment id')
    return members


def owns_position(member, position):
    """True when the segment physically holds the given log position."""
    return position in member['positions']


def within_frontier(member, frontier):
    """Every position owned by the segment is at or below ``frontier``.

    A replacement built at that frontier can therefore overwrite (compact)
    the segment's whole position range; a segment reaching past the frontier
    must not be reclaimed yet.
    """
    return member['max_position'] is not None and member['max_position'] <= frontier
