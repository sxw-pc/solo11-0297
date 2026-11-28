"""Allocate each partition to one subscribed consumer."""
from .membership import members


def assign(document):
    eligible = members(document['members'])
    assignment = {member: [] for member in eligible}
    unassigned = []
    for topic, partition in sorted((row['topic'], row['partition']) for row in document['partitions']):
        target = min((member for member, topics in eligible.items() if topic in topics),
                     key=lambda member: (len(assignment[member]), member), default=None)
        token = [topic, partition]
        if target is None:
            unassigned.append(token)
        else:
            assignment[target].append(token)
    return {'members': assignment, 'unassigned': unassigned}
