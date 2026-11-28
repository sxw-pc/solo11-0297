"""Select notifications due for delivery as of a local clock tick."""
from .schedule import schedule


def due(document):
    tick = document['at']
    choices = sorted(schedule(document['schedule']), key=lambda row: (row['due'], row['message']))
    return {'eligible': [row['message'] for row in choices if row['due'] <= tick < row['expires']]}
