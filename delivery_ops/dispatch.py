"""Expand channel delivery into one synthetic envelope per recipient."""
from .subscriptions import recipients


def dispatch(document):
    output = []
    for message in document['messages']:
        for recipient in recipients(document['subscriptions'], message['channel'], message['tick']):
            output.append({'message': message['id'], 'recipient': recipient, 'payload': message['payload']})
    return {'envelopes': output}
