"""Model ordered balance changes performed by a message handler."""


def apply(balance, message):
    changed = balance + message['delta']
    if changed < 0 or changed > message['limit']:
        raise ValueError('local balance would be outside its range')
    return changed
