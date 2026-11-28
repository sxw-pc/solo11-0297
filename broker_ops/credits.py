"""Normalize one producer message's declared credit weight."""


def charge(message):
    units = message['units']
    if type(units) is not int or units <= 0:
        raise ValueError('invalid message credit')
    return units
