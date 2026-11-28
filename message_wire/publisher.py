"""Serialize the existing literal wire command."""


def emit(payload):
    return b'L' + payload


def plans(messages):
    return [(key, emit(payload)) for key, payload in messages]
