"""Resolve the addresses associated with an active notification channel."""


def recipients(rows, channel, tick):
    return sorted({row['recipient'] for row in rows if row['channel'] == channel
                   and row['start'] <= tick < row['stop']})
