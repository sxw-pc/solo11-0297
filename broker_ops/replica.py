"""Select the visible last entry for each logical sequence."""


def checkpoints(rows):
    result = {}
    for row in rows:
        seq = row['sequence']
        if type(seq) is not int or seq < 0 or seq in result:
            raise ValueError('invalid or duplicate sequence')
        result[seq] = row['value']
    return result
