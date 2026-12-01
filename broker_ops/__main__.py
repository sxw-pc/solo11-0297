"""Execute local middleware operations on synthetic JSON files."""
import argparse
import json
from pathlib import Path
from .assignment import assign
from .backpressure import allow
from .compaction import compact
from .promotion import promote, session


def dispatch(document):
    if isinstance(document, dict) and 'commands' in document:
        return session(document)
    return promote(document)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = {'assign': assign, 'allow': allow, 'compact': compact, 'promote': dispatch}
    parser.add_argument('operation', choices=commands)
    parser.add_argument('file', type=Path)
    args = parser.parse_args()
    try:
        data = json.loads(args.file.read_text(encoding='utf-8'))
        result = commands[args.operation](data)
    except (KeyError, TypeError, ValueError) as error:
        parser.exit(2, f'{error}\n')
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
