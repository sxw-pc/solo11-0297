"""Execute local middleware operations on synthetic JSON files."""
import argparse
import json
from pathlib import Path
from .assignment import assign
from .backpressure import allow
from .compaction import compact, read_views, reclaim_plan, run_rebuild
from .promotion import promote


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = {'assign': assign, 'allow': allow, 'compact': compact, 'promote': promote,
                'rebuild': run_rebuild, 'read': read_views, 'reclaim': reclaim_plan}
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
