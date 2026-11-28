"""Exercise local broker delivery workflows with synthetic inputs."""
import argparse
import json
from pathlib import Path
from .batch import process
from .delays import due
from .dispatch import dispatch


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    methods = {'due': due, 'batch': process, 'dispatch': dispatch}
    parser.add_argument('operation', choices=methods)
    parser.add_argument('file', type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(methods[args.operation](json.loads(args.file.read_text(encoding='utf-8'))), sort_keys=True))
    except (KeyError, TypeError, ValueError) as error:
        parser.exit(2, f'{error}\n')


if __name__ == '__main__':
    main()
