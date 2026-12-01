"""Exercise local broker delivery workflows with synthetic inputs."""
import argparse
import json
from pathlib import Path
from .batch import RecoveryInterrupted, history, process, recover
from .delays import due
from .dispatch import dispatch
from .ledger import Ledger


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    methods = {'due': due, 'batch': process, 'dispatch': dispatch,
               'recover': recover, 'history': history}
    parser.add_argument('operation', choices=methods)
    parser.add_argument('file', type=Path)
    parser.add_argument('--ledger', type=Path,
                        help='durable journal path used by batch, recover and history')
    args = parser.parse_args()
    document = json.loads(args.file.read_text(encoding='utf-8'))
    try:
        if args.ledger is None:
            result = methods[args.operation](document)
        elif args.operation == 'history':
            result = methods[args.operation](document, Ledger(args.ledger))
        else:
            result = methods[args.operation](document, Ledger(args.ledger))
    except RecoveryInterrupted as error:
        parser.exit(1, f'recovery interrupted before close and rolled back: {error}\n')
    except (KeyError, TypeError, ValueError) as error:
        parser.exit(2, f'{error}\n')
    print(json.dumps(result, sort_keys=True))


if __name__ == '__main__':
    main()
