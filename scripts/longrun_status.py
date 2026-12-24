"""Inspect longrun evidence without updating it or controlling any process."""

import argparse
import json
from pathlib import Path

from longrun_support.status import inspect_run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('directory', type=Path)
    args = parser.parse_args()
    observation = inspect_run(args.directory)
    print(json.dumps(observation, indent=2))
    return 0 if observation['observed_status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
