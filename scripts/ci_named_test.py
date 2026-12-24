"""Run a named Rust unit-test gate, refusing zero executed passing tests."""

import argparse
import re
import subprocess
import sys


def run_test(package, name):
    result = subprocess.run(
        ['cargo', 'test', '--lib', '--locked', '-p', package, name, '--', '--nocapture'], capture_output=True, text=True
    )
    print(result.stdout, end='')
    print(result.stderr, end='', file=sys.stderr)
    if result.returncode:
        return result.returncode
    passed = sum(int(count) for count in re.findall(r'^test result: ok\. (\d+) passed;', result.stdout, re.MULTILINE))
    if not passed:
        print(f'Named test gate executed no passing tests: {package} {name}', file=sys.stderr)
        return 1
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('package')
    parser.add_argument('name')
    args = parser.parse_args()
    return run_test(args.package, args.name)


if __name__ == '__main__':
    raise SystemExit(main())
