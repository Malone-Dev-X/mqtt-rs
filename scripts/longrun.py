#!/usr/bin/env python3
"""Run continuous Linux fuzz/soak stages and retain local candidate evidence."""

import argparse
import os
import shutil
import signal
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

from longrun_support.common import file_hash, fuzz_result, output, run_logged, source_info, write_json
from longrun_support.soak import run_soak
from longrun_support.status import process_identity


def arguments():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode', choices=('both', 'fuzz', 'soak'), default='both')
    parser.add_argument('--duration', type=int, default=86400, help='seconds for each stage')
    parser.add_argument('--warmup', type=int, default=60)
    parser.add_argument('--startup-timeout', type=int, default=120)
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--connections', type=int, default=1000)
    parser.add_argument('--subscribers', type=int, default=1)
    parser.add_argument('--rate', type=int, default=10000)
    parser.add_argument('--output', type=Path)
    parser.add_argument('--seed-corpus', type=Path)
    args = parser.parse_args()
    if not sys.platform.startswith('linux'):
        parser.error('requires Linux /proc and process groups')
    if (
        min(args.duration, args.startup_timeout, args.interval, args.connections, args.subscribers, args.rate) <= 0
        or args.warmup < 0
    ):
        parser.error('durations, interval, counts and rate must be positive; warmup may be zero')
    if args.rate < args.connections:
        parser.error('rate must be at least the publisher connection count')
    return args


def prepare(root, directory, args):
    before = source_info(root)
    write_json(directory / 'source-manifest.json', before)
    (directory / 'source.patch').write_text(output(['git', 'diff', '--binary', 'HEAD'], root) + '\n', encoding='utf-8')
    binaries = directory / 'bin'
    binaries.mkdir()
    artifacts = {}
    build = root / 'target' / 'longrun-build-linux'
    if args.mode in ('both', 'soak'):
        target = build / 'cli'
        run_logged(
            ['cargo', 'build', '--release', '--locked', '-p', 'rs-mqtt-cli', '--target-dir', target],
            root,
            directory / 'build-cli.log',
            1800,
        )
        destination = binaries / 'mqtt'
        shutil.copy2(target / 'release' / 'mqtt', destination)
        artifacts['cli'] = {'path': str(destination), 'sha256': file_hash(destination)}
    if args.mode in ('both', 'fuzz'):
        target = build / 'fuzz'
        run_logged(
            ['cargo', '+nightly', 'fuzz', 'build', 'codec_decode', '--target-dir', target],
            root,
            directory / 'build-fuzz.log',
            1800,
        )
        host = next(
            line.split(': ', 1)[1]
            for line in output(['rustc', '+nightly', '-vV'], root).splitlines()
            if line.startswith('host: ')
        )
        destination = binaries / 'codec_decode'
        shutil.copy2(target / host / 'release' / 'codec_decode', destination)
        artifacts['fuzz'] = {'path': str(destination), 'sha256': file_hash(destination)}
    after = source_info(root)
    # Documentation may change while the runner is preparing, but build inputs may not.
    inputs = lambda files: {
        name: digest
        for name, digest in files.items()
        if name.startswith(('crates/', 'fuzz/', '.cargo/'))
        or name in ('Cargo.toml', 'Cargo.lock', 'rust-toolchain.toml')
    }
    if inputs(before['files']) != inputs(after['files']):
        raise RuntimeError('build inputs changed during preparation; start a fresh run')
    write_json(directory / 'artifacts.json', artifacts)
    return artifacts


def run_fuzz(binary, args, directory, root):
    corpus = directory / 'corpus'
    artifacts = directory / 'crashes'
    corpus.mkdir()
    artifacts.mkdir()
    if args.seed_corpus:
        for seed in args.seed_corpus.resolve().iterdir():
            if seed.is_file():
                shutil.copy2(seed, corpus / seed.name)
    log = directory / 'fuzz.log'
    command = [
        binary,
        f'-max_total_time={args.duration}',
        '-timeout=30',
        '-print_final_stats=1',
        f'-artifact_prefix={artifacts}/',
        corpus,
    ]
    run_logged(command, root, log, args.duration + 120)
    return fuzz_result(log.read_text(encoding='utf-8', errors='replace'), args.duration)


def main():
    args = arguments()
    root = Path(__file__).resolve().parents[1]
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    directory = (args.output or root / 'target' / 'longrun' / stamp).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    stages = {}
    result = {
        'status': 'preparing',
        'pid': os.getpid(),
        'started_utc': stamp,
        'parameters': vars(args),
        'stages': stages,
    }

    def interrupted(signum, frame):
        raise KeyboardInterrupt(f'signal {signum}')

    signal.signal(signal.SIGTERM, interrupted)
    write_json(directory / 'result.json', result)
    print(directory, flush=True)
    try:
        result['process_identity'] = process_identity(result['pid'])
        write_json(directory / 'result.json', result)
        environment_commands = [('system', ['uname', '-a']), ('rust', ['rustc', '--version'])]
        # Only fuzz builds need nightly and cargo-fuzz; soak-only runs must not depend on them.
        if args.mode in ('both', 'fuzz'):
            environment_commands.extend((
                ('nightly', ['rustc', '+nightly', '--version']),
                ('cargo_fuzz', ['cargo', 'fuzz', '--version']),
            ))
        result['environment'] = {name: output(command, root) for name, command in environment_commands}
        artifacts = prepare(root, directory, args)
        for stage in ('fuzz', 'soak'):
            if args.mode not in ('both', stage):
                continue
            result.update(status='running', current_stage=stage)
            write_json(directory / 'result.json', result)
            if stage == 'fuzz':
                summary = run_fuzz(artifacts['fuzz']['path'], args, directory, root)
            else:
                summary = run_soak(artifacts['cli']['path'], args, directory, root)
            stages[stage] = dict(status='passed', **summary)
            write_json(directory / 'result.json', result)
        result['status'] = 'passed'
        return 0
    except (Exception, KeyboardInterrupt) as error:
        result.update(status='interrupted' if isinstance(error, KeyboardInterrupt) else 'failed', error=str(error))
        traceback.print_exc()
        return 130 if isinstance(error, KeyboardInterrupt) else 1
    finally:
        result['updated_utc'] = datetime.now(timezone.utc).isoformat()
        write_json(directory / 'result.json', result)


if __name__ == '__main__':
    raise SystemExit(main())
