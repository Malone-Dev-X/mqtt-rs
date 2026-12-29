"""Measure serialized MQTT acknowledgments and verify redb replay on Linux."""

import argparse
import math
import shutil
import signal
import socket
import statistics
import sys
import threading
from contextlib import contextmanager
from pathlib import Path

from longrun_support.common import file_hash, process, write_json
from longrun_support.persistent_ack import PAYLOAD_SIZE, client, publish, publish_concurrent, replay, subscribe
from longrun_support.soak import alive, wait_until

COUNT = 128
ROUNDS = (1, 2, 2, 1)


@contextmanager
def broker(cli, directory, phase):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    log = directory / f'{phase}.log'
    uri = f'mqtt://127.0.0.1:{port}'
    command = [cli, 'broker', '--config', 'broker.toml', '--listen', uri]
    with process(command, directory, log) as child:
        try:
            wait_until(lambda: f'Listening on {uri}' in log.read_text(encoding='utf-8'), 10, (child,))
            yield port
            alive((child,))
        except Exception as error:
            raise RuntimeError(f'{phase} failed, see {log}: {error}') from error


def run_round(cli, directory, qos, in_flight=1, subscribers=1, online_subscribers=0):
    directory.mkdir()
    (directory / 'broker.toml').write_text('store_backend = { redb = "data.redb" }\n', encoding='utf-8')
    offline_names = [f'subscriber-{index}'.encode() for index in range(subscribers)]
    online_names = [f'online-{index}'.encode() for index in range(online_subscribers)]
    online_results = []
    errors = []
    with broker(cli, directory, 'publish') as port:
        for name in offline_names:
            with client(port, name) as receiver:
                subscribe(receiver, qos)
        online = []
        if online_names:
            ready = [threading.Event() for _ in online_names]

            def consume(index, name):
                try:
                    with client(port, name, resume=False) as receiver:
                        subscribe(receiver, qos)
                        ready[index].set()
                        online_results.append((index, replay(receiver, qos, COUNT)))
                except BaseException as error:
                    errors.append(error)
                    ready[index].set()

            online = [
                threading.Thread(target=consume, args=(index, name), daemon=True)
                for index, name in enumerate(online_names)
            ]
            for thread in online:
                thread.start()
            if not all(event.wait(10) for event in ready):
                raise TimeoutError('online persistent subscribers did not subscribe in time')
            if errors:
                raise errors[0]
        with client(port, b'publisher') as publisher:
            if in_flight == 1:
                samples = publish(publisher, qos, COUNT)
                summary = {
                    'qos': qos,
                    'in_flight': 1,
                    'subscribers': subscribers,
                    'online_subscribers': online_subscribers,
                    'serial_rate': COUNT * 1e9 / sum(samples),
                    'median_ms': statistics.median(samples) / 1e6,
                    'p99_ms': sorted(samples)[math.ceil(COUNT * 0.99) - 1] / 1e6,
                }
                write_json(directory / 'samples.json', {'qos': qos, 'ack_ns': samples})
            else:
                elapsed = publish_concurrent(publisher, qos, COUNT, in_flight)
                summary = {
                    'qos': qos,
                    'in_flight': in_flight,
                    'subscribers': subscribers,
                    'online_subscribers': online_subscribers,
                    'concurrent_rate': COUNT * 1e9 / elapsed,
                }
        for thread in online:
            thread.join(30)
            if thread.is_alive():
                raise TimeoutError('online persistent subscriber did not drain publications')
        if errors:
            raise errors[0]
        received_online = [count for _, count in sorted(online_results)]
        if received_online != [COUNT] * online_subscribers:
            raise ValueError(f'online subscribers received {received_online}, expected {COUNT}')
    if not (directory / 'data.redb').stat().st_size:
        raise ValueError('empty redb database')
    received = []
    if offline_names:
        with broker(cli, directory, 'replay') as port:
            for name in offline_names:
                with client(port, name, resume=True) as receiver:
                    received.append(replay(receiver, qos, COUNT))
    # Check persistence of the final acknowledgments after all in-memory state is gone.
    with broker(cli, directory, 'drained') as port:
        for name in [*offline_names, *online_names]:
            with client(port, name, resume=True) as receiver:
                replay(receiver, qos, 0)
    if received != [COUNT] * subscribers:
        raise ValueError(f'offline subscribers received {received}, expected {COUNT}')
    summary['replayed'] = min([*received, *received_online], default=0)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cli', type=Path, required=True, help='release mqtt binary built with redb-store')
    parser.add_argument('--output', type=Path, required=True, help='new evidence directory')
    parser.add_argument(
        '--in-flight',
        type=int,
        default=1,
        help='outstanding publications to pipeline; 1 keeps the serial acknowledgment measurement',
    )
    parser.add_argument(
        '--subscribers',
        type=int,
        default=1,
        help='persistent offline subscribers; each replays the full ordered stream',
    )
    parser.add_argument(
        '--online-subscribers',
        type=int,
        default=0,
        help='persistent subscribers connected during publishing; each acknowledges the full stream',
    )
    args = parser.parse_args()
    if not sys.platform.startswith('linux'):
        parser.error('requires Linux process groups')
    if args.in_flight < 1:
        parser.error('--in-flight must be at least 1')
    if args.subscribers < 0 or args.online_subscribers < 0:
        parser.error('subscriber counts must be nonnegative')
    if args.subscribers + args.online_subscribers < 1:
        parser.error('at least one subscriber is required')
    directory = args.output.resolve()
    directory.mkdir(parents=True, exist_ok=False)
    result = {
        'status': 'preparing',
        'count': COUNT,
        'payload_bytes': PAYLOAD_SIZE,
        'in_flight': args.in_flight,
        'subscribers': args.subscribers,
        'online_subscribers': args.online_subscribers,
        'rounds': [],
    }
    report = directory / 'result.json'

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f'signal {signum}')

    signal.signal(signal.SIGTERM, interrupted)
    try:
        cli = directory / 'mqtt'
        shutil.copy2(args.cli, cli)
        result.update(status='running', sha256=file_hash(cli))
        write_json(report, result)
        for index, qos in enumerate(ROUNDS, 1):
            summary = run_round(
                cli,
                directory / str(index),
                qos,
                in_flight=args.in_flight,
                subscribers=args.subscribers,
                online_subscribers=args.online_subscribers,
            )
            result['rounds'].append(summary)
            write_json(report, result)
        if file_hash(cli) != result['sha256']:
            raise ValueError('binary changed during measurement')
        result['status'] = 'passed'
        print(report)
    except (Exception, KeyboardInterrupt) as error:
        result.update(status='interrupted' if isinstance(error, KeyboardInterrupt) else 'failed', error=str(error))
        raise
    finally:
        write_json(report, result)


if __name__ == '__main__':
    main()
