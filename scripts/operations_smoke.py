#!/usr/bin/env python3
"""Executable production-readiness smoke: health, readiness, and live Prometheus metrics."""

from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def free_port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def default_mqtt():
    for candidate in (ROOT / 'target' / 'debug' / 'mqtt.exe', ROOT / 'target' / 'debug' / 'mqtt'):
        if candidate.is_file():
            return str(candidate)
    return 'mqtt'


def run_checked(command, *, timeout=120, env=None):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, env=env)
    if result.returncode != 0:
        raise RuntimeError(f'command failed ({result.returncode}): {command}\n{result.stdout}\n{result.stderr}')
    return result


def http_get(url):
    with urllib.request.urlopen(url, timeout=2) as response:
        return response.status, response.headers, response.read()


def wait_for_health(ops_port, broker):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            stderr = broker.stderr.read() if broker.stderr else ''
            raise RuntimeError(f'broker exited with code {broker.returncode}: {stderr}')
        try:
            status, _, body = http_get(f'http://127.0.0.1:{ops_port}/healthz')
            if status == 200 and body == b'ok\n':
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise TimeoutError('broker /healthz did not become ready')


def wait_for_metrics(ops_port, broker):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            raise RuntimeError(f'broker exited with code {broker.returncode}')
        status, headers, body = http_get(f'http://127.0.0.1:{ops_port}/metrics')
        text = body.decode('utf-8', errors='replace')
        if (
            status == 200
            and 'text/plain' in headers.get('Content-Type', '')
            and 'mqtt_publish_recv_total' in text
            and 'mqtt_sys_messages_received_total' in text
        ):
            return text
        time.sleep(0.05)
    raise TimeoutError('live MQTT metrics did not appear at /metrics')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mqtt', default=default_mqtt(), help='mqtt CLI/broker executable')
    args = parser.parse_args(argv)

    broker = None
    try:
        mqtt_port, ops_port = free_port(), free_port()
        uri = f'mqtt://127.0.0.1:{mqtt_port}'
        broker = subprocess.Popen(
            [args.mqtt, 'broker', '-q', '--listen', uri, '--ops-listen', f'127.0.0.1:{ops_port}'],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
            env=dict(os.environ, MQTT_LANG='en', NO_COLOR='1'),
        )
        wait_for_health(ops_port, broker)
        status, _, body = http_get(f'http://127.0.0.1:{ops_port}/readyz')
        if status != 200 or body != b'ok\n':
            raise RuntimeError('broker /readyz did not return ok')
        run_checked([args.mqtt, 'pub', '-q', '-u', uri, '--connect-timeout', '3', 'ops/smoke', 'health'], timeout=20)
        metrics = wait_for_metrics(ops_port, broker)
        if 'mqtt_sys_messages_received_total 0' in metrics:
            raise RuntimeError('published smoke message was not reflected in /metrics')
        print('broker /healthz, /readyz, and live /metrics verified')
        return 0
    except (OSError, RuntimeError, TimeoutError, subprocess.SubprocessError) as error:
        print(f'operations smoke failed: {error}', file=sys.stderr)
        return 1
    finally:
        if broker is not None and broker.poll() is None:
            broker.terminate()
            try:
                broker.wait(timeout=5)
            except subprocess.TimeoutExpired:
                broker.kill()
                broker.wait(timeout=5)


if __name__ == '__main__':
    raise SystemExit(main())
