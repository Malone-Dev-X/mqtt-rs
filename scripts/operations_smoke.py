#!/usr/bin/env python3
"""Executable production-readiness smoke: health, Prometheus, OTel Collector, and Compose."""

from __future__ import annotations

import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_COMPOSE = ROOT / 'deploy' / 'docker-compose.yml'
DEFAULT_COLLECTOR_CONFIG = ROOT / 'deploy' / 'otel-collector.yml'
DEFAULT_IMAGE = 'otel/opentelemetry-collector-contrib:0.148.0'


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


def validate_delivery_assets(compose_file, collector_config, image):
    compose = run_checked(['docker', 'compose', '-f', str(compose_file), 'config', '--quiet'])
    assert compose.returncode == 0
    mounted = f'{Path(collector_config).resolve().as_posix()}:/etc/otelcol-contrib/config.yaml:ro'
    run_checked([
        'docker',
        'run',
        '--rm',
        '-v',
        mounted,
        image,
        'validate',
        '--config',
        '/etc/otelcol-contrib/config.yaml',
    ])
    return 'compose config and collector config validated'


def collector_smoke(ops_port, image, collector_config):
    template = Path(collector_config).read_text(encoding='utf-8')
    rendered = template.replace('targets: ["broker:9090"]', f'targets: ["host.docker.internal:{ops_port}"]').replace(
        'scrape_interval: 10s', 'scrape_interval: 1s'
    )
    if f'host.docker.internal:{ops_port}' not in rendered:
        raise RuntimeError('collector config did not contain the expected broker scrape target')
    directory = Path(tempfile.mkdtemp(prefix='mqtt-otel-smoke-'))
    config_path = directory / 'collector.yml'
    config_path.write_text(rendered, encoding='utf-8')
    name = f'mqtt-otel-smoke-{os.getpid()}'
    mounted = f'{config_path.resolve().as_posix()}:/etc/otelcol-contrib/config.yaml:ro'
    command = ['docker', 'run', '--rm', '-d', '--name', name]
    if sys.platform.startswith('linux'):
        command.extend(['--add-host', 'host.docker.internal:host-gateway'])
    command.extend(['-v', mounted, image, '--config', '/etc/otelcol-contrib/config.yaml'])
    subprocess.run(['docker', 'rm', '-f', name], capture_output=True)
    try:
        run_checked(command)
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            logs = subprocess.run(['docker', 'logs', name], capture_output=True, text=True, timeout=10)
            combined = logs.stdout + logs.stderr
            if 'mqtt_sys_messages_received_total' in combined and 'mqtt_publish_recv_total' in combined:
                return 'collector received mqtt-rs Prometheus metrics'
            time.sleep(0.5)
        raise TimeoutError('OpenTelemetry Collector did not export mqtt-rs metrics within 25s')
    finally:
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True)
        try:
            config_path.unlink()
            directory.rmdir()
        except OSError:
            pass


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mqtt', default=default_mqtt(), help='mqtt CLI/broker executable')
    parser.add_argument('--collector-image', default=DEFAULT_IMAGE)
    parser.add_argument('--collector-config', type=Path, default=DEFAULT_COLLECTOR_CONFIG)
    parser.add_argument('--compose-file', type=Path, default=DEFAULT_COMPOSE)
    parser.add_argument('--skip-collector', action='store_true', help='skip the live Collector container check')
    args = parser.parse_args(argv)

    broker = None
    try:
        print(validate_delivery_assets(args.compose_file, args.collector_config, args.collector_image))
        mqtt_port, ops_port = free_port(), free_port()
        uri = f'mqtt://127.0.0.1:{mqtt_port}'
        broker = subprocess.Popen(
            [args.mqtt, 'broker', '-q', '--listen', uri, '--ops-listen', f'0.0.0.0:{ops_port}'],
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
        if not args.skip_collector:
            print(collector_smoke(ops_port, args.collector_image, args.collector_config))
        else:
            print('collector smoke skipped by request')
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
