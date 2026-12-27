#!/usr/bin/env python3
"""Executable production smoke: authenticated HTTPS operations, management API, and native OTLP export."""

from __future__ import annotations

import argparse
import http.server
import json
import os
import socket
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CERTS = ROOT / 'crates' / 'mqtt-py' / 'tests' / 'certs'
TOKEN = 'operations-smoke-token'


def free_port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def default_mqtt():
    for candidate in (ROOT / 'target' / 'debug' / 'mqtt.exe', ROOT / 'target' / 'debug' / 'mqtt'):
        if candidate.is_file():
            return str(candidate)
    return 'mqtt'


def toml_path(path):
    return str(path).replace('\\', '/')


def run_checked(command, *, timeout=120, env=None):
    result = subprocess.run(command, capture_output=True, text=True, timeout=timeout, env=env)
    if result.returncode != 0:
        raise RuntimeError(f'command failed ({result.returncode}): {command}\n{result.stdout}\n{result.stderr}')
    return result


class Collector(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        length = int(self.headers.get('Content-Length', '0'))
        body = self.rfile.read(length)
        self.server.records.append((self.path, dict(self.headers), body))
        self.send_response(200)
        self.send_header('Content-Type', 'application/x-protobuf')
        self.send_header('Content-Length', '0')
        self.end_headers()

    def log_message(self, *_args):
        pass


def start_collector():
    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Collector)
    server.records = []
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server


def http_request(url, token=None, method='GET', context=None):
    request = urllib.request.Request(url, method=method)
    if token is not None:
        request.add_header('Authorization', f'Bearer {token}')
    try:
        with urllib.request.urlopen(request, timeout=3, context=context) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.headers, error.read()


def wait_for_health(ops_url, token, context, broker):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            stderr = broker.stderr.read() if broker.stderr else ''
            raise RuntimeError(f'broker exited with code {broker.returncode}: {stderr}')
        try:
            status, _, body = http_request(f'{ops_url}/healthz', token, context=context)
            if status == 200 and body == b'ok\n':
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise TimeoutError('broker /healthz did not become ready')


def wait_for_metrics(ops_url, token, context, broker):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            raise RuntimeError(f'broker exited with code {broker.returncode}')
        status, headers, body = http_request(f'{ops_url}/metrics', token, context=context)
        text = body.decode('utf-8', errors='replace')
        if (
            status == 200
            and 'text/plain' in headers.get('Content-Type', '')
            and 'mqtt_publish_recv_total' in text
            and 'mqtt_sys_messages_received_total' in text
        ):
            lines = dict(line.split(' ', 1) for line in text.splitlines() if line and not line.startswith('#'))
            if float(lines.get('mqtt_sys_messages_received_total', '0')) > 0:
                return text
        time.sleep(0.05)
    raise TimeoutError('live MQTT metrics did not appear at /metrics')


def wait_for_otlp(collector, broker):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            raise RuntimeError(f'broker exited with code {broker.returncode}')
        records = list(collector.records)
        paths = {path for path, _, _ in records}
        has_publish = any(
            path == '/v1/metrics' and b'mqtt_publish_recv_total' in body
            for path, _, body in records
        )
        has_span = any(path == '/v1/traces' and body for path, _, body in records)
        has_logs = any(path == '/v1/logs' and body for path, _, body in records)
        if {'/v1/metrics', '/v1/logs', '/v1/traces'} <= paths and has_publish and has_span and has_logs:
            return records
        time.sleep(0.05)
    raise TimeoutError('native OTLP metrics/logs/traces were not received')


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mqtt', default=default_mqtt(), help='mqtt CLI/broker executable')
    args = parser.parse_args(argv)

    broker = None
    collector = start_collector()
    try:
        mqtt_port, ops_port = free_port(), free_port()
        uri = f'mqtt://127.0.0.1:{mqtt_port}'
        ops_url = f'https://127.0.0.1:{ops_port}'
        context = ssl.create_default_context(cafile=str(CERTS / 'ca.crt'))
        # Repository test certificates are minimal CA fixtures; keep chain/hostname verification.
        context.verify_flags &= ~ssl.VERIFY_X509_STRICT
        with tempfile.TemporaryDirectory(prefix='mqtt-ops-smoke-') as temporary:
            temp = Path(temporary)
            token_file = temp / 'ops-token'
            token_file.write_text(TOKEN + '\n', encoding='utf-8')
            config = temp / 'broker.toml'
            config.write_text(
                '\n'.join(
                    [
                        f'listeners = ["{uri}"]',
                        f'ops_listen = "127.0.0.1:{ops_port}"',
                        f'ops_auth_token_file = "{toml_path(token_file)}"',
                        f'ops_tls_cert = "{toml_path(CERTS / "server.crt")}"',
                        f'ops_tls_key = "{toml_path(CERTS / "server.key")}"',
                        '',
                        '[otlp]',
                        f'endpoint = "http://127.0.0.1:{collector.server_address[1]}"',
                        'service_name = "mqtt-rs-smoke"',
                        'export_interval = { secs = 0, nanos = 100000000 }',
                        'timeout = { secs = 1, nanos = 0 }',
                    ]
                )
                + '\n',
                encoding='utf-8',
            )
            broker = subprocess.Popen(
                [args.mqtt, 'broker', '-q', '--config', str(config)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                text=True,
                env=dict(os.environ, MQTT_LANG='en', NO_COLOR='1'),
            )
            wait_for_health(ops_url, TOKEN, context, broker)

            status, _, body = http_request(f'{ops_url}/healthz', context=context)
            if status != 401 or b'unauthorized' not in body or TOKEN.encode() in body:
                raise RuntimeError('unauthenticated /healthz was not rejected with a redacted 401')
            status, _, body = http_request(f'{ops_url}/readyz', TOKEN, context=context)
            if status != 200 or body != b'ok\n':
                raise RuntimeError('authenticated /readyz did not return ok')
            status, _, body = http_request(f'{ops_url}/api/v1/clients', context=context)
            if status != 401:
                raise RuntimeError('management API accepted unauthenticated request')
            status, _, body = http_request(f'{ops_url}/api/v1/clients', TOKEN, context=context)
            if status != 200 or 'items' not in json.loads(body):
                raise RuntimeError('authenticated /api/v1/clients failed')

            run_checked(
                [
                    args.mqtt,
                    'pub',
                    '-q',
                    '-u',
                    uri,
                    '--connect-timeout',
                    '3',
                    '--retain',
                    'ops/smoke',
                    'health',
                ],
                timeout=20,
            )
            wait_for_metrics(ops_url, TOKEN, context, broker)
            status, _, body = http_request(f'{ops_url}/api/v1/retained', TOKEN, context=context)
            retained = json.loads(body)
            if status != 200 or not any(item.get('topic') == 'ops/smoke' for item in retained.get('items', [])):
                raise RuntimeError(f'retained management listing missing ops/smoke: {body!r}')
            encoded = urllib.parse.quote('ops/smoke', safe='')
            status, _, _ = http_request(
                f'{ops_url}/api/v1/retained?topic={encoded}', TOKEN, method='DELETE', context=context
            )
            if status != 204:
                raise RuntimeError(f'retained delete failed with {status}')

            records = wait_for_otlp(collector, broker)
            for path, headers, body in records:
                if headers.get('Content-Type') != 'application/x-protobuf':
                    raise RuntimeError(f'OTLP request {path} had wrong content type')
                if b'mqtt-rs-smoke' not in body:
                    raise RuntimeError(f'OTLP request {path} missing service.name resource')
            metrics = [body for path, _, body in records if path == '/v1/metrics']
            if not any(b'mqtt_publish_recv_total' in body for body in metrics):
                raise RuntimeError('OTLP metrics did not include publish counter')

        print(
            'broker authenticated HTTPS operations, management API, Prometheus, and native OTLP metrics/logs/traces verified'
        )
        return 0
    except (
        OSError,
        RuntimeError,
        TimeoutError,
        ValueError,
        subprocess.SubprocessError,
    ) as error:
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
        collector.shutdown()
        collector.server_close()


if __name__ == '__main__':
    raise SystemExit(main())
