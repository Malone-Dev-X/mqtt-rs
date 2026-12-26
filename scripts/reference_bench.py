#!/usr/bin/env python3
"""Execute generated reference-hardware benchmark plans and collect artifacts."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

from benchmark_matrix import environment_requirements, statistics

REPORT_COUNT_FIELDS = ('published', 'delivered', 'dropped')


def _number(raw):
    return float(raw) if '.' in raw else int(raw)


def parse_report(text):
    """Parse mqtt bench labels and reject inconsistent delivery topologies."""
    values = {}
    for line in text.splitlines():
        stripped = line.strip()
        match = re.match(r'^(published|dropped|verified_connections|pubacks):\s+(\d+)\s*$', stripped)
        if match:
            values[match.group(1)] = int(match.group(2))
            continue
        match = re.match(r'^delivered:\s+(\d+)\s+\(([0-9.]+)% of (\d+) expected\)$', stripped)
        if match:
            values['delivered'] = int(match.group(1))
            values['delivered_pct_report'] = float(match.group(2))
            values['expected_delivered_report'] = int(match.group(3))
            continue
        match = re.match(r'^subscribers:\s+(\d+)(?:\s+\(actual:\s+(\d+)\))?$', stripped)
        if match:
            values['subscribers'] = int(match.group(1))
            if match.group(2) is not None:
                values['actual_subscribers'] = int(match.group(2))
            continue
        match = re.match(r'^(fanout|qos):\s+(\d+)\s*$', stripped)
        if match:
            values[match.group(1)] = int(match.group(2))
            continue
        match = re.match(r'^duration:\s+([0-9.]+)s$', stripped)
        if match:
            values['duration'] = float(match.group(1))
            continue
        match = re.match(
            r'^(throughput|p50 latency|p99 latency|e2e p50 latency|e2e p99 latency|held_seconds):\s+([0-9.]+)(?:\s+(?:msg/s|ms))?$',
            stripped,
        )
        if match:
            key = match.group(1).replace(' ', '_')
            values[key] = float(match.group(2))
            continue
        match = re.match(r'^e2e samples:\s+(\d+)/(\d+)$', stripped)
        if match:
            values['e2e_samples'] = int(match.group(1))
            values['e2e_delivered'] = int(match.group(2))
            continue
        match = re.match(r'^rss:\s+(\d+)\s+KiB$', stripped)
        if match:
            values['rss_kib'] = int(match.group(1))
    if not all(field in values for field in REPORT_COUNT_FIELDS):
        raise ValueError('bench report missing published/delivered/dropped counts')
    subscribers = values.get('subscribers')
    actual = values.get('actual_subscribers')
    fanout = values.get('fanout')
    if subscribers is not None and actual is not None and subscribers != actual:
        raise ValueError('bench report topology mismatch: actual subscribers differ')
    if subscribers is not None and fanout is not None and subscribers != fanout:
        raise ValueError('bench report topology mismatch: subscribers and fanout differ')
    expected = values.get('expected_delivered_report')
    if subscribers is not None and expected is not None and expected != values['published'] * subscribers:
        raise ValueError('bench report topology mismatch: delivery denominator disagrees with topology')
    return values


def derive_metrics(report, subscribers):
    """Derive delivery and throughput figures after validating the requested topology."""
    if report.get('subscribers') is not None and report['subscribers'] != subscribers:
        raise ValueError('bench report topology mismatch: requested subscribers differ')
    if report.get('fanout') is not None and report['fanout'] != subscribers:
        raise ValueError('bench report topology mismatch: requested fanout differs')
    published = report['published']
    delivered = report['delivered']
    expected = published * subscribers
    duration = report.get('duration')
    derived = {
        'expected_delivered': expected,
        'delivery_gap': expected - delivered,
        'delivered_pct': (delivered / expected * 100.0) if expected else (100.0 if delivered == 0 else 0.0),
    }
    if duration:
        derived['delivered_throughput'] = delivered / duration
        derived['published_throughput'] = published / duration
        derived['duration_seconds'] = duration
    if 'e2e_p99_latency' in report:
        derived['e2e_p99_ms'] = report['e2e_p99_latency']
    if 'e2e_p50_latency' in report:
        derived['e2e_p50_ms'] = report['e2e_p50_latency']
    if 'pubacks' in report:
        derived['pubacks'] = report['pubacks']
    return derived


def _memory_bytes():
    try:
        text = Path('/proc/meminfo').read_text(encoding='utf-8')
        match = re.search(r'^MemTotal:\s+(\d+)\s+kB$', text, re.MULTILINE)
        return int(match.group(1)) * 1024 if match else None
    except OSError:
        return None


def environment_info(plans):
    """Record host, source, and executable identity alongside generated commands."""
    info = {
        'recorded_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
        'platform': platform.platform(),
        'machine': platform.machine(),
        'processor': platform.processor(),
        'python': sys.version,
        'cpu_count': os.cpu_count(),
        'memory_bytes': _memory_bytes(),
        'requirements': environment_requirements(),
        'metric_definitions': statistics(),
        'targets': [],
    }
    for plan in plans:
        entry = {
            'target': plan['target'],
            'case': plan['case']['name'],
            'broker_command': plan['broker_command'],
            'bench_command': plan['bench_command'],
            'config_path': plan['config_path'],
            'config_text': plan['config_text'],
        }
        executable = plan['broker_command'][0]
        resolved = shutil.which(executable) or (executable if Path(executable).is_file() else None)
        entry['broker_executable'] = resolved
        if resolved:
            entry['broker_sha256'] = hashlib.sha256(Path(resolved).read_bytes()).hexdigest()
        info['targets'].append(entry)
    commit = None
    try:
        commit = subprocess.check_output(['git', 'rev-parse', 'HEAD'], text=True, timeout=10).strip()
    except (OSError, subprocess.SubprocessError):
        pass
    info['git_commit'] = commit
    return info


def sample_process(pid):
    """Sample Linux /proc RSS and descriptors; return None fields elsewhere."""
    proc = Path(f'/proc/{pid}')
    result = {'rss_kib': None, 'fd_count': None}
    try:
        status = (proc / 'status').read_text(encoding='utf-8')
        match = re.search(r'^VmRSS:\s+(\d+)\s+kB$', status, re.MULTILINE)
        if match:
            result['rss_kib'] = int(match.group(1))
        result['fd_count'] = len(list((proc / 'fd').iterdir()))
    except OSError:
        pass
    return result


class ResourceSampler:
    """Sample broker resources in a background thread until stopped."""

    def __init__(self, pid, interval):
        self.pid = pid
        self.interval = interval
        self.samples = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._loop, daemon=True)

    def _loop(self):
        while not self._stop.is_set():
            sample = sample_process(self.pid)
            sample['time'] = time.time()
            self.samples.append(sample)
            self._stop.wait(self.interval)

    def start(self):
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=self.interval + 2)
        if not self.samples:
            sample = sample_process(self.pid)
            sample['time'] = time.time()
            self.samples.append(sample)
        return self.samples


def write_json(path, value):
    """Write a JSON document atomically so interrupted runs do not leave partial files."""
    path = Path(path)
    partial = path.with_suffix(path.suffix + '.tmp')
    partial.write_text(json.dumps(value, indent=2) + '\n', encoding='utf-8')
    partial.replace(path)


def wait_for_port(host, port, timeout, broker):
    """Wait until the broker accepts TCP connections or exits."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if broker.poll() is not None:
            raise RuntimeError(f'broker exited with code {broker.returncode}')
        try:
            with socket.create_connection((host, port), timeout=0.5):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f'broker did not accept TCP on {host}:{port} within {timeout}s')


def terminate_process(child):
    """Stop the broker process group where supported and wait for exit."""
    if child.poll() is not None:
        return
    try:
        if os.name == 'posix':
            os.killpg(child.pid, signal.SIGTERM)
        else:
            child.terminate()
    except ProcessLookupError:
        pass
    try:
        child.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            if os.name == 'posix':
                os.killpg(child.pid, signal.SIGKILL)
            else:
                child.kill()
        except ProcessLookupError:
            pass
        child.wait(timeout=10)


def evidence_checks(case, report, code):
    """Return explicit pass/fail checks for a completed invocation."""
    checks = {'returncode_zero': code == 0}
    if case['rate'] == 0:
        checks['verified_connections'] = report.get('verified_connections') == case['connections']
        checks['held_seconds'] = report.get('held_seconds', 0.0) >= case['duration']
    else:
        checks['traffic_positive'] = report['published'] > 0 and report['delivered'] > 0
    if case.get('e2e'):
        checks['pubacks_present'] = report.get('pubacks', 0) > 0
        checks['e2e_samples_present'] = report.get('e2e_samples', 0) > 0
        checks['e2e_latency_present'] = 'e2e_p99_latency' in report
        checks['delivered_equals_pubacks'] = report.get('delivered') == report.get('pubacks')
    return checks


def run_plan(plan, *, interval, ready_timeout):
    """Execute one broker/bench plan and persist logs, samples, and result."""
    directory = Path(plan['run_dir'])
    directory.mkdir(parents=True, exist_ok=True)
    Path(plan['config_path']).write_text(plan['config_text'], encoding='utf-8')
    result = {
        'target': plan['target'],
        'case': plan['case'],
        'smoke': plan.get('smoke', False),
        'status': 'failed',
        'uri': plan['uri'],
        'broker_command': plan['broker_command'],
        'bench_command': plan['bench_command'],
        'config_path': plan['config_path'],
        'metric_definitions': statistics(),
        'limitations': [
            'p50/p99 latency is publisher publish() call duration, not QoS1 PUBACK or end-to-end latency.',
            'QoS1 end-to-end latency is receiver-observed from an embedded same-host wall-clock send timestamp.',
            'CodSpeed is CPU simulation microbenchmarking only; it cannot establish end-to-end or soak results.',
        ],
    }
    broker = bench = None
    samples = []
    started = time.time()
    try:
        env = dict(os.environ, MQTT_LANG='en', NO_COLOR='1')
        with (directory / 'broker.log').open('wb') as broker_log:
            broker = subprocess.Popen(
                [str(part) for part in plan['broker_command']],
                stdout=broker_log,
                stderr=subprocess.STDOUT,
                env=env,
                start_new_session=os.name == 'posix',
            )
            wait_for_port(plan['host'], plan['port'], ready_timeout, broker)
            sampler = ResourceSampler(broker.pid, interval)
            sampler.start()
            duration = plan['case']['duration']
            timeout = duration + ready_timeout + 120
            bench_started = time.time()
            with (directory / 'bench.stdout.log').open('wb') as bench_out, (directory / 'bench.stderr.log').open(
                'wb'
            ) as bench_err:
                bench = subprocess.Popen(
                    [str(part) for part in plan['bench_command']],
                    stdout=bench_out,
                    stderr=bench_err,
                    env=env,
                    start_new_session=os.name == 'posix',
                )
                try:
                    code = bench.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    terminate_process(bench)
                    raise RuntimeError(f'bench timed out after {timeout}s')
            samples = sampler.stop()
            if broker.poll() is not None:
                raise RuntimeError(f'broker exited early with code {broker.returncode}')
            result['bench_returncode'] = code
            result['bench_elapsed_seconds'] = time.time() - bench_started
            stdout_text = (directory / 'bench.stdout.log').read_text(encoding='utf-8', errors='replace')
            try:
                report = parse_report(stdout_text)
            except ValueError as error:
                result['report_error'] = str(error)
                raise RuntimeError(f'bench report unusable: {error}') from error
            result['report'] = report
            result['derived'] = derive_metrics(report, plan['case']['subscribers'])
            checks = evidence_checks(plan['case'], report, code)
            result['checks'] = checks
            result['status'] = 'passed' if all(checks.values()) else 'failed'
            if result['status'] != 'passed':
                failed = [name for name, ok in checks.items() if not ok]
                result['error'] = f'evidence checks failed: {", ".join(failed)}'
    except Exception as error:  # retain partial evidence for every failure mode
        result['error'] = f'{type(error).__name__}: {error}'
    finally:
        if bench is not None and bench.poll() is None:
            terminate_process(bench)
        if broker is not None:
            terminate_process(broker)
        result['elapsed_seconds'] = time.time() - started
        result['environment'] = {'host_cpu_count': os.cpu_count(), 'memory_bytes': _memory_bytes()}
        result['resource_samples'] = samples
        (directory / 'metrics.jsonl').write_text(
            ''.join(json.dumps(sample) + '\n' for sample in samples), encoding='utf-8'
        )
        write_json(directory / 'result.json', result)
    return result


def run_plans(plans, *, interval=5.0, ready_timeout=30.0):
    """Execute selected plans sequentially and write environment, manifest, and summary."""
    root = Path(plans[0]['run_dir']).parents[1] if plans else Path('target/reference-bench')
    root.mkdir(parents=True, exist_ok=True)
    environment = environment_info(plans)
    write_json(root / 'environment.json', environment)
    write_json(
        root / 'manifest.json',
        {
            'plans': plans,
            'environment': environment,
            'metric_definitions': statistics(),
            'limitations': [
                'Actual hardware results remain pending unless a completed run records passed.',
                'CodSpeed is CPU simulation microbenchmarking only.',
            ],
        },
    )
    results = []
    for plan in plans:
        print(f'running {plan["case"]["name"]} on {plan["target"]} -> {plan["run_dir"]}', flush=True)
        result = run_plan(plan, interval=interval, ready_timeout=ready_timeout)
        results.append(result)
        print(f'  status={result["status"]}', flush=True)
    passed = bool(results) and all(result['status'] == 'passed' for result in results)
    summary = {'status': 'passed' if passed else 'failed', 'results': results, 'metric_definitions': statistics()}
    write_json(root / 'summary.json', summary)
    return 0 if passed else 1
