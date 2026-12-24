"""Measure one broker under established, continuous loopback load."""

import json
import re
import socket
import statistics
import time
from collections import deque
from pathlib import Path

from .common import process, write_json
from .progress import Progress, measurement


def sample(pid):
    root = Path(f'/proc/{pid}')
    rss = re.search(r'^VmRSS:\s+(\d+)\s+kB$', (root / 'status').read_text(), re.MULTILINE)
    if not rss:
        raise ValueError(f'RSS unavailable for {pid}')
    descriptors = list((root / 'fd').iterdir())
    sockets = 0
    for descriptor in descriptors:
        try:
            sockets += str(descriptor.readlink()).startswith('socket:[')
        except FileNotFoundError:
            pass
    return {'rss_kib': int(rss[1]), 'fd': len(descriptors), 'sockets': sockets}


def evaluate(baseline, final):
    if baseline['rss_kib'] <= 0 or final['rss_kib'] <= 0:
        raise ValueError('nonpositive RSS sample')
    drift = (final['rss_kib'] - baseline['rss_kib']) * 100.0 / baseline['rss_kib']
    delta = final['fd'] - baseline['fd']
    if drift >= 5.0 or delta != 0:
        raise ValueError(f'resource gate failed: RSS drift={drift:.4f}%, active fd delta={delta}')
    return {'rss_drift_pct': drift, 'active_fd_delta': delta}


def traffic(report, subscribers):
    counts = {}
    for name in ('published', 'delivered', 'dropped', 'fanout'):
        match = re.search(rf'^{name}:\s+(\d+)\b', report, re.MULTILINE)
        if not match:
            raise ValueError(f'bench report missing {name}')
        counts[name] = int(match[1])
    if not counts['published'] or not counts['delivered'] or counts['dropped']:
        raise ValueError(f'bench did not sustain successful traffic: {counts}')
    if counts['fanout'] != subscribers:
        raise ValueError(f'bench fanout differs from requested topology: {counts}')
    return counts


def audit_delivery(counts, lines, subscribers):
    # Sampling boundaries can have messages in flight, so record the full report separately.
    # A missing bench report (counts None) keeps the state machine running with the requested
    # topology so a drain-timeout or bench failure still yields a continuity audit.
    fanout = subscribers if counts is None else counts['fanout']
    expected = (0 if counts is None else counts['published']) * fanout
    states = ['connected'] * fanout
    reconnects = 0
    slow_requests = 0
    valid = counts is not None
    for line in lines:
        if re.search(r'\bSlow consumer disconnect requested\. .*?\bclient_id=bench-w0-sub-\d+(?:\s|$)', line):
            slow_requests += 1
        event = re.search(r'\bClient (connected|disconnected)\. .*?\bclient_id=bench-w0-sub-(\d+)(?:\s|$)', line)
        if event:
            index = int(event[2])
            if index >= len(states):
                valid = False
                continue
            if states[index] != event[1]:
                valid = False
            if event[1] == 'connected' and states[index] != 'connected':
                reconnects += 1
            states[index] = 'disconnected' if event[1] == 'connected' else 'done'
    delivered = 0 if counts is None else counts['delivered']
    return {
        'delivery_gap': expected - delivered,
        'subscriber_reconnects': reconnects,
        'subscriber_slow_disconnect_requests': slow_requests,
        'uninterrupted': valid and all(state == 'done' for state in states) and not reconnects and not slow_requests,
    }


def alive(children):
    for child in children:
        if child.poll() is not None:
            raise RuntimeError(f'workload process {child.pid} exited {child.returncode} early')


def wait_until(predicate, timeout, children):
    deadline = time.monotonic() + timeout
    while True:
        alive(children)
        if predicate():
            return
        if time.monotonic() >= deadline:
            raise TimeoutError('workload readiness or drain timed out')
        time.sleep(0.1)


def window(broker, bench, seconds, interval, expected, log, phase, progress=None):
    recent = deque(maxlen=5)
    start = None
    if progress is not None:
        # Select a new snapshot before starting the clock, excluding earlier traffic.
        previous_ms = progress.begin()['elapsed_ms']
        wait_until(lambda: progress.read()['elapsed_ms'] > previous_ms, 30, (broker, bench))
        start = progress.begin()
    deadline = time.monotonic() + seconds
    while True:
        alive((broker, bench))
        metrics = sample(broker.pid)
        if metrics['sockets'] < expected:
            raise ValueError(f'connections disappeared during {phase}: {metrics}')
        recent.append(metrics)
        current = progress.read() if progress is not None else None
        log.write(
            json.dumps(
                dict(
                    metrics, time=time.time(), phase=phase, traffic=current, bench_rss_kib=sample(bench.pid)['rss_kib']
                )
            )
            + '\n'
        )
        log.flush()
        remaining = deadline - time.monotonic()
        # Counter boundaries must span the full duration, not a stale warmup snapshot.
        if remaining <= 0 and (
            start is None or (current is not None and current['elapsed_ms'] - start['elapsed_ms'] >= seconds * 1000)
        ):
            summary = dict(metrics, rss_kib=statistics.median(item['rss_kib'] for item in recent))
            if start is not None:
                summary.update(start_traffic=start, traffic=current)
            return summary
        time.sleep(min(interval, max(remaining, 0.1)))


def run_soak(cli, args, directory, root):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    uri = f'mqtt://127.0.0.1:{port}'
    # Keep lifecycle and queue pressure evidence independent of the shell's logging filter.
    broker_filter = 'info,mqtt_broker::registry::connection=debug'
    with process([cli, 'broker', '--listen', uri], root, directory / 'broker.log', rust_log=broker_filter) as broker:

        def listening():
            try:
                with socket.create_connection(('127.0.0.1', port), timeout=0.1):
                    return True
            except OSError:
                return False

        wait_until(listening, args.startup_timeout, (broker,))
        previous = sample(broker.pid)

        def idle_stable():
            nonlocal previous
            current = sample(broker.pid)
            stable = current['fd'] == previous['fd'] and current['sockets'] == previous['sockets']
            previous = current
            return stable

        time.sleep(0.1)
        wait_until(idle_stable, args.startup_timeout, (broker,))
        idle = previous
        # Keep publishers alive beyond readiness and the whole measurement window.
        duration = args.duration + args.warmup + args.startup_timeout + 10
        command = [
            cli,
            'bench',
            '-u',
            uri,
            '--connections',
            args.connections,
            '--subscribers',
            args.subscribers,
            '--fanout',
            args.subscribers,
            '--rate',
            args.rate,
            '--duration',
            duration,
            '--qos',
            0,
            '--progress-file',
            directory / 'bench.progress.json',
        ]
        report = directory / 'bench.stdout.log'
        with process(command, root, report, directory / 'bench.stderr.log') as bench:
            expected = idle['sockets'] + args.connections + args.subscribers
            progress = Progress(directory / 'bench.progress.json', args.connections, args.subscribers)
            wait_until(progress.ready, args.startup_timeout, (broker, bench))
            with (directory / 'metrics.jsonl').open('w', encoding='utf-8') as log:
                baseline = window(broker, bench, args.warmup, args.interval, expected, log, 'warmup', progress)
                started = time.monotonic()
                final = window(broker, bench, args.duration, args.interval, expected, log, 'measure', progress)
                measured = time.monotonic() - started
            counts = measurement(final['start_traffic'], final['traffic'])
            failures = []
            total = None
            if bench.wait(timeout=args.startup_timeout + 20):
                failures.append('bench returned failure')
            else:
                try:
                    total = traffic(report.read_text(encoding='utf-8'), args.subscribers)
                except ValueError as error:
                    failures.append(f'bench report unusable: {error}')
        drained = None
        try:
            wait_until(lambda: sample(broker.pid)['fd'] <= idle['fd'], 10, (broker,))
            drained = sample(broker.pid)
        except TimeoutError:
            failures.append('broker did not drain to idle fd within 10 s')
        except (RuntimeError, FileNotFoundError) as error:
            # Broker exit or a dead /proc sample still preserves the audit below.
            failures.append(f'broker sample lost: {error}')
        with (directory / 'broker.log').open(encoding='utf-8') as lines:
            audit = audit_delivery(total, lines, args.subscribers)
        try:
            resources = evaluate(baseline, final)
        except ValueError as error:
            failures.append(str(error))
            resources = None
        if not audit['uninterrupted']:
            failures.append(
                'subscriber continuity gate failed: '
                f'subscriber_reconnects={audit["subscriber_reconnects"]}, '
                f'subscriber_slow_disconnect_requests={audit["subscriber_slow_disconnect_requests"]}'
            )
        # Preserve the audit even when a bench, drain, resource, or continuity gate rejects this run.
        write_json(
            directory / 'delivery.json',
            {'total_traffic': total, 'delivery_audit': audit, 'drained': drained, 'failures': failures},
        )
        if failures:
            raise ValueError('; '.join(failures))
        return dict(
            resources,
            **counts,
            fanout=args.subscribers,
            total_traffic=total,
            delivery_audit=audit,
            measured_seconds=measured,
            baseline=baseline,
            final=final,
            idle=idle,
            drained=drained,
            uri=uri,
        )
