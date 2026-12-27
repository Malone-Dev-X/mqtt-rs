#!/usr/bin/env python3
"""Build and run the reproducible mqtt-rs/Mosquitto/NanoMQ reference benchmark matrix."""

from __future__ import annotations

import argparse
import shlex
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path

HOST = '127.0.0.1'
TARGETS = ('mqtt-rs', 'mosquitto', 'nanomq')
TARGET_PORTS = {'mqtt-rs': 18845, 'mosquitto': 18846, 'nanomq': 18847}
CONFIG_NAMES = {'mqtt-rs': 'mqtt-rs.toml', 'mosquitto': 'mosquitto.conf', 'nanomq': 'nanomq.conf'}
DEFAULT_WORKERS = 8
MAX_CLIENT_HEADROOM = 100


@dataclass(frozen=True)
class Case:
    """One reproducible workload on reference hardware."""

    name: str
    connections: int
    subscribers: int
    fanout: int
    rate: int
    duration: int
    qos: int
    payload_size: int = 1024
    e2e: bool = False


def matrix():
    """Return QoS0 SLO, 50k connection, QoS1 end-to-end/throughput, and 24h soak cases."""
    return [
        Case('qos0-slo', connections=20, subscribers=1, fanout=1, rate=100000, duration=10, qos=0),
        Case('connections-50k', connections=50000, subscribers=0, fanout=0, rate=0, duration=1800, qos=0),
        Case('qos1-e2e', connections=1000, subscribers=1, fanout=1, rate=10000, duration=60, qos=1, e2e=True),
        Case('qos1-throughput', connections=1000, subscribers=1, fanout=1, rate=50000, duration=60, qos=1, e2e=True),
        Case('soak-24h', connections=1000, subscribers=1, fanout=1, rate=10000, duration=86400, qos=1, e2e=True),
    ]


def case_by_name(name):
    """Return one default matrix case by name."""
    for case in matrix():
        if case.name == name:
            return case
    raise ValueError(f'unknown benchmark case: {name}')


def _validate_case(case):
    if case.connections <= 0 or case.duration <= 0 or case.rate < 0:
        raise ValueError('connections and duration must be positive; rate must be nonnegative')
    if case.rate == 0:
        if case.subscribers != 0 or case.fanout != 0:
            raise ValueError('connection-hold cases require subscribers=0 and fanout=0')
    elif case.subscribers <= 0 or case.subscribers != case.fanout:
        raise ValueError('subscribers and fanout must be equal and positive')
    if case.qos not in (0, 1, 2) or case.payload_size <= 0:
        raise ValueError('qos must be 0, 1 or 2 and payload_size must be positive')
    if case.e2e and case.qos != 1:
        raise ValueError('end-to-end latency measurement requires qos=1')
    if case.e2e and case.payload_size < 8:
        raise ValueError('end-to-end latency measurement requires payload_size >= 8')


def smoke_case(case):
    """Scale a matrix case for a fast real-broker lifecycle and evidence smoke test."""
    if case.rate == 0:
        return replace(case, connections=min(case.connections, 20), duration=2)
    return replace(case, connections=min(case.connections, 2), rate=min(case.rate, 500), duration=2)


def _command_prefix(executable):
    if isinstance(executable, (list, tuple)):
        return [str(part) for part in executable]
    return [str(executable)]


def max_clients_for(case):
    """Return the mqtt-rs connection limit with headroom for the load generator."""
    return case.connections + case.subscribers + MAX_CLIENT_HEADROOM


def bench_args(case):
    """Return the shared mqtt bench arguments used for every target broker."""
    args = [
        '--connections',
        str(case.connections),
        '--subscribers',
        str(case.subscribers),
        '--fanout',
        str(case.fanout),
        '--rate',
        str(case.rate),
        '--duration',
        str(case.duration),
        '--qos',
        str(case.qos),
        '--payload-size',
        str(case.payload_size),
    ]
    if case.e2e:
        args.append('--e2e')
    return args


def broker_commands(case, *, cli='mqtt', host=HOST, ports=None):
    """Return the same load-generator invocation for each target broker."""
    _validate_case(case)
    resolved_ports = {**TARGET_PORTS, **(ports or {})}
    prefix = _command_prefix(cli)
    return {
        target: [*prefix, 'bench', '-u', f'mqtt://{host}:{resolved_ports[target]}', *bench_args(case)]
        for target in TARGETS
    }


def broker_config(target, case, *, host=HOST, port=None, workers=DEFAULT_WORKERS):
    """Return minimal reproducible broker configuration text for one target."""
    if target not in TARGETS:
        raise ValueError(f'unknown target: {target}')
    _validate_case(case)
    if workers <= 0:
        raise ValueError('workers must be positive')
    resolved_port = TARGET_PORTS[target] if port is None else port
    if target == 'mqtt-rs':
        return (
            f'listeners = ["mqtt://{host}:{resolved_port}"]\n'
            f'max_clients = {max_clients_for(case)}\n'
            f'worker_threads = {workers}\n'
        )
    if target == 'mosquitto':
        return f'listener {resolved_port} {host}\nallow_anonymous true\npersistence false\nmax_connections -1\n'
    return (
        'system {\n'
        f'  num_taskq_thread = {workers}\n'
        f'  max_taskq_thread = {workers}\n'
        '  parallel = 0\n'
        '}\n'
        'listeners.tcp {\n'
        f'  bind = "{host}:{resolved_port}"\n'
        '}\n'
        'auth {\n'
        '  allow_anonymous = true\n'
        '  no_match = allow\n'
        '  deny_action = ignore\n'
        '}\n'
        'mqtt {\n'
        '  max_packet_size = 1MB\n'
        '  max_mqueue_len = 2048\n'
        '}\n'
        'log {\n'
        '  to = [console]\n'
        '  level = warn\n'
        '}\n'
    )


def broker_command(target, config_path, *, executable=None):
    """Return the broker start command for one target and generated config file."""
    if target not in TARGETS:
        raise ValueError(f'unknown target: {target}')
    defaults = {'mqtt-rs': 'mqtt', 'mosquitto': 'mosquitto', 'nanomq': 'nanomq'}
    prefix = _command_prefix(defaults[target] if executable is None else executable)
    if target == 'mqtt-rs':
        return [*prefix, 'broker', '--config', str(config_path)]
    if target == 'mosquitto':
        return [*prefix, '-c', str(config_path)]
    return [*prefix, 'start', '--conf', str(config_path)]


def statistics():
    """Return definitions recorded with every result so latency claims stay unambiguous."""
    return {
        'throughput': 'published / duration (msg/s) reported by mqtt bench',
        'delivered': 'messages received by subscriber connections',
        'pubacks': 'QoS1 PUBACK completions observed by publisher event streams (requires --e2e)',
        'expected_delivered': 'published * subscribers; topology equality is validated from the report',
        'delivered_pct': 'delivered / expected_delivered * 100; the report rounds to one decimal',
        'dropped': 'successful publish() rejections; zero does not prove every QoS0 delivery',
        'p50_p99_latency': ('publisher publish() call duration; it stops before PUBACK and is not end-to-end latency'),
        'e2e_p99_ms': (
            'receiver-observed QoS1 latency from the embedded send timestamp in the payload to the subscriber callback; '
            'same-host wall clock, requires --e2e'
        ),
        'e2e_p50_ms': 'receiver-observed QoS1 median latency (requires --e2e)',
        'verified_connections': 'client connections confirmed after CONNACK and, for subscribers, SUBACK',
        'held_seconds': 'elapsed time from the last connection completing the start barrier in a rate=0 hold case',
        'rss_fd': 'Linux /proc broker RSS and descriptor samples in metrics.jsonl; compare baseline/final and medians',
    }


def environment_requirements():
    """Return reference-host preparation requirements recorded in manifests."""
    return [
        '8C/16G reference host: 8 logical CPU cores and 16 GiB RAM, release mqtt build, no competing load',
        'Linux recommended: raise ulimit -n for at least 100,010 sockets and record sysctl/port-range values',
        'Record kernel, CPU model, memory, Rust/mqtt version, git commit, binary SHA-256 and broker versions',
        'Default topology runs the broker and mqtt bench load generator on the same host over loopback',
        'Use --smoke only to validate the harness; it is not a performance result',
    ]


def target_plan(
    case,
    target,
    *,
    run_dir,
    host=HOST,
    ports=None,
    workers=DEFAULT_WORKERS,
    mqtt='mqtt',
    mosquitto='mosquitto',
    nanomq='nanomq',
    smoke=False,
):
    """Build config, broker start command and shared mqtt bench command for one plan."""
    if target not in TARGETS:
        raise ValueError(f'unknown target: {target}')
    _validate_case(case)
    resolved_ports = {**TARGET_PORTS, **(ports or {})}
    port = resolved_ports[target]
    run_dir = Path(run_dir)
    config_path = run_dir / CONFIG_NAMES[target]
    executable = {'mqtt-rs': mqtt, 'mosquitto': mosquitto, 'nanomq': nanomq}[target]
    return {
        'target': target,
        'case': asdict(case),
        'smoke': smoke,
        'host': host,
        'port': port,
        'uri': f'mqtt://{host}:{port}',
        'run_dir': str(run_dir),
        'config_name': CONFIG_NAMES[target],
        'config_path': str(config_path),
        'config_text': broker_config(target, case, host=host, port=port, workers=workers),
        'broker_command': broker_command(target, config_path, executable=executable),
        'bench_command': broker_commands(case, cli=mqtt, host=host, ports={target: port})[target],
    }


def _format_command(argv):
    return shlex.join(str(part) for part in argv)


def render_list(cases=None):
    """Render the matrix and target ports for --list."""
    lines = ['Benchmark matrix:']
    for case in cases or matrix():
        lines.append(
            f'  {case.name}: connections={case.connections} subscribers={case.subscribers} '
            f'fanout={case.fanout} rate={case.rate} duration={case.duration} qos={case.qos} '
            f'payload_size={case.payload_size} e2e={case.e2e}'
        )
    lines.append('Targets:')
    for target in TARGETS:
        lines.append(f'  {target}: port={TARGET_PORTS[target]} config={CONFIG_NAMES[target]}')
    lines.append('Use --target TARGET --case CASE --dry-run to print commands; add --run to execute on the host.')
    return '\n'.join(lines)


def render_dry_run(plans):
    """Render generated commands, configs, environment and metric definitions without executing."""
    lines = [
        'Reference benchmark dry-run: no broker started, no benchmark executed; no hardware result is implied.',
        'Reference environment: 8C/16G (8 logical CPU cores, 16 GiB RAM); actual host values are recorded in environment.json.',
        'Default topology: broker and mqtt bench load generator share the host over loopback.',
        'Metric definitions:',
        *(f'  - {key}: {value}' for key, value in statistics().items()),
        'Limitations: p50/p99 latency is publisher publish() call duration, not QoS1 PUBACK or end-to-end latency.',
        'QoS1 end-to-end cases use --e2e and report receiver-observed latency from an embedded send timestamp.',
        'CodSpeed is CPU simulation microbenchmarking only and cannot establish end-to-end or soak results.',
    ]
    current_case = None
    for plan in plans:
        case = plan['case']
        if case['name'] != current_case:
            current_case = case['name']
            lines.extend([
                '',
                f'case {case["name"]}: connections={case["connections"]} subscribers={case["subscribers"]} '
                f'fanout={case["fanout"]} rate={case["rate"]} duration={case["duration"]} qos={case["qos"]} '
                f'payload_size={case["payload_size"]} e2e={case["e2e"]}',
                f'  expected_delivered = published * {case["subscribers"]}',
            ])
        lines.extend([
            f'  target {plan["target"]}: uri={plan["uri"]}',
            f'    config {plan["config_path"]}:',
            *(f'      {line}' for line in plan['config_text'].splitlines()),
            f'    broker start: {_format_command(plan["broker_command"])}',
            f'    wait for: TCP {plan["host"]}:{plan["port"]}',
            f'    bench: {_format_command(plan["bench_command"])}',
            '    collect: environment.json, manifest.json, broker.log, bench.stdout.log, '
            'bench.stderr.log, metrics.jsonl, result.json',
        ])
    return '\n'.join(lines)


def _select_targets(values):
    if not values or 'all' in values:
        return list(TARGETS)
    selected = set(values)
    return [target for target in TARGETS if target in selected]


def _select_cases(values):
    cases = matrix()
    if not values or 'all' in values:
        return cases
    selected = set(values)
    return [case for case in cases if case.name in selected]


def _parser():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--list', action='store_true', help='list matrix cases and target ports, then exit')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--dry-run', action='store_true', help='print generated commands/configs (default)')
    mode.add_argument('--run', '--execute', dest='run', action='store_true', help='execute selected cases')
    parser.add_argument('--target', action='append', choices=(*TARGETS, 'all'), help='target broker (repeatable)')
    parser.add_argument(
        '--case',
        dest='cases',
        action='append',
        choices=([case.name for case in matrix()] + ['all']),
        help='matrix case (repeatable)',
    )
    parser.add_argument('--smoke', action='store_true', help='scale cases down to validate the harness only')
    parser.add_argument('--output', type=Path, help='artifact root for --run')
    parser.add_argument('--interval', type=float, default=5.0, help='resource sampling interval in seconds')
    parser.add_argument('--ready-timeout', type=float, default=30.0, help='broker TCP readiness timeout')
    parser.add_argument('--mqtt', default='mqtt', help='mqtt executable for broker and shared load generator')
    parser.add_argument('--mosquitto', default='mosquitto', help='mosquitto broker executable')
    parser.add_argument('--nanomq', default='nanomq', help='nanomq broker executable')
    parser.add_argument('--workers', type=int, default=DEFAULT_WORKERS, help='mqtt-rs/NanoMQ worker setting')
    return parser


def main(argv=None):
    """Run the benchmark matrix CLI and return its process exit code."""
    parser = _parser()
    args = parser.parse_args(argv)
    cases = _select_cases(args.cases)
    if args.list:
        print(render_list(cases))
        return 0
    if args.interval <= 0 or args.ready_timeout <= 0 or args.workers <= 0:
        parser.error('--interval, --ready-timeout and --workers must be positive')
    targets = _select_targets(args.target)
    executing = bool(args.run)
    if args.output is not None:
        root = args.output
    elif executing:
        root = Path('target/reference-bench') / datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    else:
        root = Path('target/reference-bench')
    effective_cases = [smoke_case(case) if args.smoke else case for case in cases]
    plans = [
        target_plan(
            case,
            target,
            run_dir=root / target / case.name,
            workers=args.workers,
            mqtt=args.mqtt,
            mosquitto=args.mosquitto,
            nanomq=args.nanomq,
            smoke=args.smoke,
        )
        for case in effective_cases
        for target in targets
    ]
    if not executing:
        print(render_dry_run(plans))
        return 0
    from reference_bench import run_plans

    return run_plans(plans, interval=args.interval, ready_timeout=args.ready_timeout)


if __name__ == '__main__':
    raise SystemExit(main())
