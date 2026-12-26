"""Contract checks for the reproducible broker comparison harness."""

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import benchmark_matrix
import reference_bench


class BenchmarkMatrix(unittest.TestCase):
    def test_default_matrix_covers_required_targets(self):
        cases = benchmark_matrix.matrix()
        self.assertEqual(
            {case.name for case in cases}, {'qos0-slo', 'connections-50k', 'qos1-e2e', 'qos1-throughput', 'soak-24h'}
        )
        self.assertEqual(next(case for case in cases if case.name == 'connections-50k').connections, 50000)
        self.assertEqual(next(case for case in cases if case.name == 'soak-24h').duration, 86400)
        self.assertTrue(next(case for case in cases if case.name == 'qos1-e2e').e2e)
        self.assertFalse(next(case for case in cases if case.name == 'qos0-slo').e2e)

    def test_default_cases_define_explicit_topology_and_workload(self):
        cases = {case.name: case for case in benchmark_matrix.matrix()}
        hold = cases['connections-50k']
        self.assertEqual((hold.connections, hold.subscribers, hold.fanout, hold.rate), (50000, 0, 0, 0))
        self.assertEqual(hold.duration, 1800)
        self.assertEqual(
            cases['qos1-e2e'],
            benchmark_matrix.Case(
                'qos1-e2e', connections=1000, subscribers=1, fanout=1, rate=10000, duration=60, qos=1, e2e=True
            ),
        )
        self.assertGreater(cases['qos1-throughput'].rate, 20000)
        self.assertEqual(
            cases['soak-24h'],
            benchmark_matrix.Case(
                'soak-24h', connections=1000, subscribers=1, fanout=1, rate=10000, duration=86400, qos=1, e2e=True
            ),
        )
        for case in cases.values():
            if case.rate:
                self.assertEqual(case.subscribers, case.fanout)
                self.assertGreater(case.subscribers, 0)
            self.assertEqual(case.payload_size, 1024)

    def test_smoke_cases_preserve_topology_and_scale_down(self):
        for case in benchmark_matrix.matrix():
            smoke = benchmark_matrix.smoke_case(case)
            self.assertEqual(smoke.name, case.name)
            self.assertEqual(smoke.qos, case.qos)
            self.assertEqual(smoke.e2e, case.e2e)
            self.assertLessEqual(smoke.connections, case.connections)
            self.assertLessEqual(smoke.duration, case.duration)
            if case.rate == 0:
                self.assertEqual((smoke.subscribers, smoke.fanout, smoke.rate), (0, 0, 0))
            else:
                self.assertEqual(smoke.subscribers, smoke.fanout)
                self.assertGreater(smoke.rate, 0)

    def test_broker_command_uses_same_benchmark_parameters_for_each_target(self):
        case = benchmark_matrix.case_by_name('qos0-slo')
        commands = benchmark_matrix.broker_commands(case)
        self.assertEqual(set(commands), {'mqtt-rs', 'mosquitto', 'nanomq'})
        parameter_values = []
        for command in commands.values():
            self.assertIn('--subscribers', command)
            self.assertIn('--fanout', command)
            self.assertIn('--qos', command)
            self.assertNotIn('-p', command)
            self.assertNotIn('--processes', command)
            self.assertNotIn('--generate', command)
            values = {
                option: command[command.index(option) + 1]
                for option in (
                    '--connections',
                    '--subscribers',
                    '--fanout',
                    '--rate',
                    '--duration',
                    '--qos',
                    '--payload-size',
                )
            }
            self.assertEqual(values['--connections'], '20')
            self.assertEqual(values['--subscribers'], '1')
            self.assertEqual(values['--fanout'], '1')
            self.assertEqual(values['--qos'], '0')
            self.assertGreaterEqual(int(values['--rate']), 100000)
            parameter_values.append(values)
        self.assertTrue(all(values == parameter_values[0] for values in parameter_values))
        ports = {command[command.index('-u') + 1].rsplit(':', 1)[-1] for command in commands.values()}
        self.assertEqual(ports, {'18845', '18846', '18847'})

    def test_e2e_flag_and_explicit_fanout_are_validated_and_shared(self):
        case = benchmark_matrix.case_by_name('qos1-e2e')
        for command in benchmark_matrix.broker_commands(case).values():
            self.assertIn('--e2e', command)
            self.assertEqual(command[command.index('--subscribers') + 1], '1')
            self.assertEqual(command[command.index('--fanout') + 1], '1')
        hold = benchmark_matrix.broker_commands(benchmark_matrix.case_by_name('connections-50k'))['nanomq']
        self.assertNotIn('--e2e', hold)
        self.assertEqual(hold[hold.index('--rate') + 1], '0')
        invalid = benchmark_matrix.Case('bad', connections=10, subscribers=1, fanout=2, rate=10, duration=1, qos=1)
        with self.assertRaisesRegex(ValueError, 'subscribers and fanout'):
            benchmark_matrix.broker_commands(invalid)
        with self.assertRaisesRegex(ValueError, 'qos=1'):
            benchmark_matrix.broker_commands(
                benchmark_matrix.Case(
                    'bad', connections=10, subscribers=1, fanout=1, rate=10, duration=1, qos=0, e2e=True
                )
            )
        with self.assertRaisesRegex(ValueError, 'connection-hold'):
            benchmark_matrix.broker_commands(
                benchmark_matrix.Case('bad', connections=10, subscribers=1, fanout=1, rate=0, duration=1, qos=0)
            )

    def test_generated_broker_commands_and_configs_are_target_specific(self):
        case = benchmark_matrix.case_by_name('soak-24h')
        ports = {'mqtt-rs': 19001, 'mosquitto': 19002, 'nanomq': 19003}
        plans = {
            target: benchmark_matrix.target_plan(case, target, run_dir=Path('runs') / target, ports=ports)
            for target in benchmark_matrix.TARGETS
        }
        self.assertEqual(
            plans['mqtt-rs']['broker_command'], ['mqtt', 'broker', '--config', str(Path('runs/mqtt-rs/mqtt-rs.toml'))]
        )
        self.assertEqual(
            plans['mosquitto']['broker_command'], ['mosquitto', '-c', str(Path('runs/mosquitto/mosquitto.conf'))]
        )
        self.assertEqual(
            plans['nanomq']['broker_command'], ['nanomq', 'start', '--conf', str(Path('runs/nanomq/nanomq.conf'))]
        )
        for target, plan in plans.items():
            self.assertEqual(plan['bench_command'][0:2], ['mqtt', 'bench'])
            self.assertIn('--e2e', plan['bench_command'])
            self.assertIn(f'127.0.0.1:{ports[target]}', plan['uri'])
            self.assertEqual(plan['config_text'].count('127.0.0.1'), 1)
        self.assertIn('max_clients = 1101', plans['mqtt-rs']['config_text'])
        self.assertIn('worker_threads = 8', plans['mqtt-rs']['config_text'])
        self.assertIn('listener 19002 127.0.0.1', plans['mosquitto']['config_text'])
        self.assertIn('allow_anonymous true', plans['mosquitto']['config_text'])
        self.assertIn('persistence false', plans['mosquitto']['config_text'])
        self.assertIn('bind = "127.0.0.1:19003"', plans['nanomq']['config_text'])
        self.assertIn('num_taskq_thread = 8', plans['nanomq']['config_text'])
        self.assertIn('max_taskq_thread = 8', plans['nanomq']['config_text'])

    def test_dry_run_and_list_do_not_execute(self):
        output = io.StringIO()
        with redirect_stdout(output):
            code = benchmark_matrix.main(['--target', 'nanomq', '--case', 'qos1-e2e', '--dry-run'])
        text = output.getvalue()
        self.assertEqual(code, 0)
        self.assertIn('no hardware result is implied', text)
        self.assertIn('nanomq start --conf', text)
        self.assertIn('--connections 1000', text)
        self.assertIn('--subscribers 1', text)
        self.assertIn('--fanout 1', text)
        self.assertIn('--rate 10000', text)
        self.assertIn('--duration 60', text)
        self.assertIn('--qos 1', text)
        self.assertIn('--e2e', text)
        self.assertIn('expected_delivered = published * 1', text)
        self.assertIn('CodSpeed is CPU simulation microbenchmarking only', text)
        output = io.StringIO()
        with redirect_stdout(output):
            self.assertEqual(benchmark_matrix.main(['--list']), 0)
        text = output.getvalue()
        for name in ('qos0-slo', 'connections-50k', 'qos1-e2e', 'soak-24h'):
            self.assertIn(name, text)
        for target in benchmark_matrix.TARGETS:
            self.assertIn(target, text)

    def test_script_cli_help_list_and_dry_run_without_external_brokers(self):
        script = Path(__file__).resolve().parents[1] / 'benchmark_matrix.py'
        for args in (['--help'], ['--list'], ['--dry-run']):
            completed = subprocess.run([sys.executable, str(script), *args], capture_output=True, text=True, timeout=20)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            self.assertTrue(completed.stdout.strip())

    def test_environment_and_statistic_metadata_are_explicit(self):
        requirements = '\n'.join(benchmark_matrix.environment_requirements())
        self.assertIn('8C/16G', requirements)
        self.assertIn('ulimit -n', requirements)
        stats = benchmark_matrix.statistics()
        self.assertIn('receiver-observed', stats['e2e_p99_ms'])
        self.assertIn('published * subscribers', stats['expected_delivered'])
        self.assertIn('not end-to-end', stats['p50_p99_latency'])


class ReportParsing(unittest.TestCase):
    REPORT = """== bench report ==
connections:   5
subscribers:   5 (actual: 5)
fanout:        5
qos:           1
payload:       1024 bytes
rate/target:   500/s
duration:      3s

published:     1498
delivered:     7490  (100.0% of 7490 expected)
dropped:       0
throughput:    499.3 msg/s
latency samples: 1498/1498
p50 latency:   0.09 ms
p99 latency:   0.27 ms
rss:           unavailable
verified_connections: 10
pubacks:       7490
e2e samples:   7490/7490
e2e p50 latency: 0.45 ms
e2e p99 latency: 1.27 ms
"""

    def test_parse_report_and_derive_metrics(self):
        report = reference_bench.parse_report(self.REPORT)
        self.assertEqual(report['published'], 1498)
        self.assertEqual(report['delivered'], 7490)
        self.assertEqual(report['dropped'], 0)
        self.assertEqual(report['subscribers'], 5)
        self.assertEqual(report['fanout'], 5)
        self.assertEqual(report['pubacks'], 7490)
        self.assertEqual(report['e2e_samples'], 7490)
        self.assertEqual(report['e2e_p99_latency'], 1.27)
        derived = reference_bench.derive_metrics(report, 5)
        self.assertEqual(derived['expected_delivered'], 7490)
        self.assertEqual(derived['delivery_gap'], 0)
        self.assertAlmostEqual(derived['delivered_pct'], 100.0)
        self.assertAlmostEqual(derived['published_throughput'], 499.333333, places=5)
        self.assertEqual(derived['e2e_p99_ms'], 1.27)
        self.assertEqual(derived['pubacks'], 7490)

    def test_parse_report_rejects_missing_counts(self):
        with self.assertRaisesRegex(ValueError, 'missing'):
            reference_bench.parse_report('published: 10\n')

    def test_rejects_historical_topology_anomaly_and_wrong_denominator(self):
        legacy = """subscribers:   20 (actual: 20)
fanout:        1
duration:      5s
published:     124980
delivered:     1288007  (1030.6% of 124980 expected)
dropped:       0
"""
        with self.assertRaisesRegex(ValueError, 'topology'):
            reference_bench.parse_report(legacy)
        fixed = legacy.replace('fanout:        1', 'fanout:        20').replace('1030.6% of 124980', '51.5% of 2499600')
        report = reference_bench.parse_report(fixed)
        self.assertAlmostEqual(reference_bench.derive_metrics(report, 20)['delivered_pct'], 51.5, places=1)
        with self.assertRaisesRegex(ValueError, 'topology'):
            reference_bench.derive_metrics(report, 1)
        wrong_denominator = fixed.replace('2499600', '124980').replace('1030.6%', '51.5%')
        with self.assertRaisesRegex(ValueError, 'topology'):
            reference_bench.parse_report(wrong_denominator)

    def test_evidence_checks_cover_hold_and_e2e_modes(self):
        hold_case = dict(benchmark_matrix.case_by_name('connections-50k').__dict__)
        hold_report = {'verified_connections': 50000, 'held_seconds': 1800.0}
        self.assertTrue(all(reference_bench.evidence_checks(hold_case, hold_report, 0).values()))
        self.assertFalse(
            reference_bench.evidence_checks(hold_case, {'verified_connections': 49999, 'held_seconds': 1800.0}, 0)[
                'verified_connections'
            ]
        )
        self.assertFalse(
            reference_bench.evidence_checks(hold_case, {'verified_connections': 50000, 'held_seconds': 9.0}, 0)[
                'held_seconds'
            ]
        )
        e2e_case = dict(benchmark_matrix.case_by_name('qos1-e2e').__dict__)
        e2e_report = {
            'published': 100,
            'delivered': 100,
            'dropped': 0,
            'subscribers': 1,
            'fanout': 1,
            'pubacks': 100,
            'e2e_samples': 100,
            'e2e_p99_latency': 2.0,
        }
        self.assertTrue(all(reference_bench.evidence_checks(e2e_case, e2e_report, 0).values()))
        missing_pubacks = dict(e2e_report, pubacks=0)
        self.assertFalse(all(reference_bench.evidence_checks(e2e_case, missing_pubacks, 0).values()))

    def test_run_plan_preserves_failure_result_when_broker_cannot_start(self):
        with tempfile.TemporaryDirectory() as temporary:
            plan = benchmark_matrix.target_plan(
                benchmark_matrix.matrix()[0],
                'mosquitto',
                run_dir=Path(temporary) / 'mosquitto' / 'qos0-slo',
                mosquitto='definitely-missing-mosquitto-binary',
            )
            result = reference_bench.run_plan(plan, interval=1, ready_timeout=1)
            self.assertEqual(result['status'], 'failed')
            self.assertIn('FileNotFoundError', result['error'])
            self.assertTrue((Path(temporary) / 'mosquitto' / 'qos0-slo' / 'result.json').is_file())

    @unittest.skipUnless(os.getenv('MQTT_TEST_BROKER'), 'set MQTT_TEST_BROKER for real broker smoke')
    def test_mqtt_rs_smoke_records_live_connection_and_receiver_evidence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / 'evidence'
            code = benchmark_matrix.main([
                '--run',
                '--target',
                'mqtt-rs',
                '--smoke',
                '--output',
                str(root),
                '--mqtt',
                os.environ['MQTT_TEST_BROKER'],
                '--interval',
                '0.2',
                '--ready-timeout',
                '20',
            ])
            summary = json.loads((root / 'summary.json').read_text(encoding='utf-8'))
            results = summary['results']
            self.assertEqual(code, 0, results)
            self.assertEqual(len(results), 5)
            self.assertTrue((root / 'environment.json').is_file())
            self.assertTrue((root / 'manifest.json').is_file())
            for result in results:
                case, report = result['case'], result['report']
                self.assertTrue(result['smoke'])
                self.assertEqual(result['status'], 'passed', result)
                directory = root / 'mqtt-rs' / case['name']
                self.assertTrue((directory / 'result.json').is_file())
                self.assertTrue((directory / 'metrics.jsonl').stat().st_size)
                if case['rate'] == 0:
                    self.assertEqual(report['verified_connections'], case['connections'])
                    self.assertGreaterEqual(report['held_seconds'], case['duration'])
                elif case['e2e']:
                    self.assertEqual(report['delivered'], report['pubacks'])
                    self.assertGreater(report['e2e_samples'], 0)
                    self.assertGreater(report['e2e_p99_latency'], 0)
                else:
                    self.assertEqual(report['subscribers'], 1)
                    self.assertGreater(report['delivered'], 0)


if __name__ == '__main__':
    unittest.main()
