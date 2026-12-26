"""Regression contract for production operations, OTel, and executable checks."""

import subprocess
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


class OperationsContract(unittest.TestCase):
    def test_operations_docs_exist_in_both_languages(self):
        for language in ('en', 'zh-CN'):
            page = ROOT / 'docs' / language / 'guides' / 'operations.md'
            self.assertTrue(page.is_file())
            text = page.read_text(encoding='utf-8')
            for needle in (
                'listener_security',
                'allowlist',
                'denylist',
                'deny_publish',
                'deny_subscribe',
                'acl_file',
                '/metrics',
                '/healthz',
                '/readyz',
                'deploy/otel-collector.yml',
                'OpenTelemetry',
                'Prometheus',
                'operations_smoke.py',
                '--production',
            ):
                self.assertIn(needle, text)
            self.assertNotIn('[listener_security."mqtts://0.0.0.0:8883"]\nacl_file', text)
            self.assertNotIn('docker', text.lower())
            self.assertNotIn('container', text.lower())

    def test_operations_docs_do_not_claim_builtin_otlp_trace_export(self):
        english = (ROOT / 'docs' / 'en' / 'guides' / 'operations.md').read_text(encoding='utf-8')
        chinese = (ROOT / 'docs' / 'zh-CN' / 'guides' / 'operations.md').read_text(encoding='utf-8')
        self.assertIn('does not open OTLP connections', english)
        self.assertIn('不建立 OTLP 连接', chinese)
        self.assertIn('Prometheus receiver', english)
        self.assertIn('Prometheus receiver', chinese)

    def test_docker_delivery_assets_are_removed(self):
        for relative in ('Dockerfile', '.dockerignore', 'deploy/docker-compose.yml', 'deploy/broker.toml'):
            self.assertFalse((ROOT / relative).exists(), relative)

    def test_collector_scrapes_mqtt_prometheus_metrics(self):
        text = (ROOT / 'deploy' / 'otel-collector.yml').read_text(encoding='utf-8')
        for needle in (
            'prometheus:',
            'scrape_configs:',
            'metrics_path: /metrics',
            'targets: ["127.0.0.1:9090"]',
            'exporters:',
            'pipelines:',
            'receivers: [prometheus]',
        ):
            self.assertIn(needle, text)

    def test_operations_smoke_script_is_executable_and_documented(self):
        script = ROOT / 'scripts' / 'operations_smoke.py'
        self.assertTrue(script.is_file())
        completed = subprocess.run([sys.executable, str(script), '--help'], capture_output=True, text=True, timeout=20)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn('--mqtt', completed.stdout)
        self.assertNotIn('docker', completed.stdout.lower())


if __name__ == '__main__':
    unittest.main()
