"""Regression contract for production operations, native OTLP, management API, and executable checks."""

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
                'groups',
                'acl_file',
                'ops_auth_token_file',
                'ops_tls_cert',
                'ops_tls_key',
                '/metrics',
                '/healthz',
                '/readyz',
                '/api/v1/clients',
                '/api/v1/sessions',
                '/api/v1/retained',
                '[otlp]',
                '/v1/metrics',
                '/v1/logs',
                '/v1/traces',
                'OTLP/HTTP',
                'deploy/otel-collector.yml',
                'OpenTelemetry',
                'Prometheus',
                'operations_smoke.py',
                '--production',
                'identity_groups',
            ):
                self.assertIn(needle, text)
            self.assertNotIn('[listener_security."mqtts://0.0.0.0:8883"]\nacl_file', text)
            self.assertNotIn('docker', text.lower())
            self.assertNotIn('container', text.lower())

    def test_operations_docs_describe_builtin_otlp_and_authenticated_management(self):
        english = (ROOT / 'docs' / 'en' / 'guides' / 'operations.md').read_text(encoding='utf-8')
        chinese = (ROOT / 'docs' / 'zh-CN' / 'guides' / 'operations.md').read_text(encoding='utf-8')
        self.assertNotIn('does not open OTLP connections', english)
        self.assertNotIn('不建立 OTLP 连接', chinese)
        self.assertIn('OTLP/HTTP protobuf', english)
        self.assertIn('OTLP/HTTP protobuf', chinese)
        self.assertIn('management_disabled', english)
        self.assertIn('management_disabled', chinese)
        self.assertIn('403', english)
        self.assertIn('403', chinese)
        self.assertIn('dependency', english.lower())
        self.assertIn('依赖', chinese)

    def test_docker_delivery_assets_are_removed(self):
        for relative in ('Dockerfile', '.dockerignore', 'deploy/docker-compose.yml', 'deploy/broker.toml'):
            self.assertFalse((ROOT / relative).exists(), relative)

    def test_collector_supports_prometheus_and_native_otlp_receivers(self):
        text = (ROOT / 'deploy' / 'otel-collector.yml').read_text(encoding='utf-8')
        for needle in (
            'otlp:',
            'http:',
            'prometheus:',
            'scrape_configs:',
            'metrics_path: /metrics',
            'targets: ["127.0.0.1:9090"]',
            'endpoint: 127.0.0.1:4318',
            'exporters:',
            'pipelines:',
            'receivers: [otlp, prometheus]',
            'receivers: [otlp]',
        ):
            self.assertIn(needle, text)

    def test_operations_smoke_script_is_executable_and_documented(self):
        script = ROOT / 'scripts' / 'operations_smoke.py'
        self.assertTrue(script.is_file())
        completed = subprocess.run([sys.executable, str(script), '--help'], capture_output=True, text=True, timeout=20)
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertIn('--mqtt', completed.stdout)
        self.assertNotIn('docker', completed.stdout.lower())
        text = script.read_text(encoding='utf-8')
        for needle in ('/api/v1/clients', '/api/v1/retained', '/v1/metrics', 'Authorization', 'ssl'):
            self.assertIn(needle, text)


if __name__ == '__main__':
    unittest.main()
