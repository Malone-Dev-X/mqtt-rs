"""Broker fixtures honor platform executable names and an explicit CI override."""

from pathlib import Path
import runpy
import sys

import pytest


@pytest.mark.parametrize('platform', ['win32', 'linux', 'darwin'])
@pytest.mark.parametrize('override', [False, True])
def test_broker_executable_selection(platform, override, monkeypatch, tmp_path):
    fixture_path = Path(__file__).with_name('conftest.py')
    executable = str(tmp_path / 'custom-broker')
    if override:
        monkeypatch.setenv('MQTT_TEST_BROKER', executable)
    else:
        monkeypatch.delenv('MQTT_TEST_BROKER', raising=False)
    monkeypatch.setattr(sys, 'platform', platform)
    fixture = runpy.run_path(str(fixture_path))
    expected = (
        executable
        if override
        else str(fixture_path.resolve().parents[3] / 'target/debug' / ('mqtt.exe' if platform == 'win32' else 'mqtt'))
    )
    assert fixture['BROKER_BIN'] == expected
