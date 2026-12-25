"""Completion callbacks can issue commands through their own client bridge."""

from pathlib import Path
import subprocess
import sys
import threading

import pytest

from async_support import run_call
from publish_support import complete, connected, publication
from control_peer import recv_packet


def exercise(kind, command):
    with connected(kind) as (client, conn, _callbacks, _logs):
        returned = threading.Event()

        def callback(_message):
            if command == 'unsubscribe':
                run_call(client.unsubscribe, 'callback/commands')
            else:
                client.set_on_publish(None)
            returned.set()

        client.set_on_publish(callback)
        for index in range(2 if command == 'unsubscribe' else 1):
            returned.clear()
            assert run_call(client.publish, 'callback/commands', bytes([index]), 1) == 0
            packet_id = publication(conn, 1)
            complete(conn, 1, packet_id)
            if command == 'unsubscribe':
                header, body = recv_packet(conn)
                assert header == 0xA2, 'callback command did not reach the peer'
                conn.sendall(b'\xb0\x04' + body[:2] + b'\x00\x00')
            assert returned.wait(3), 'callback command stalled the Python bridge'


@pytest.mark.parametrize('kind', ['sync', 'async'])
@pytest.mark.parametrize('command', ['unsubscribe', 'replace_callback'])
def test_publish_callback_can_issue_client_commands(kind, command):
    # A callback deadlock must not hold the pytest process's GIL and prevent timeouts.
    result = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), kind, command],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


if __name__ == '__main__':
    exercise(sys.argv[1], sys.argv[2])
