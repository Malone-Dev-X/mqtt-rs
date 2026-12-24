"""Exercise installed localization artifacts from outside the source checkout."""

import argparse
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path

CHINESE = re.compile(r'[\u3400-\u9fff]')

PYTHON_PROBE = r"""
import inspect
import pyrs_mqtt as mqtt

def check(condition, message):
    if not condition:
        raise AssertionError(message)

def disconnected(client):
    try:
        client.publish("language/probe", b"payload")
    except ConnectionError as error:
        return str(error)
    raise AssertionError("Disconnected publish did not raise ConnectionError")

uri = "mqtt://127.0.0.1:1"
en = mqtt.Client(uri, language="en")
zh = mqtt.Client(uri, language="zh-CN")
check(en.language == "en", "English client language")
check(zh.language == "zh-CN", "Chinese client language")
first, second = disconnected(en), disconnected(zh)
check(first != second, "Installed catalog messages must differ")
check(any("\u3400" <= char <= "\u9fff" for char in second), "Chinese catalog was not embedded")
check(disconnected(en) == first, "Another client changed the English instance language")
check(mqtt.AsyncClient(language="zh-CN").language == "zh-CN", "Async language forwarding")
check(mqtt.Client(uri).language == "en", "The library default changed with the host environment")
check(mqtt.Client(uri, language="auto").language == "zh-CN", "Explicit automatic locale selection")
for function, args in ((mqtt.publish.single, ("language/probe", b"payload")),
                       (mqtt.publish.multiple, ([],))):
    try:
        function(*args, language="unsupported-test-locale")
    except ValueError:
        pass
    else:
        raise AssertionError("Publish helper did not forward its language")
    check(inspect.signature(function).parameters["language"].kind is inspect.Parameter.KEYWORD_ONLY,
          "Language must be keyword-only")
message = mqtt.Message("中文/topic", b"\x00payload", qos=1)
check(message.topic == "中文/topic", "Topic data changed")
check(bytes(message.bytes()) == b"\x00payload", "Payload data changed")
print("Installed Python catalogs, instance isolation, helpers, signatures, and data verified.")
"""


def run(command, directory, environment):
    return subprocess.run(command, cwd=directory, env=environment, capture_output=True, text=True, encoding='utf-8')


def verify_cli(executable, directory, environment):
    version, configuration = [], []
    for language in ('en', 'zh-CN'):
        prefix = [str(executable), '--lang', language]
        help_result = run([*prefix, '--help'], directory, environment)
        if help_result.returncode or bool(CHINESE.search(help_result.stdout)) != (language == 'zh-CN'):
            raise AssertionError(f'{language} installed help failed: {help_result.stderr}')
        invalid = run([*prefix, 'sub'], directory, environment)
        if invalid.returncode != 2 or invalid.stdout or bool(CHINESE.search(invalid.stderr)) != (language == 'zh-CN'):
            raise AssertionError(f'{language} installed usage diagnostic failed: {invalid.stderr}')
        version.append(run([*prefix, '--version'], directory, environment))
        configuration.append(run([*prefix, 'config', 'list'], directory, environment))
    for pair in (version, configuration):
        if any(result.returncode or result.stderr for result in pair) or pair[0].stdout != pair[1].stdout:
            raise AssertionError('Language changed invariant version/configuration output')
    print('Installed CLI catalogs, stream isolation, exit codes, and invariant outputs verified.')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--cli', type=Path)
    parser.add_argument('--python', type=Path)
    args = parser.parse_args()
    if args.cli is None and args.python is None:
        parser.error('provide --cli and/or --python for the installed artifact')
    with tempfile.TemporaryDirectory(prefix='mqtt-i18n-installed-') as folder:
        directory = Path(folder)
        environment = dict(os.environ, NO_COLOR='1', MQTT_LANG='zh-CN', LC_ALL='zh_CN.UTF-8')
        environment['MQTT_CLI_HOME'] = str(directory / 'profiles.toml')
        environment.pop('LANGUAGE', None)
        if args.cli is not None:
            executable = directory / args.cli.name
            shutil.copy2(args.cli.resolve(), executable)
            verify_cli(executable, directory, environment)
        if args.python is not None:
            result = run([str(args.python.absolute()), '-I', '-c', PYTHON_PROBE], directory, environment)
            if result.returncode:
                raise AssertionError(result.stderr)
            print(result.stdout.rstrip())
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
