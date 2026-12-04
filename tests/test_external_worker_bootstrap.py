"""Generated Worker bundles: real package scripts, isolated optional binaries, no production network/Docker."""
from contextlib import contextmanager
import base64
import io
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

import yaml

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / 'src'))
from crawler_management.service import ManagementService


def bundle(wid, mode):
    svc = object.__new__(ManagementService)
    svc.register_worker_onboarding = lambda *a, **kw: {'onboarding_id': '00000000-0000-4000-8000-000000000001'}
    svc.record_entity_lifecycle = lambda *a, **kw: None
    svc.list_package_mirrors = lambda: {'pypi': [], 'npm': []}
    class Cursor:
        def execute(self, *a, **kw): pass
        def fetchone(self): return None
    @contextmanager
    def transaction():
        yield Cursor()
    svc.transaction = transaction
    return svc.issue_worker_join_token('admin', wid, mode, ('windows' if mode == 'windows_exe' else 'linux'),
                                       key='ephemeral-bootstrap-test', request_host='127.0.0.1:9', request_proto='https')


def fixture_inputs():
    return {'agent_bin_bytes': b'fixture-agent', 'agent_arm64_bytes': b'fixture-arm', 'runner_bin_bytes': b'fixture-runner',
            'certificate_sha256': 'a' * 64, 'cert_pem': b'fixture-cert', 'key_pem': b'fixture-private-key',
            'ca_pem': b'fixture-ca', 'cert_provision_mode': 'TEST_ONLY'}


def open_bundle(data, osname):
    return zipfile.ZipFile(io.BytesIO(base64.b64decode(data[osname + '_bundle_base64'], validate=True)))


def release_bins():
    directory = os.environ.get('SPIDERPRO_TEST_WORKER_BINS', '')
    return Path(directory) if directory and Path(directory).is_dir() else None


class ExternalWorkerBootstrapTests(unittest.TestCase):
    def test_compose_context_has_no_token_or_tls_key_and_named_pipes_are_per_worker(self):
        with patch('crawler_management.service._maybe_provision_worker_mtls_bundle', return_value=fixture_inputs()), \
                patch('crawler_management.service._read_master_public_ca_pem', return_value=b'fixture-public-ca'):
            first = bundle('test-worker-a', 'windows_exe'); second = bundle('test-worker-b', 'windows_exe')
        with open_bundle(first, 'docker') as z:
            rules = z.read('.dockerignore').decode().splitlines()
            self.assertEqual(rules[0], '*')
            self.assertFalse(any(x.startswith(('!.env', '!tls', '!master_ui_ca')) for x in rules))
            self.assertNotIn(first['join_token'].encode(), z.read('worker_daemon.py'))
            compose = next(iter(yaml.safe_load(z.read('docker-compose.yml'))['services'].values()))
            self.assertIn('.env', compose['env_file'])
            self.assertIn('./tls:/app/tls:ro', compose['volumes'])
            self.assertIn('./master_ui_ca.pem:/app/master_ui_ca.pem:ro', compose['volumes'])
        pipes = set()
        for d in (first, second):
            with open_bundle(d, 'windows') as z:
                script = z.read('start_worker.ps1').decode('utf-8-sig')
                pipe = next(l.split("'", 2)[1] for l in script.splitlines() if l.startswith('$workerPipe = '))
                self.assertTrue(pipe.startswith(r'\\.\pipe\crawler-node-'))
                self.assertIn('pipe_name = $workerPipe', script)
                self.assertIn('interactive_pipe -NotePropertyValue $workerPipe', script)
                pipes.add(pipe)
        self.assertEqual(len(pipes), 2)

    @unittest.skipUnless(platform.system() == 'Linux' and shutil.which('bash'), 'Linux process and ownership semantics')
    def test_stale_pid_does_not_stop_unrelated_process(self):
        with patch('crawler_management.service._maybe_provision_worker_mtls_bundle', return_value=fixture_inputs()), \
                patch('crawler_management.service._read_master_public_ca_pem', return_value=None):
            data = bundle('safe-pid-worker', 'linux_bin')
        with tempfile.TemporaryDirectory() as tmp, open_bundle(data, 'linux') as z:
            root = Path(tmp); z.extractall(root); (root / 'state').mkdir()
            with subprocess.Popen(['sleep', '20']) as sleeper:
                try:
                    (root / 'state/worker-agent.pid').write_text(str(sleeper.pid))
                    (root / 'state/worker-daemon.pid').write_text('-1')
                    subprocess.run(['bash', 'stop_worker.sh'], cwd=root, check=True, capture_output=True, timeout=5)
                    self.assertIsNone(sleeper.poll())
                finally:
                    sleeper.terminate(); sleeper.wait(timeout=5)

    def test_generated_native_real_agent_config_and_session_runner(self):
        bins = release_bins()
        if not bins or not shutil.which('openssl'):
            self.skipTest('set SPIDERPRO_TEST_WORKER_BINS to native release executables; requires OpenSSL')
        system = platform.system()
        if system not in ('Linux', 'Windows'):
            self.skipTest('compiled Linux/Windows binaries required')
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp); ca = tmp / 'fixture-ca.crt'; cakey = tmp / 'fixture-ca.key'
            cfg = tmp / 'ca.cnf'; cfg.write_text('[req]\nprompt=no\ndistinguished_name=dn\n[dn]\nCN=SpiderPro test CA\n')
            subprocess.run(['openssl', 'req', '-config', str(cfg), '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2',
                            '-subj', '/CN=SpiderPro temporary test CA', '-addext', 'basicConstraints=critical,CA:TRUE',
                            '-keyout', str(cakey), '-out', str(ca)], check=True, capture_output=True, timeout=30)
            with patch.dict(os.environ, {'SPIDERPRO_WORKER_BIN_DIR': str(bins), 'SPIDERPRO_WORKER_CA_CERT': str(ca),
                      'SPIDERPRO_WORKER_CA_KEY': str(cakey), 'SPIDERPRO_PUBLIC_UI_CA_CERT': str(ca),
                      'SPIDERPRO_MASTER_TLS_ENDPOINT': '127.0.0.1:9', 'SPIDERPRO_PUBLIC_URL': 'https://127.0.0.1:9'}):
                data = bundle('offline-config-worker', 'windows_exe' if system == 'Windows' else 'linux_bin')
            self.assertTrue(data['mtls_ready'])
            root = tmp / 'private worker'; root.mkdir(mode=0o700)
            with open_bundle(data, 'windows' if system == 'Windows' else 'linux') as z:
                z.extractall(root)
            if system == 'Windows':
                self.assertTrue(data['windows_agent_bundled'])
                script = (root / 'start_worker.ps1').read_text(encoding='utf-8-sig')
                # Execute the generated DACL, interpreter discovery, runner check and config rewrite only.
                # The suffix would start processes and contact a real Master; never run it here.
                script = script[:script.index('# 5.')] + '\n& $agentExe --config $cfgPath --check-config\nexit $LASTEXITCODE\n'
                (root / 'config-check.ps1').write_text(script, encoding='utf-8-sig')
                res = subprocess.run(['powershell.exe', '-NoProfile', '-NonInteractive', '-ExecutionPolicy','Bypass',
                                      '-File', str(root / 'config-check.ps1')], capture_output=True, timeout=35)
                self.assertEqual(res.returncode, 0, (res.stderr or res.stdout)[-600:])
                if (root / 'etc/runner.json').exists():
                    self.assertTrue(json.loads((root / 'etc/worker.json').read_text())['interactive_pipe'])
                return
            self.assertTrue(data['linux_agent_bundled'])
            script = (root / 'start_worker.sh').read_text()
            end = script.index('  nohup "$AGENT_BIN" --config')
            # Use the actual launcher's fix-ups, architecture selection and real config/TLS validation, no socket dial.
            check_script = script[:end] + '  exit 0\nelse\n  exit 99\nfi\n'
            (root / 'config-check.sh').write_text(check_script)
            # Contain the template's SDK path registration within a throwaway venv.
            venv = tmp / 'venv'; subprocess.run([sys.executable, '-m', 'venv', '--without-pip', str(venv)], check=True, timeout=20)
            env = {**os.environ, 'PATH': str(venv / 'bin') + os.pathsep + os.environ['PATH'], 'PYTHONUSERBASE': str(tmp / 'userbase')}
            res = subprocess.run(['bash', 'config-check.sh'], cwd=root, env=env, capture_output=True, timeout=25)
            self.assertEqual(res.returncode, 0, (res.stderr or res.stdout)[-500:])
            self.assertFalse((root / 'etc/versions.json').exists(), 'fresh map is valid; do not fabricate project receipts')
            if os.geteuid() == 0:
                os.chown(root / 'etc', 65534, 65534)
                res = subprocess.run(['bash', 'config-check.sh'], cwd=root, env=env, capture_output=True, timeout=10)
                self.assertEqual(res.returncode, 2)
                self.assertIn(b'WORKER_BUNDLE_OWNERSHIP_INVALID: etc', res.stderr)


if __name__ == '__main__':
    unittest.main()
