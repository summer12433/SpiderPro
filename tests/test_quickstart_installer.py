"""Exercise the Bash installer with local Docker/curl stand-ins; no daemon, server or published port."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


INSTALL = Path(__file__).resolve().parents[1] / 'deploy/quickstart/install-master.sh'
CID = '1' * 64


@unittest.skipUnless(sys.platform.startswith('linux') and shutil.which('bash'), 'Linux installer filesystem semantics')
class QuickstartInstallerTests(unittest.TestCase):
    def run_fixture(self, root, healthy, *, new_env=False):
        quick = root / 'quick'; quick.mkdir(); shutil.copy2(INSTALL, quick / 'install-master.sh')
        tools = root / 'fixture-bin'; tools.mkdir()
        def stub(name, source):
            p = tools / name; p.write_text('#!/bin/sh\nset -eu\n' + source); p.chmod(0o700)
        stub('docker', '''case "$*" in
            'compose version'|'info'|'compose up -d --build') exit 0;;
            'compose ps -q master') echo "$FIX_CID";;
            'compose port master 18446') printf '0.0.0.0:29446\\n[::]:29446\\n';;
            'compose port master 18443') printf '0.0.0.0:29443\\n';;
            inspect*) [ "$4" = "$FIX_CID" ]; echo "$FIX_HEALTH";;
            exec*) [ "$2" = "$FIX_CID" ] && [ "$3" = cat ] && [ "$4" = /data/secrets/pki/ca.crt ]; echo 'public-only fixture';;
            *) exit 72;;
            esac
''')
        stub('curl', '''[ "$1" = --noproxy ] && [ "$3" = --cacert ] && grep -qx 'public-only fixture' "$4" || exit 1
            case "$*" in *'https://127.0.0.1:29446/healthz') touch "$FIX_CURL_REACHED";; *) exit 1;; esac
''')
        stub('sleep', 'exit 0\n')
        private = 'sample-only-not-a-login-credential'
        if not new_env:
            (quick / '.env').write_text('SPIDERPRO_PUBLIC_HOST=workers.example.test\n'
                                     + 'SPIDERPRO_DEFAULT_ADMIN_PASSWORD=' + private + '\n'
                                     + 'IGNORED_DATA=$(touch shell-sourced-dotenv)\n')
            (quick / '.env').chmod(0o644)
        env = {**os.environ, 'PATH': str(tools) + os.pathsep + os.environ['PATH'], 'FIX_CID': CID,
               'FIX_HEALTH': 'healthy' if healthy else 'starting', 'FIX_CURL_REACHED': str(quick / 'curl-reached'),
               'SPIDERPRO_PUBLIC_HOST':'workers.example.test','SPIDERPRO_UI_PORT':'29446','SPIDERPRO_EDGE_PORT':'29443'}
        result = subprocess.run(['bash', 'install-master.sh'], cwd=quick, env=env, text=True, capture_output=True, timeout=20)
        self.assertNotIn(private, result.stdout + result.stderr)
        self.assertFalse((quick / 'shell-sourced-dotenv').exists())
        self.assertEqual((quick / '.env').stat().st_mode & 0o777, 0o600)
        return result, quick

    def test_custom_ports_are_pinned_to_the_current_container_and_no_credentials_are_printed(self):
        for new in (False, True):
            with self.subTest(new_env=new), tempfile.TemporaryDirectory() as d:
                res, quick = self.run_fixture(Path(d), True, new_env=new)
                self.assertEqual(res.returncode, 0, res.stderr)
                self.assertTrue((quick / 'curl-reached').exists())
                self.assertIn('https://workers.example.test:29446/spiderpro', res.stdout)
                self.assertIn('workers.example.test:29443', res.stdout)
                if new:
                    text = (quick / '.env').read_text(); self.assertIn('SPIDERPRO_UI_PORT=29446', text)
                    self.assertIn('SPIDERPRO_EDGE_PORT=29443', text)

    def test_unhealthy_project_container_cannot_be_masked_by_another_healthy_http_listener(self):
        with tempfile.TemporaryDirectory() as d:
            res, quick = self.run_fixture(Path(d), False)
            self.assertNotEqual(res.returncode, 0)
            self.assertNotIn('Master is READY', res.stdout)
            self.assertFalse((quick / 'curl-reached').exists())


if __name__ == '__main__':
    unittest.main()
