"""Offline UI-only deployment tests; no connection, no service operation."""
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location('ui5_assets', CODE / 'deploy/scripts/ui5_assets.py')
ui5 = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ui5)


class UI5AssetTests(unittest.TestCase):
    def test_no_restart_or_bypass_and_only_three_assets(self):
        text = (CODE / 'deploy/scripts/ui5_assets.py').read_text(encoding='utf-8')
        self.assertEqual(ui5.ASSETS, ('index.html', 'app.js', 'app.css'))
        for forbidden in ('"restart"', "'restart'", 'daemon-reload', 'reset-failed', 'verify=False', 'CERT_NONE'):
            self.assertNotIn(forbidden, text)
        self.assertIn('PYTHON_HTTPS_PREFLIGHT_OK', text)
        self.assertIn('before = snapshot()', text)
        self.assertIn("after['services'] != before['services']", text)

    def fixture(self, raw):
        root = Path(raw) / 'app-root'; control = Path(raw) / 'control'
        control.mkdir(); ui = root / 'app/src/crawler_management/spiderpro'; ui.mkdir(parents=True)
        manifest = root / 'etc/python-runtime-manifest.json'; manifest.parent.mkdir()
        old = {'schema': 'crawler.python-https-runtime.v1', 'files': {}}
        for name in ui5.ASSETS:
            (ui / name).write_text('old-' + name)
            (control / name).write_text('new-' + name)
            old['files']['app/src/crawler_management/spiderpro/' + name] = ui5.sha(ui / name)
        manifest.write_text(json.dumps(old))
        old_sha = ui5.sha(manifest)
        pins = [root / ('deploy/preflight/' + role + '.sh') for role in ('management-https', 'worker-artifacts')]
        for pin in pins:
            pin.parent.mkdir(parents=True, exist_ok=True)
            pin.write_text('checked ' + str(manifest) + ' file ' + old_sha + '\nreal-checker -I -B preserved\n')
        payload = {name: ui5.sha(control / name) for name in ui5.ASSETS}
        (control / 'payload.json').write_text(json.dumps(payload))
        services = {role: {'MainPID': '123', 'NRestarts': '0'} for role in ui5.ROLES}
        before = {'pass': True, 'assets': {name: ui5.sha(ui / name) for name in ui5.ASSETS},
                  'runtime_manifest': {'sha256': old_sha}, 'services': services}
        after = {'pass': True, 'assets': payload, 'services': services}
        def inventory():
            return {'schema': old['schema'], 'files': {'app/src/crawler_management/spiderpro/' + name: ui5.sha(ui / name) for name in ui5.ASSETS}}
        def atomic(path, data, mode):
            path.write_bytes(data)
        return root, control, ui, manifest, pins, before, after, inventory, atomic

    def test_deploy_changes_only_assets_manifest_and_pin_with_backup(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ui, manifest, pins, before, after, inventory, atomic = self.fixture(raw)
            old_files = {p: p.read_bytes() for p in [*(ui / name for name in ui5.ASSETS), manifest, *pins]}
            expected_uid = ui5.os.geteuid() if hasattr(ui5.os, 'geteuid') else 0
            with patch.multiple(ui5, APP=root, CONTROL=control, MANIFEST=manifest, PINS=pins, EXPECTED_UID=expected_uid), \
                    patch.object(ui5, 'snapshot', side_effect=[before, after]), \
                    patch.object(ui5, 'inventory', side_effect=inventory), \
                    patch.object(ui5, 'atomic', side_effect=atomic), \
                    patch.object(ui5, 'real_preflights', return_value={'both': 'PYTHON_HTTPS_PREFLIGHT_OK'}):
                result = ui5.deploy()
            self.assertTrue(result['pass'])
            self.assertFalse(result['services_restarted'])
            backup = Path(result['backup_root'])
            for path, data in old_files.items():
                self.assertEqual((backup / path.relative_to(root)).read_bytes(), data)
            for pin in pins:
                self.assertIn(ui5.sha(manifest), pin.read_text())
                self.assertIn('real-checker -I -B preserved', pin.read_text())

    def test_preflight_failure_restores_original_bytes(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ui, manifest, pins, before, after, inventory, atomic = self.fixture(raw)
            old_files = {p: p.read_bytes() for p in [*(ui / name for name in ui5.ASSETS), manifest, *pins]}
            expected_uid = ui5.os.geteuid() if hasattr(ui5.os, 'geteuid') else 0
            with patch.multiple(ui5, APP=root, CONTROL=control, MANIFEST=manifest, PINS=pins, EXPECTED_UID=expected_uid), \
                    patch.object(ui5, 'snapshot', side_effect=[before, before]), \
                    patch.object(ui5, 'inventory', side_effect=inventory), \
                    patch.object(ui5, 'atomic', side_effect=atomic), \
                    patch.object(ui5, 'real_preflights', side_effect=[RuntimeError('REAL_PREFLIGHT_FAILED'), {'both': 'ok'}]):
                result = ui5.deploy()
            self.assertFalse(result['pass'])
            self.assertTrue(result['rollback'])
            self.assertEqual(result['failure_code'], 'REAL_PREFLIGHT_FAILED')
            for path, data in old_files.items(): self.assertEqual(path.read_bytes(), data)

    def test_unhealthy_baseline_never_writes(self):
        with patch.object(ui5, 'snapshot', return_value={'pass': False}), patch.object(ui5, 'atomic') as atomic:
            with self.assertRaisesRegex(RuntimeError, 'BASELINE_NOT_HEALTHY'): ui5.deploy()
            atomic.assert_not_called()

    def test_exact_unlisted_pyc_is_quarantined_not_added_to_manifest(self):
        with tempfile.TemporaryDirectory() as raw:
            root, control, ui, manifest, pins, before, after, inventory, atomic = self.fixture(raw)
            pyc = root / 'app/src/__pycache__/sample.pyc'
            pyc.parent.mkdir(); pyc.write_bytes(b'unlisted-bytecode')
            info = pyc.stat()
            item = {'path': pyc.relative_to(root).as_posix(), 'sha256': ui5.sha(pyc),
                    'bytes': info.st_size, 'mtime_ns': info.st_mtime_ns}
            before['pass'] = False; before['operational_pass'] = True
            before['runtime_manifest'].update(extra=[item], missing=[], altered=[])
            (control / 'quarantine.json').write_text(json.dumps([item]))
            expected_uid = ui5.os.geteuid() if hasattr(ui5.os, 'geteuid') else 0
            with patch.multiple(ui5, APP=root, CONTROL=control, MANIFEST=manifest, PINS=pins, EXPECTED_UID=expected_uid), \
                    patch.object(ui5, 'snapshot', side_effect=[before, after]), \
                    patch.object(ui5, 'inventory', side_effect=inventory), \
                    patch.object(ui5, 'atomic', side_effect=atomic), \
                    patch.object(ui5.os, 'geteuid', return_value=0, create=True), \
                    patch.object(ui5, 'real_preflights', return_value={'both': 'ok'}):
                # Linux production lstat must see uid0; Windows stat uses uid0 too.
                result = ui5.deploy()
            self.assertTrue(result['pass'])
            self.assertFalse(pyc.exists())
            self.assertEqual((Path(result['backup_root']) / 'quarantined' / item['path']).read_bytes(), b'unlisted-bytecode')
            self.assertNotIn(item['path'], json.loads(manifest.read_bytes())['files'])


if __name__ == '__main__':
    unittest.main()
