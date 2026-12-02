"""207 UI-only increment: read-only snapshot first, backup, manifest+pins, no restarts.

Staged as deploy_207_ui.py under a fresh RootTTY-owned /tmp control directory.
Secrets stay on the server and in process memory; reports contain no credentials.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import http.client
import importlib.util
import json
import os
from pathlib import Path
import re
import shutil
import socket
import ssl
import stat
import subprocess
import time

APP = Path('/home/crawler-platform-master')
CONTROL = Path(__file__).resolve().parent
ASSETS = ('index.html', 'app.js', 'app.css')
ROLES = ('management-https', 'worker-artifacts', 'gateway', 'edge')
MANIFEST = APP / 'etc/python-runtime-manifest.json'
PINS = [APP / ('deploy/preflight/crawler-platform-master-' + role + '.sh') for role in ROLES[:2]]
SPIDERPRO_DIR = APP / 'app/src/crawler_management/spiderpro'


def asset_dir():
    return SPIDERPRO_DIR


def asset_prefix():
    return '/spiderpro'


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def run(argv, data=None):
    result = subprocess.run(argv, input=data, capture_output=True, timeout=120)
    if result.returncode:
        raise RuntimeError('COMMAND_FAILED:' + Path(argv[0]).name)
    return result.stdout.decode('utf-8')


def inventory():
    spec = importlib.util.spec_from_file_location('inventory', APP / 'app/tools/build_python_https_manifest.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.inventory(APP)


def services():
    values = {}
    for role in ROLES:
        raw = run(['systemctl', 'show', 'crawler-platform-master-' + role + '.service',
                   '-p', 'ActiveState', '-p', 'SubState', '-p', 'NRestarts', '-p', 'MainPID',
                   '-p', 'ActiveEnterTimestamp', '-p', 'ExecMainStartTimestamp'])
        values[role] = dict(line.split('=', 1) for line in raw.splitlines() if '=' in line)
    return values


def _discover_edge_host():
    env_host = os.environ.get('SPIDERPRO_MASTER_HOST', '').strip()
    if env_host:
        return env_host
    for rel in ('etc/edge-router.json', 'etc/edge.json'):
        try:
            cfg = json.loads((APP / rel).read_bytes())
            listen = str(cfg.get('listen_address') or '')
            if ':' in listen:
                h = listen.rsplit(':', 1)[0].strip('[]')
                if h and h != '0.0.0.0':
                    return h
        except Exception:
            pass
    return '127.0.0.1'


def _discover_redis_addr():
    env_host = os.environ.get('SPIDERPRO_REDIS_HOST', '').strip()
    env_port = int(os.environ.get('SPIDERPRO_REDIS_PORT', '6379') or '6379')
    if env_host:
        return env_host, env_port
    try:
        cfg = json.loads((APP / 'etc/gateway-daemon.json').read_bytes())
        addr = str((cfg.get('redis') or {}).get('address') or cfg.get('redis_address') or '')
        if ':' in addr:
            h, p = addr.rsplit(':', 1)
            if h and p.isdigit():
                return h.strip('[]'), int(p)
    except Exception:
        pass
    return '127.0.0.1', env_port


class ManagementConnection(http.client.HTTPSConnection):
    def connect(self):
        raw = socket.create_connection((_discover_edge_host(), int(os.environ.get('SPIDERPRO_MASTER_PORT', '443') or '443')), timeout=20)
        self.sock = self._context.wrap_socket(raw, server_hostname=self.host)


def http_snapshot():
    ca_path = os.environ.get('SPIDERPRO_CA_FILE', '/root/crawler-pki-r1/ca.pem')
    context = ssl.create_default_context(cafile=ca_path)
    context.set_alpn_protocols(['http/1.1'])
    token = (APP / 'secrets/management/operator.token').read_text().strip()
    http, bodies = {}, {}
    prefix = asset_prefix()
    paths = ['/healthz', prefix, prefix + '/app.js', prefix + '/app.css', '/api/v1/projects',
             '/api/v1/audit?limit=5', '/api/v1/runs?limit=20', '/api/v1/workers', '/api/v1/templates']
    for path in paths:
        connection = ManagementConnection('manage.crawler.internal', context=context, timeout=20)
        connection.request('GET', path, headers={'Authorization': 'Bearer ' + token} if path.startswith('/api/') else {})
        response = connection.getresponse()
        raw = response.read(4 * 1024**2)
        http[path] = response.status
        if path.startswith(prefix):
            bodies[path] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
        elif path in ('/api/v1/workers', '/api/v1/templates') and response.status == 200:
            bodies[path] = json.loads(raw)
        connection.close()
    for path in ('/api/v1/projects', '/api/v1/audit', '/api/v1/runs'):
        connection = ManagementConnection('manage.crawler.internal', context=context, timeout=20)
        connection.request('GET', path)
        response = connection.getresponse(); response.read()
        http['unauthorized:' + path] = response.status; connection.close()
    return http, bodies


def redis_pending():
    password = Path(os.environ.get('SPIDERPRO_REDIS_PASSWORD_FILE', '/home/crawler-platform-infra/secrets/redis_gateway_password')).read_text().strip()
    conn = socket.create_connection(_discover_redis_addr(), timeout=10)
    stream = conn.makefile('rb')
    def read():
        prefix = stream.read(1); line = stream.readline().rstrip(b'\r\n')
        if prefix == b'+': return line.decode()
        if prefix == b':': return int(line)
        if prefix == b'$':
            length = int(line)
            if length < 0: return None
            value = stream.read(length); stream.read(2); return value.decode()
        if prefix == b'*': return [read() for _ in range(int(line))]
        raise RuntimeError('REDIS_READ_FAILED')
    def call(*parts):
        raw = [str(part).encode() for part in parts]
        conn.sendall(b'*' + str(len(raw)).encode() + b'\r\n' + b''.join(
            b'$' + str(len(part)).encode() + b'\r\n' + part + b'\r\n' for part in raw))
        return read()
    try:
        if call('AUTH', 'gateway', password) != 'OK': raise RuntimeError('REDIS_AUTH_FAILED')
        # XPENDING is already allowed by the production least-privilege ACL.
        # Do not expand it to EXISTS/XINFO or probe obsolete historical shards.
        config = json.loads((APP / 'etc/gateway-daemon.json').read_bytes())
        def field(value, key):
            if isinstance(value, dict):
                if key in value: return value[key]
                for child in value.values():
                    found = field(child, key)
                    if found is not None: return found
            return None
        name, group = field(config, 'stream_name'), field(config, 'consumer_group')
        if not isinstance(name, str) or not name.startswith('crawler:') or not isinstance(group, str):
            raise RuntimeError('REDIS_STREAM_CONFIG_INVALID')
        return {name + '|' + group: call('XPENDING', name, group)[0]}
    finally:
        stream.close(); conn.close()


def snapshot():
    http, bodies = http_snapshot()
    state = services()
    actual = inventory()
    recorded = json.loads(MANIFEST.read_bytes())
    extra = sorted(set(actual['files']) - set(recorded['files']))
    missing = sorted(set(recorded['files']) - set(actual['files']))
    altered = sorted(name for name in set(actual['files']) & set(recorded['files'])
                     if actual['files'][name] != recorded['files'][name])
    result = {'at': datetime.now(timezone.utc).isoformat(), 'services': state, 'http': http,
              'assets': {name: sha(asset_dir() / name) for name in ASSETS},
              'runtime_manifest': {'sha256': sha(MANIFEST), 'files': len(actual['files']),
                                   'recorded_files': len(recorded['files']), 'matches_disk': actual == recorded,
                                   'extra': [{'path': name, 'sha256': actual['files'][name],
                                              'bytes': (APP / name).stat().st_size,
                                              'mtime_ns': (APP / name).stat().st_mtime_ns}
                                             for name in extra],
                                   'missing': missing, 'altered': altered},
              'preflight_hashes': {path.name: sha(path) for path in PINS},
              'workers': bodies.get('/api/v1/workers', {}), 'templates': bodies.get('/api/v1/templates', {}),
              'served_assets': {key: value for key, value in bodies.items() if key.startswith(asset_prefix())},
              'pel': redis_pending(), 'services_restarted': False}
    req_workers = tuple(w.strip() for w in os.environ.get('SPIDERPRO_REQUIRED_WORKERS', '').split(',') if w.strip())
    workers_list = result['workers'].get('workers', [])
    workers_ok = (
        all(any(w.get('worker_id') == worker and w.get('online') for w in workers_list) for worker in req_workers)
        if req_workers
        else (not workers_list or any(w.get('online') for w in workers_list))
    )
    result['operational_pass'] = (all(s.get('ActiveState') == 'active' and s.get('SubState') == 'running' and s.get('NRestarts') == '0' for s in state.values())
        and all(code == (401 if path.startswith('unauthorized:') else 200) for path, code in http.items())
        and all(v == 0 for v in result['pel'].values())
        and workers_ok)
    result['pass'] = result['operational_pass'] and result['runtime_manifest']['matches_disk']
    return result


def atomic(target, raw, mode):
    temp = target.with_name(target.name + '.ui5-' + str(time.time_ns()))
    fd = os.open(temp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    with os.fdopen(fd, 'wb') as out:
        out.write(raw); out.flush(); os.fsync(out.fileno())
    os.chmod(temp, mode); os.replace(temp, target)
    fd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)


def real_preflights():
    results = {}
    for path in PINS:
        raw = path.read_text()
        if ' -I -B ' not in raw or 'exit 0' in raw or 'PYTHON_HTTPS_PREFLIGHT_OK' not in raw:
            raise RuntimeError('PREFLIGHT_WRAPPER_INVALID')
        result = subprocess.run(['/bin/bash', str(path)], capture_output=True, timeout=300)
        # Never include arbitrary stderr/config material in an evidence file.
        results[path.name] = {'exit_code': result.returncode,
            'ok_marker': b'PYTHON_HTTPS_PREFLIGHT_OK' in result.stdout}
        if result.returncode or not results[path.name]['ok_marker']:
            raise RuntimeError('REAL_PREFLIGHT_FAILED:' + path.name)
    return results


EXPECTED_UID = 0


def deploy():
    before = snapshot()
    quarantine = []
    if not before['pass']:
        m = before.get('runtime_manifest', {})
        allowed = CONTROL / 'quarantine.json'
        if (not before.get('operational_pass') or m.get('missing') or m.get('altered') or
                not m.get('extra') or not allowed.is_file() or json.loads(allowed.read_bytes()) != m['extra']):
            raise RuntimeError('BASELINE_NOT_HEALTHY')
        for item in m['extra']:
            relative = Path(item['path']); target = APP / relative
            meta = target.lstat()
            if (relative.is_absolute() or '..' in relative.parts or '__pycache__' not in relative.parts
                    or relative.suffix != '.pyc' or not item['path'].startswith(('app/', 'runtime/python/'))
                    or not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1 or meta.st_uid != EXPECTED_UID
                    or sha(target) != item['sha256'] or meta.st_size != item['bytes']
                    or meta.st_mtime_ns != item['mtime_ns']):
                raise RuntimeError('QUARANTINE_SCOPE_INVALID')
            quarantine.append(target)
    payload = json.loads((CONTROL / 'payload.json').read_bytes())
    if set(payload) != set(ASSETS): raise RuntimeError('PAYLOAD_SET_INVALID')
    ui = APP / 'app/src/crawler_management/spiderpro'
    for name in ASSETS:
        path = CONTROL / name
        if path.is_symlink() or sha(path) != payload[name]: raise RuntimeError('PAYLOAD_HASH_INVALID')
    changed = [name for name in ASSETS if payload[name] != before['assets'][name]]
    if not changed: raise RuntimeError('NO_UI_DELTA')
    backup = APP / 'deploy' / ('ui5-assets-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
    backup.mkdir(mode=0o700, exist_ok=False)
    targets = [ui / name for name in changed] + [MANIFEST] + PINS
    modes = {target: target.stat().st_mode & 0o777 for target in targets}
    for target in targets:
        dest = backup / target.relative_to(APP); dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(target, dest)
    receipt = {'pass': False, 'before': before, 'backup_root': str(backup), 'changed_assets': changed,
               'services_restarted': False, 'rollback': False}
    isolated = []
    try:
        for target in quarantine:
            dest = backup / 'quarantined' / target.relative_to(APP)
            dest.parent.mkdir(parents=True, exist_ok=True)
            os.rename(target, dest)
            isolated.append((target, dest))
        receipt['quarantined_unlisted_pyc'] = before['runtime_manifest'].get('extra', [])
        # Verify the original pinned baseline after removing only explicit drift.
        if inventory() != json.loads(MANIFEST.read_bytes()): raise RuntimeError('BASELINE_RUNTIME_DRIFT')
        for name in changed: atomic(ui / name, (CONTROL / name).read_bytes(), modes[ui / name])
        current = inventory()
        old = json.loads((backup / MANIFEST.relative_to(APP)).read_bytes())
        delta = sorted(k for k in set(old['files']) | set(current['files']) if old['files'].get(k) != current['files'].get(k))
        if delta != sorted('app/src/crawler_management/spiderpro/' + name for name in changed): raise RuntimeError('NON_UI_RUNTIME_DELTA')
        atomic(MANIFEST, (json.dumps(current, sort_keys=True, indent=2) + '\n').encode(), modes[MANIFEST])
        old_sha, new_sha = before['runtime_manifest']['sha256'], sha(MANIFEST)
        for target in PINS:
            raw = target.read_bytes()
            old_pin = ('checked ' + str(MANIFEST) + ' file ' + old_sha).encode()
            new_pin = ('checked ' + str(MANIFEST) + ' file ' + new_sha).encode()
            if raw.count(old_pin) != 1: raise RuntimeError('PREFLIGHT_PIN_BASELINE_INVALID')
            atomic(target, raw.replace(old_pin, new_pin), modes[target])
        receipt['preflight'] = real_preflights()
        after = snapshot(); receipt['after'] = after
        if not after['pass'] or after['services'] != before['services']: raise RuntimeError('POSTCHECK_FAILED')
        if after['assets'] != payload: raise RuntimeError('ASSET_POSTCHECK_FAILED')
        receipt['runtime_delta'] = delta; receipt['pass'] = True
    except Exception as error:
        receipt['failure_code'] = str(error) if re.fullmatch(r'[A-Z0-9_:.-]+', str(error)) else type(error).__name__
        for target in reversed(targets):
            atomic(target, (backup / target.relative_to(APP)).read_bytes(), modes[target])
        receipt['rollback'] = True
        try:
            receipt['rollback_preflight'] = real_preflights()
        except Exception as rollback_error:
            receipt['rollback_preflight'] = {'pass': False, 'failure': type(rollback_error).__name__}
        finally:
            for target, dest in reversed(isolated): os.rename(dest, target)
        receipt['after_rollback'] = snapshot()
    (backup / 'receipt.json').write_text(json.dumps(receipt, indent=2) + '\n')
    return receipt


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--mode', choices=('readonly', 'deploy'), required=True)
    args = parser.parse_args()
    os.umask(0o077)
    result = {'pass': False}
    try:
        if os.geteuid() != 0 or socket.gethostname() != 'i-y6ve60lx': raise RuntimeError('IDENTITY_MISMATCH')
        result = snapshot() if args.mode == 'readonly' else deploy()
    except Exception as error:
        result['failure_code'] = str(error) if re.fullmatch(r'[A-Z0-9_:.-]+', str(error)) else type(error).__name__
    (CONTROL / (args.mode + '.json')).write_text(json.dumps(result, indent=2) + '\n')
    print(json.dumps({'pass': result['pass'], 'mode': args.mode, 'failure_code': result.get('failure_code')}), flush=True)
    return 0 if result['pass'] else 1


if __name__ == '__main__':
    raise SystemExit(main())
