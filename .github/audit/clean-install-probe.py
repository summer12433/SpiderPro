"""Acceptance of the public user journey, strictly on a fresh, disposable local Linux runner."""
import base64
import hashlib
import http.cookiejar
import io
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import zipfile


def gate(ok, message):
    if not ok:
        raise RuntimeError(message)


def step(text):
    print('ACCEPTANCE: ' + text, flush=True)


def docker(*args, data=None, limit=90):
    p = subprocess.run(['docker', *args], input=data, capture_output=True, timeout=limit)
    if p.returncode != 0:
        # Never echo generated credentials, bundle contents or arbitrary process logs to the workflow.
        # Only symbolic allowlisted diagnostics, never raw worker-daemon lines or config values.
        text=(p.stdout+b'\n'+p.stderr).decode(errors='replace')
        codes=sorted(set(re.findall(r'\b(?:WORKER|RUNNER|PROJECT|TLS|CONFIG|STORAGE)_[A-Z_]{3,75}\b',text)))[:6]
        kind=next((k for k in ('syntax error','Permission denied','not found','cannot execute','ModuleNotFoundError','CERTIFICATE_VERIFY_FAILED') if k.lower() in text.lower()),None)
        raise RuntimeError('docker operation failed: '+args[0]+', rc='+str(p.returncode)+', codes='+str(codes)+', category='+str(kind))
    return p.stdout


def clean_hexsha(b):
    return hashlib.sha256(b).hexdigest()


def wait(fn, label, seconds=120, gap=1):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        val=fn()
        if val:return val
        time.sleep(gap)
    raise RuntimeError('timed out: '+label)


did=os.environ.get('GITHUB_RUN_ID', '')
gate(re.fullmatch(r'\d+', did) and os.environ.get('RUNNER_ENVIRONMENT')=='github-hosted','must run only on an isolated hosted runner')
os.umask(0o077)
external='sp-audit-node-'+did
container='sp-audit-green-'+did
host='spiderpro-e2e.test'
ui=int(os.environ.get('SPIDERPRO_UI_PORT','18446'))
base=f'https://{host}:{ui}'
op_index=0
report={}
headline='Starting'

with tempfile.TemporaryDirectory(prefix='spiderpro-accept-') as tmp:
    # Bind only this synthetic CA to our client; do not turn off HTTPS certificate verification.
    root=Path(tmp); source_dir=Path(os.environ['QUICKSTART']).resolve()
    compose=['compose','--project-directory',str(source_dir)]
    master=docker(*compose,'ps','-q','master').decode().strip()
    gate(bool(re.fullmatch(r'[0-9a-f]{12,64}',master)), 'quickstart master not running')
    for svc in ('postgres','redis'):
        cid=docker(*compose,'ps','-q',svc).decode().strip()
        bindings=json.loads(docker('inspect','-f','{{json .NetworkSettings.Ports}}',cid))
        gate(not any(bindings.values()),svc+' should not publish a host port')
    ca=docker('exec',master,'cat','/data/secrets/pki/ca.crt').decode('ascii')
    ctx=ssl.create_default_context(cadata=ca); ctx.set_alpn_protocols(['http/1.1'])
    jar=http.cookiejar.CookieJar()
    client=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=ctx),urllib.request.HTTPCookieProcessor(jar))

    def api(method,path, body=None, raw=None, headers=None, authenticated=True):
        global op_index
        hdr=dict(headers or {})
        if body is not None:raw=json.dumps(body,ensure_ascii=False).encode();hdr['Content-Type']='application/json'
        if method=='POST':op_index+=1;hdr['Idempotency-Key']=f'accept-{did}-{op_index}'
        req=urllib.request.Request(base+path, data=raw, headers=hdr, method=method)
        try:
            with client.open(req,timeout=80) as f:return json.load(f)
        except urllib.error.HTTPError as exc:
            try:code=json.load(exc).get('code','')
            except Exception:code=''
            raise RuntimeError(f'{method} {path.split("?")[0]} HTTP {exc.code} '+(code if re.fullmatch('[A-Z0-9_]{1,128}',str(code)) else '')) from None

    def profile(wid):
        ws=api('GET','/api/v1/workers/overview')['workers']
        w=next((x for x in ws if x['worker_id']==wid),{})
        if not all(w.get(k) for k in ('online','mtls_online','task_capable')):return None
        for r in api('GET','/api/v1/environments').get('runtimes',[]):
            if r['worker_id']==wid and r.get('enabled',True) and r.get('python_path'):return r['profile_id']

    def disable(schedule_id):
        api('POST',f'/api/v1/schedules/{schedule_id}/state',{'enabled':False})

    try:
        headline='Master HTTPS/login and built-in worker'
        envfile=dict(l.strip().split('=',1) for l in (source_dir/'.env').read_text().splitlines() if l and not l.startswith('#') and '=' in l)
        api('POST','/api/v1/users/login',{'username':'admin','password': envfile['SPIDERPRO_DEFAULT_ADMIN_PASSWORD']})
        expected=(source_dir.parent.parent/'VERSION').read_text().strip()
        ver=api('GET','/api/v1/settings/update-status'); gate(ver['current_version']==ver['bundle_version']==expected,'wrong installed build')
        wait(lambda:profile('master-local'),'built-in worker');step('Master started, verified HTTPS, PG/Redis internal and built-in worker ready')
        headline='External Linux green starter'
        reply=api('POST','/api/v1/workers/join-tokens',{'worker_id':external,'deploy_mode':'linux_bin','os_family':'linux'})
        gate(reply.get('mtls_ready') is True,'green bundle lacks mTLS material')
        bundle=base64.b64decode(reply.pop('linux_bundle_base64'),validate=True); del reply
        with zipfile.ZipFile(io.BytesIO(bundle)) as z:
            gate(all(not x.startswith(('/', '\\')) and '..' not in Path(x).parts for x in z.namelist()),'unexpected bundle paths')
            gate({'etc/worker.json','tls/ca.pem','bin/worker-agent','start_worker.sh','stop_worker.sh','sdk/spiderpro_telemetry.py'}<=set(z.namelist()),'incomplete green worker bundle')
            cfg=json.loads(z.read('etc/worker.json'));gate(host in str(cfg),'external worker not pointed at advertised host')
        del cfg
        # This container is NOT on either Master network: ONLY host-published UI/edge can be used.
        # No Master volumes or environment, no Compose service DNS and no a priori credentials.
        docker('run','-d','--name',container,'--user','65534:65534','--add-host',host+':host-gateway',
               '--tmpfs','/opt/pack:rw,exec,nosuid,nodev,mode=0700,uid=65534,gid=65534','python:3.11-slim','sleep','infinity')
        # The *actual* worker user must unpack and own its protected directories. A host-UID
        # bind mount under a different container UID would correctly be refused by Go.
        docker('exec','-i',container,'python3','-c',
               "import io,os,sys,zipfile;os.umask(0o077);zipfile.ZipFile(io.BytesIO(sys.stdin.buffer.read())).extractall('/opt/pack')",data=bundle)
        del bundle
        docker('exec',container,'bash','/opt/pack/start_worker.sh',limit=120)
        env_id=wait(lambda:profile(external),'external worker mTLS + executable profile',130)
        report['external_green_worker_ready']=True; step('independent external worker enrolled using unmodified green package, real mTLS + Python profile ready')
        headline='Upload and scheduled execution'
        project='audit-job'; token='AUDIT_LINE_';n=220
        script="import sys,time\nfor i in range(%d):\n print('%s%%04d|航班验收' %% i,flush=True)\n if i%%5==0: print('ERR_LINE_%%04d' %% i,file=sys.stderr,flush=True)\n time.sleep(.045)\n"%(n,token)
        f=io.BytesIO()
        with zipfile.ZipFile(f,'w') as z:z.writestr('main.py',script);z.writestr('pkg/__init__.py','')
        data=f.getvalue();api('POST','/api/v1/projects/'+project+'/versions',raw=data,headers={'Content-Type':'application/zip','X-Archive-SHA256':clean_hexsha(data)})
        result=api('POST','/api/v1/spiderpro/tasks',{'name':'audit-cron','project_id':project,'env_id':env_id,'worker_id':external,'node_strategy':'SPECIFIC','command':'python -u main.py','trigger_kind':'CRON','cron_expr':'* * * * *','timeout_sec':90})
        sid=result.get('schedule_id');gate(bool(sid) and not result.get('dispatched_run'),'cron must not run manually')
        sched=lambda:api('GET','/api/v1/schedules/'+sid)
        def due():
            tt=sched().get('triggers',[])
            return next((x for x in tt if x.get('trigger_source')=='DUE' and x.get('run_id')),None)
        first=wait(due,'wall-clock cron (no tick/trigger requests)',170)
        rid=first['run_id'];gate(first.get('worker_id')==external,'wrong execution node');disable(sid)
        report['trigger_source']=first['trigger_source'];step('Cron fired via independent background scheduler; project assigned to external worker')
        headline='Live logs, cursor reconnect and exact final bytes'
        status=lambda:api('GET','/api/v1/runs/'+rid)
        live=wait(lambda:(lambda r:r if r.get('attempt_id') else None)(status()),'run attempt')
        attempt=live['attempt_id']; cursors={'STDOUT':-1,'STDERR':-1};chunks={s:bytearray() for s in cursors};seen={s:[] for s in cursors};flags={'running_seen':False,'resumed':False,'records_while_running':False}
        terminal={'SUCCEEDED','FAILED','TIMED_OUT','LOST','CANCELLED'}
        def page(stream,limit):
            prev=cursors[stream];q=urllib.parse.urlencode({'stream':stream,'attempt_id':attempt,'after':prev,'limit':limit});v=api('GET','/api/v1/runs/'+rid+'/logs?'+q)
            rows=v['records'];seq=[x['seq'] for x in rows];gate(seq==sorted(set(seq)) and (not seq or seq[0]>prev),'log cursor regressed/duplicated')
            for x in rows:
                b=base64.b64decode(x['data_base64'],validate=True);gate(clean_hexsha(b)==x['sha256'],'record checksum mismatch');chunks[stream].extend(b)
            cursors[stream]=v['next_after'];gate(cursors[stream]==(seq[-1] if seq else prev),'wrong next_after');seen[stream].extend(seq);return rows
        end=time.monotonic()+190
        while time.monotonic()<end:
            st=status(); state=st.get('state');flags['running_seen'] |= state=='RUNNING'
            fetched=page('STDOUT',2);page('STDERR',2)
            if state=='RUNNING' and fetched:
                flags['records_while_running']=True
                if not flags['resumed']:
                    # Discard actual HTTP connection pool; resume only from the last saved cursor.
                    client=urllib.request.build_opener(urllib.request.ProxyHandler({}),urllib.request.HTTPSHandler(context=ctx),urllib.request.HTTPCookieProcessor(jar));time.sleep(1.15);flags['resumed']=True
            if state in terminal:
                gate(state=='SUCCEEDED' and st.get('exit_code')==0,'run did not succeed: '+str(state));break
            time.sleep(.17)
        else: raise RuntimeError('run did not finish')
        for stream in cursors:
            for _ in range(400):
                if not page(stream,3): break
            else:raise RuntimeError('log tail failed to drain')
        stdout=chunks['STDOUT'].decode('utf-8');stderr=chunks['STDERR'].decode('utf-8');out=re.findall(r'^AUDIT_LINE_(\d{4})\|航班验收\r?$',stdout,re.M);err=re.findall(r'^ERR_LINE_(\d{4})\r?$',stderr,re.M)
        gate(list(map(int,out))==list(range(n)) and list(map(int,err))==list(range(0,n,5)),'lost, duplicated or unordered task output')
        gate(all(flags.values()),'no on-the-wire live/reconnect evidence '+str(flags));trigs=[x for x in sched()['triggers'] if x.get('scheduled_for')==first['scheduled_for'] and x.get('run_id')];gate(len(trigs)==1,'duplicate run for scheduled slot')
        report.update(stdout_lines=len(out),stderr_lines=len(err),stdout_records=len(seen['STDOUT']),stderr_records=len(seen['STDERR']),due_unique=True,**flags)
        if os.environ.get('SOURCE_MODE')=='candidate':
            headline='Settings clear, save and fresh HTTP reads'
            # Generated one-use fixtures only; no notification, credential retrieval or outbound AI request.
            ep='/api/v1/ai/settings'; cfg={'provider':'deepseek','model_name':'acceptance','base_url':'https://fixture.invalid/v1'}
            def configured():
                data=api('GET',ep)['providers']; records=data.values() if isinstance(data,dict) else data
                return next(x['configured'] for x in records if x['provider']=='deepseek')
            api('POST',ep,{**cfg,'api_key':uuid.uuid4().hex});gate(configured() is True,'synthetic key did not save')
            api('POST',ep,{**cfg,'action':'DELETE'});gate(not configured(),'key did not clear')
            api('POST',ep,{**cfg,'api_key':''});gate(not configured(),'deleted key resurrected on empty save')
            bot={'platform':'wecom','enabled':False,'app_id':'acceptance','model_provider':'deepseek'}
            api('POST','/api/v1/ai/bots',{**bot,'webhook_url':'https://example.invalid/test/'+uuid.uuid4().hex})
            api('POST','/api/v1/ai/bots',{**bot,'webhook_url':'__CLEAR__'});api('POST','/api/v1/ai/bots',{**bot,'webhook_url':''})
            after=next(x for x in api('GET',ep)['bots'] if x['platform']=='wecom');gate(not after['webhook_configured'] and not after['webhook_url'],'webhook resurrected')
            report['settings_fresh_reads']=True
            headline='Generated Docker worker one-command install and automatic dispatch'
            wid='audit-docker-'+did
            conf=api('POST','/api/v1/workers/join-tokens',{'worker_id':wid,'deploy_mode':'docker','os_family':'linux'})
            gate(conf.get('mtls_ready') is True and conf.get('docker_agent_bundled') is True,'docker bootstrap bundle incomplete')
            wdir=root/'docker-worker';wdir.mkdir(mode=0o700)
            with zipfile.ZipFile(io.BytesIO(base64.b64decode(conf.pop('docker_bundle_base64'),validate=True))) as z:
                gate(all(not k.startswith(('/', '\\')) and '..' not in Path(k).parts for k in z.namelist()),'unexpected Docker paths');z.extractall(wdir)
            del conf
            # Only a DNS mapping for the artificial CI hostname. All image, app, keys, entrypoints,
            # volumes and actual installation commands are unchanged from the generated package.
            service='spiderpro-worker-'+wid
            (wdir/'ci-network.yml').write_text('services:\n  '+service+':\n    extra_hosts:\n      - '+host+':host-gateway\n')
            dc=['compose','-p','accept-docker-'+did,'-f',str(wdir/'docker-compose.yml'),'-f',str(wdir/'ci-network.yml')]
            try:
                docker(*dc,'up','-d','--build',limit=520); env_d=wait(lambda:profile(wid),'Docker worker mTLS and executable runtime',120)
                cid=docker(*dc,'ps','-q',service).decode().strip();image=docker('inspect','--format','{{.Image}}',cid).decode().strip()
                docker('run','--rm','--entrypoint','python3',image,'-c',"from pathlib import Path;import re; p=Path('/app');assert not (p/'.env').exists() and not (p/'tls/worker-key.pem').exists();assert not re.search(rb'tpjoin_[a-zA-Z0-9_-]{20,}',(p/'worker_daemon.py').read_bytes())")
                manual=api('POST','/api/v1/spiderpro/tasks',{'name':'audit-docker-manual','project_id':project,'env_id':env_d,'worker_id':wid,'node_strategy':'SPECIFIC','command':'python -u main.py','trigger_kind':'IMMEDIATE','timeout_sec':90})
                new_id=manual['dispatched_run']['run_id']
                term=wait(lambda:(lambda x:x if x.get('state') in terminal else None)(api('GET','/api/v1/runs/'+new_id)),'Docker worker task',120)
                gate(term['state']=='SUCCEEDED' and term['worker_id']==wid and term['exit_code']==0,'Docker worker did not complete assigned task')
                report.update(docker_worker_image_without_bootstrap_secrets=True,docker_worker_task=True)
            finally:
                subprocess.run(['docker',*dc,'down','-v','--remove-orphans'],capture_output=True,timeout=90)
        msg='PASS '+json.dumps(report,sort_keys=True,separators=(',',':'))
        step(msg)
        print('::notice title=Independent acceptance passed::'+msg,flush=True)
    except Exception as e:
        print('::error title=Public install acceptance::stage='+headline+'; '+type(e).__name__+': '+str(e)[:450],flush=True)
        raise SystemExit(1)
    finally:
        # Fixed name on a fresh, single-use hosted runner, owned only by this job.
        subprocess.run(['docker','rm','-f',container],capture_output=True,timeout=30)
