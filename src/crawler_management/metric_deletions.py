"""Permanent, auditable removal of completed runs from the shared metric projection."""
from datetime import datetime
import hashlib
import hmac
import json
import re
from uuid import UUID, uuid4


def remove_metrics(service, actor, *, kind, keys, project_id=None, worker_id=None, allowed_projects=None,
                   expected_digest=None, expected_count=None, idempotency_key=None):
    from .projects import PROJECT_ID
    from .service import IDENTIFIER, WORKER, ManagementError

    def invalid():
        raise ManagementError('MANAGEMENT_METRIC_SELECTION_INVALID')
    if (not isinstance(actor, str) or not IDENTIFIER.fullmatch(actor) or kind not in {'run', 'project', 'worker', 'hour'}
            or not isinstance(keys, list) or not 1 <= len(keys) <= 100 or any(not isinstance(x, str) for x in keys)):
        invalid()
    keys = sorted(set(keys))
    if (project_id is not None and not PROJECT_ID.fullmatch(project_id)) or (worker_id is not None and not WORKER.fullmatch(worker_id)):
        invalid()
    if allowed_projects is not None and ((project_id and project_id not in allowed_projects)
            or (kind == 'project' and set(keys) - set(allowed_projects))):
        raise ManagementError('MANAGEMENT_FORBIDDEN', 403)
    try:
        for value in keys:
            if kind == 'run' and str(UUID(value)) != value: invalid()
            if kind == 'project' and not PROJECT_ID.fullmatch(value): invalid()
            if kind == 'worker' and not WORKER.fullmatch(value): invalid()
            if kind == 'hour':
                if not re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:00:00Z',value): invalid()
                datetime.fromisoformat(value.replace('Z','+00:00'))
    except (ValueError, TypeError):
        invalid()
    applying = idempotency_key is not None
    if applying and (not IDENTIFIER.fullmatch(idempotency_key) or type(expected_count) is not int or expected_count < 1
            or not isinstance(expected_digest, str) or not re.fullmatch('[0-9a-f]{64}', expected_digest)):
        invalid()
    scope = sorted(set(allowed_projects)) if allowed_projects is not None else None
    selection = dict(kind=kind, keys=keys, project_id=project_id, worker_id=worker_id, allowed_projects=scope)
    selection_json = json.dumps(selection, sort_keys=True, separators=(',',':'))
    binding = actor + '\n' + selection_json
    digest = lambda s: hashlib.sha256(s.encode()).hexdigest()
    base = ''' FROM crawler.runs r LEFT JOIN crawler.run_attempts a ON a.attempt_id=r.active_attempt_id
        WHERE r.finished_at IS NOT NULL AND split_part(r.project_version_id,'@',1)<>'sp-node-env-probe'
          AND NOT EXISTS(SELECT 1 FROM crawler.metric_deleted_runs d WHERE d.run_id=r.run_id)
          AND (%s::text[] IS NULL OR split_part(r.project_version_id,'@',1)=ANY(%s::text[]))
          AND (%s::text IS NULL OR split_part(r.project_version_id,'@',1)=%s)
          AND (%s::text IS NULL OR a.worker_id=%s) AND '''
    expressions = {'run':'r.run_id=ANY(%s::uuid[])', 'project':"split_part(r.project_version_id,'@',1)=ANY(%s::text[])",
                   'worker':"coalesce(a.worker_id,'unassigned')=ANY(%s::text[])",
                   'hour':"date_trunc('hour',r.created_at,'UTC')=ANY(%s::timestamptz[])"}
    params=(scope,scope,project_id,project_id,worker_id,worker_id,keys)
    # Materialize the exact UUIDs once in a SQL statement. No BETWEEN/date
    # tombstone can later swallow newly completed runs. An explicit safety cap
    # fails closed (never silently deletes a sample); narrow the scope if hit.
    with service.transaction() as cur:
        if applying:
            cur.execute("SELECT pg_advisory_xact_lock(48327048)")
            key_hash = digest(idempotency_key)
            req_hash = digest(binding + ':' + expected_digest + ':' + str(expected_count))
            cur.execute('''SELECT operation_id,request_sha256,member_count FROM crawler.metric_deletion_operations
                        WHERE actor_id=%s AND key_sha256=%s''',(actor,key_hash))
            prev=cur.fetchone()
            if prev:
                if prev['request_sha256']!=req_hash: raise ManagementError('MANAGEMENT_IDEMPOTENCY_CONFLICT',409)
                return {'operation_id':str(prev['operation_id']), 'deleted_count':prev['member_count'], 'replayed':True}
        if kind=='run' and scope is not None:
            cur.execute("SELECT run_id FROM crawler.runs WHERE run_id=ANY(%s::uuid[]) AND split_part(project_version_id,'@',1)<>ALL(%s::text[]) LIMIT 1",(keys,scope))
            if cur.fetchone(): raise ManagementError('MANAGEMENT_FORBIDDEN',403)
        cur.execute('SELECT r.run_id' +base+expressions[kind]+' ORDER BY r.run_id LIMIT 10001',params)
        members=[str(row['run_id']) for row in cur.fetchall()]
        if len(members)>10000: raise ManagementError('MANAGEMENT_METRIC_SELECTION_TOO_LARGE',413)
        cur.execute('SELECT signing_key FROM crawler.metric_preview_signing WHERE singleton')
        signer = cur.fetchone()
        if not signer: raise ManagementError('MANAGEMENT_METRIC_PREVIEW_UNAVAILABLE',503)
        stamp=hmac.new(bytes(signer['signing_key']), (binding+'\n'+'\n'.join(members)).encode(), hashlib.sha256).hexdigest()
        if not applying: return {'count':len(members),'snapshot_sha256':stamp,'scope':'completed_runs_only'}
        if not members or not hmac.compare_digest(stamp,expected_digest) or len(members)!=expected_count:
            raise ManagementError('MANAGEMENT_METRIC_SNAPSHOT_CHANGED',409)
        op=uuid4()
        cur.execute('''INSERT INTO crawler.metric_deletion_operations(operation_id,actor_id,key_sha256,request_sha256,selections,member_count)
                    VALUES(%s,%s,%s,%s,%s::jsonb,%s)''',(op,actor,key_hash,req_hash,selection_json,len(members)))
        cur.execute('INSERT INTO crawler.metric_deleted_runs(run_id,operation_id) SELECT unnest(%s::uuid[]),%s',(members,op))
        return {'operation_id':str(op),'deleted_count':len(members),'replayed':False}
