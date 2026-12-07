"""FastAPI operator API. Bearer verifiers only; no cookies/forwarded identity."""
from __future__ import annotations

from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime
import gzip
import hashlib
import hmac
import inspect
import logging
import re
import os
import threading
import time
from uuid import uuid4
import anyio
from typing import Literal

from fastapi import Depends, FastAPI, Header, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pathlib import Path
from pydantic import BaseModel, ConfigDict, Field
from starlette.exceptions import HTTPException
from starlette.concurrency import run_in_threadpool
from starlette.requests import ClientDisconnect

from .service import IDENTIFIER, ManagementError, ManagementService
from .service import TASKPYRO_ALLOWED_PATHS, SESSION_SHORT_SECONDS, SESSION_REMEMBER_SECONDS
from .projects import MAX_UPLOAD_BYTES, PROJECT_ID, SHA256

logger = logging.getLogger("crawler_management.api")


class BodyBounds:
    """Bound actual bytes, not just untrusted Content-Length; no multipart parser."""
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        headers = scope.get("headers", [])
        lengths = [v for k, v in headers if k.lower() == b"content-length"]
        upload = scope["method"] == "POST" and re.fullmatch(
            r"/api/v1/projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/versions", scope["path"])
        xl_json = scope["method"] == "POST" and re.fullmatch(
            r"/api/v1/(?:"
            r"projects/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/(?:versions/from-edits|debug-run)|"
            r"environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/admin"
            r")",
            scope["path"],
        )
        large_json = scope["method"] == "POST" and re.fullmatch(
            r"/api/v1/(?:"
            r"projects/git-sync|"
            r"environments/runtimes/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/(?:debug-code|provision|shell|packages|npm-packages)|"
            r"environments/distributed|"
            r"workers/[A-Za-z0-9._-]{1,128}/(?:probe-result|bootstrap-complete)|"
            r"templates/catalog|"
            r"workflows(?:/hooks/[A-Za-z0-9_-]{20,128})?|"
            r"metrics/deletions/(?:preview|confirm)|"
            r"ai/chat|"
            r"settings/env-vars|"
            r"users(?:/[A-Za-z0-9._-]{1,64}/update)?|"
            r"files|"
            r"(?:spiderpro|taskpyro)/(?:workflows/save|workflows/[A-Za-z0-9][A-Za-z0-9._-]{0,63}/run|tasks|entities)"
            r")",
            scope["path"],
        )
        cap = MAX_UPLOAD_BYTES if (upload or xl_json) else (2 * 1024 * 1024 if large_json else 4096)
        code, status = None, 400
        if any(k.lower() == b"transfer-encoding" for k, _ in headers) or len(lengths) > 1 or len(scope.get("query_string", b"")) > 2048:
            code = "MANAGEMENT_REQUEST_INVALID"
        elif lengths and not re.fullmatch(rb"[0-9]{1,10}", lengths[0]):
            code = "MANAGEMENT_REQUEST_INVALID"
        elif lengths and int(lengths[0]) > cap:
            code, status = "MANAGEMENT_REQUEST_TOO_LARGE", 413
        elif upload and not lengths:
            code, status = "MANAGEMENT_CONTENT_LENGTH_REQUIRED", 411

        path = scope.get("path", "")
        csp = (b"default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self';"
               b" connect-src 'self'; frame-ancestors 'none'"
        ) if path == "/spiderpro" or path.startswith("/spiderpro/") else \
            b"default-src 'none'; frame-ancestors 'none'"

        accept_gzip = any(
            k.lower() == b"accept-encoding" and b"gzip" in v.lower()
            for k, v in scope.get("headers", [])
        )
        pending_start = None
        can_gzip_json = False

        async def secure_send(message):
            nonlocal pending_start, can_gzip_json
            if message["type"] == "http.response.start":
                hdrs = list(message.get("headers") or [])
                hdrs.extend([
                    (b"cache-control", b"no-store"), (b"x-content-type-options", b"nosniff"),
                    (b"content-security-policy", csp)])
                message = {**message, "headers": hdrs}
                if accept_gzip and message.get("status") == 200:
                    has_enc = any(k.lower() == b"content-encoding" for k, _ in hdrs)
                    ct = next((v.lower() for k, v in hdrs if k.lower() == b"content-type"), b"")
                    if not has_enc and ct.startswith(b"application/json"):
                        pending_start = message
                        can_gzip_json = True
                        return
                await send(message)
                return
            if message["type"] == "http.response.body" and pending_start is not None:
                start_msg = pending_start
                pending_start = None
                body_bytes = message.get("body", b"")
                more = bool(message.get("more_body", False))
                if can_gzip_json and not more and len(body_bytes) >= 1024:
                    gz = gzip.compress(body_bytes, compresslevel=5)
                    if len(gz) < len(body_bytes):
                        new_hdrs = [
                            (k, v) for k, v in start_msg["headers"]
                            if k.lower() not in (b"content-length", b"vary")
                        ]
                        new_hdrs.extend([
                            (b"content-encoding", b"gzip"),
                            (b"vary", b"Accept-Encoding"),
                            (b"content-length", str(len(gz)).encode("ascii")),
                        ])
                        await send({**start_msg, "headers": new_hdrs})
                        await send({**message, "body": gz})
                        return
                await send(start_msg)
                await send(message)
                return
            await send(message)

        if code:
            return await JSONResponse({"code": code}, status_code=status)(scope, receive, secure_send)
        if not upload:
            # Only small JSON/control bodies are buffered. Exact EOF/length is
            # checked before routing can perform a side effect.
            body = bytearray()
            try:
                with anyio.fail_after(60 if xl_json else 15):
                    while True:
                        message = await receive()
                        if message["type"] == "http.disconnect":
                            return
                        body.extend(message.get("body", b""))
                        if len(body) > cap:
                            return await JSONResponse({"code": "MANAGEMENT_REQUEST_TOO_LARGE"}, status_code=413)(scope, receive, secure_send)
                        if not message.get("more_body", False):
                            break
            except TimeoutError:
                return await JSONResponse({"code": "MANAGEMENT_UPLOAD_TIMEOUT"}, status_code=408)(scope, receive, secure_send)
            if lengths and len(body) != int(lengths[0]):
                return await JSONResponse({"code": "MANAGEMENT_CONTENT_LENGTH_MISMATCH"}, status_code=400)(scope, receive, secure_send)
            sent = False
            original_receive = receive
            async def buffered_receive():
                nonlocal sent
                if sent:
                    return await original_receive()
                sent = True
                return {"type": "http.request", "body": bytes(body), "more_body": False}
            receive = buffered_receive
        await self.app(scope, receive, secure_send)


class RunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    template_id: str
    worker_id: str
    node_strategy: Literal[
        "", "PINNED", "SPECIFIC", "AUTO", "ROUND_ROBIN", "LEAST_LOADED", "LINUX_POOL", "WINDOWS_POOL", "MASTER"
    ] | None = None


class DeploymentRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    ttl_seconds: int = Field(default=3600, ge=60, le=86400)


class DeploymentReceiptRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    archive_sha256: str
    manifest_sha256: str


class ScheduleCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    schedule_id: str
    template_id: str
    worker_id: str
    trigger_kind: Literal["ONCE", "INTERVAL", "CRON"]
    cron_expr: str | None = None
    interval_seconds: int | None = None
    once_at: str | None = None
    timezone: str = "Asia/Shanghai"
    overlap_policy: Literal["SKIP", "ALLOW"] = "SKIP"
    max_retries: int = Field(default=0, ge=0, le=10)
    enabled: bool = True


class ScheduleStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class ScheduleTriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    source: Literal["MANUAL", "DUE"] = "MANUAL"


class BrowserProfileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    browser_id: str
    worker_id: str
    platform: Literal["linux", "windows"]
    kind: Literal["chrome", "chromium", "cloakbrowser", "custom"]
    protocol: Literal["cdp", "webdriver", "custom"]
    binary_path: str
    version: str
    driver_path: str | None = None
    driver_version: str | None = None
    headful: bool = False
    labels: list[str] = Field(default_factory=list)


class RuntimePythonSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: str
    path: str
    requirements_hash: str | None = None


class RuntimeNodeSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: str
    path: str
    lock_hash: str | None = None


class RuntimeProfileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    profile_id: str
    worker_id: str
    os: Literal["linux", "windows"]
    arch: Literal["amd64", "arm64"] = "amd64"
    python: RuntimePythonSpec | None = None
    node: RuntimeNodeSpec | None = None
    browser_profiles: list[str] = Field(default_factory=list)
    max_concurrency: int = Field(default=4, ge=1, le=100)
    labels: list[str] = Field(default_factory=list)
    enabled: bool = True


class RuntimeStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class RuntimeProbeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    template_id: str | None = None


class AlertRuleCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    rule_id: str
    name: str
    condition_kind: Literal["RUN_FAILED", "RUN_TIMED_OUT", "RUN_NO_DATA", "WORKER_OFFLINE", "LEASED_BACKLOG", "RUN_HIGH_TECH_FAIL_RATE"]
    threshold: int = Field(default=1, ge=1, le=10000)
    window_minutes: int = Field(default=60, ge=1, le=10080)
    severity: Literal["INFO", "WARNING", "CRITICAL"] = "WARNING"
    worker_id: str | None = None
    project_id: str | None = None
    enabled: bool = True


class AlertRuleStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class AlertEvaluateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class AlertAckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    note: str


class AccessPolicyCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    policy_id: str
    subject_actor_id: str
    subject_role: Literal["viewer", "operator", "admin"]
    resource_kind: Literal["project", "worker", "runtime", "schedule", "file_namespace"]
    resource_id: str = "*"
    permission: Literal["read", "execute", "deploy", "manage"]
    effect: Literal["ALLOW", "DENY"] = "ALLOW"
    enabled: bool = True


class AccessPolicyStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class AccessCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    subject_actor_id: str
    subject_role: Literal["viewer", "operator", "admin"]
    resource_kind: Literal["project", "worker", "runtime", "schedule", "file_namespace"]
    resource_id: str
    permission: Literal["read", "execute", "deploy", "manage"]


class ManagedFileCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    namespace: Literal["PROJECT_DATA", "RUN_OUTPUT"] = "PROJECT_DATA"
    project_id: str
    relative_path: str
    content_text: str
    content_type: Literal["text/plain", "application/json", "text/csv"] = "text/plain"
    retention_days: int = Field(default=30, ge=1, le=365)
    run_id: str | None = None


class ManagedFileArchiveRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    retention_days: int = Field(default=30, ge=1, le=365)


class ManagedFileStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    archived: bool


class NotificationChannelCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    channel_id: str
    name: str
    channel_kind: Literal["WEBHOOK", "WECOM", "DINGTALK", "FEISHU", "SMTP"]
    target_ref: str
    secret_ref: str
    message_template: str = "[{severity}] {rule_id}: {summary}"
    max_retries: int = Field(default=2, ge=0, le=5)
    enabled: bool = True


class NotificationChannelStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool


class NotificationDispatchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    alert_id: str | None = None


class SystemCheckpointCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    checkpoint_id: str
    checkpoint_kind: Literal["BACKUP_MANIFEST", "RECOVERY_DRILL", "CAPACITY_AUDIT"] = "BACKUP_MANIFEST"
    rollback_ref: str
    retention_days: int = Field(default=30, ge=1, le=365)


class AgentReleaseCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    release_id: str
    component: Literal["worker-agent", "interactive-runner", "management-https", "gateway-daemon", "edge-router"]
    os: Literal["linux", "windows"]
    worker_id: str | None = None
    version: str
    binary_sha256: str
    rollback_ref: str
    stage: Literal["ACTIVE", "STAGED", "ROLLED_BACK"] = "ACTIVE"


class AgentReleaseStageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    stage: Literal["ACTIVE", "STAGED", "ROLLED_BACK"]
    note: str


class TemplateCatalogCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    template_id: str
    project_version_id: str
    runtime_profile_id: str
    script_path: str
    workdir: str = "."
    timeout_sec: int = Field(default=120, ge=10, le=86400)
    env_vars: dict[str, str] | None = None
    headed: bool = False
    enabled: bool = True


class TemplateCatalogStateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool
    note: str


class DueScheduleSweepRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    limit: int = Field(default=20, ge=1, le=50)


class ExpiredRunsReconcileRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    min_expired_seconds: int = Field(default=300, ge=60, le=86400)
    limit: int = Field(default=50, ge=1, le=100)


class WorkerStateUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    status: Literal["ACTIVE", "DISABLED"]
    note: str


class ProjectPointerUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    pointer_tag: Literal["production", "staging", "canary"] = "production"
    project_version_id: str
    note: str


class WorkflowStepSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    step_name: str
    template_id: str
    worker_id: str
    run_when: Literal["ON_SUCCESS", "ON_FAILED", "ON_PARTIAL_TECH_FAIL", "ALWAYS"] = "ON_SUCCESS"


class WorkflowCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    workflow_id: str
    name: str
    steps: list[WorkflowStepSpec]
    enabled: bool = True


class WorkflowTriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    workflow_run_id: str | None = None
    source: Literal["MANUAL", "WEBHOOK", "STEP_ADVANCE"] = "MANUAL"


class AutomationTickRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    due_limit: int = Field(default=20, ge=1, le=50)
    expired_min_seconds: int = Field(default=300, ge=60, le=86400)


class ProjectFileEditSpec(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    path: str
    content_text: str


class ProjectOnlineEditRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    base_archive_sha256: str | None = None
    edits: list[ProjectFileEditSpec] = Field(default_factory=list)
    deleted_paths: list[str] = Field(default_factory=list)
    note: str
    auto_deploy: bool = True


class ManagedFilesPurgeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    project_id: str | None = None
    include_due_within_days: int = Field(default=0, ge=0, le=365)


class AuditExportRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    limit: int = Field(default=100, ge=1, le=200)
    module: str | None = None
    q: str | None = None


class RuntimeProvisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    provision_kind: Literal["VENV_SYNC", "NPM_CI", "DRIVER_VERIFY"] = "VENV_SYNC"
    lock_spec: str
    template_id: str | None = None


class CredentialRotateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    subject_actor_id: str
    subject_role: Literal["viewer", "operator"] = "viewer"
    tenant_scope: str = "default"
    verifier_sha256: str
    ttl_days: int = Field(default=90, ge=1, le=365)
    note: str


class NotificationRetryProcessRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    delivery_id: str | None = None
    simulate_transient_failures: int = Field(default=1, ge=0, le=5)
    limit: int = Field(default=10, ge=1, le=50)


class WorkerDiskReportRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    os: Literal["linux", "windows"] | None = None
    disks: list[str] | None = None


class RuntimeInstallOptionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    os: Literal["linux", "windows"] | None = None
    source_mode: Literal["MANUAL_SOURCE", "MASTER_STAGE"] = "MANUAL_SOURCE"
    source_ref: str
    install_root: str | None = None


class RuntimeEnvLifecycleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action_kind: Literal["CREATE_VERIFY", "CLEANUP_REMOVE"] = "CREATE_VERIFY"
    env_name: str
    template_id: str | None = None


class UnattendedPatrolConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool = True
    interval_seconds: int = Field(default=30, ge=10, le=3600)
    advance_workflows: bool = True
    evaluate_alerts: bool = True
    purge_expired_files: bool = True
    note: str


class UnattendedPatrolExecuteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    trigger_mode: Literal["DAEMON_AUTO", "MANUAL_PATROL"] = "DAEMON_AUTO"
    due_limit: int = Field(default=20, ge=1, le=50)
    expired_min_seconds: int = Field(default=300, ge=60, le=86400)


class WorkerOnboardRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    os: Literal["linux", "windows"] = "linux"
    arch: Literal["amd64", "arm64"] = "amd64"
    host_label: str
    install_dir: str
    certificate_sha256: str
    validity_days: int = Field(default=90, ge=1, le=825)


class WorkerTelemetryReportRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    os: Literal["linux", "windows"] | None = None
    cpu_percent: float | int = Field(ge=0, le=100)
    mem_used_mb: int = Field(ge=0, le=1048576)
    mem_total_mb: int = Field(ge=1, le=1048576)
    disk_used_gb: float | int = Field(ge=0, le=1048576)
    disk_total_gb: float | int = Field(gt=0, le=1048576)
    net_rx_kbps: float | int = Field(default=0.0, ge=0, le=100000000)
    net_tx_kbps: float | int = Field(default=0.0, ge=0, le=100000000)
    run_id: str | None = None


class DeploymentRenewActiveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    ttl_seconds: int = Field(default=86400, ge=60, le=86400)
    min_remaining_seconds: int = Field(default=21600, ge=60, le=86400)


class WorkerJournalMaintenanceRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    note: str = Field(default="manual-journal-maintenance", min_length=1, max_length=120)


class WorkerConnectivityProbeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    worker_host: str
    probe_port: int = Field(default=22, ge=1, le=65535)
    os: Literal["linux", "windows"] = "linux"


class WorkerBootstrapPackageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    os: Literal["linux", "windows"] = "linux"
    arch: Literal["amd64", "arm64"] = "amd64"
    worker_host: str
    probe_port: int = Field(default=22, ge=1, le=65535)
    install_dir: str = ""
    validity_days: int = Field(default=90, ge=1, le=825)
    certificate_sha256: str | None = None


class WorkerBootstrapCompleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    onboarding_id: str
    certificate_sha256: str
    os: Literal["linux", "windows"] = "linux"
    worker_hostname: str = ""
    service_state: str = "ready"
    initialized_dirs: list[str] | None = None
    config_files: list[str] | None = None
    cpu_percent: float | int = Field(ge=0, le=100)
    mem_used_mb: int = Field(ge=0, le=1048576)
    mem_total_mb: int = Field(ge=1, le=1048576)
    disk_used_gb: float | int = Field(ge=0, le=1048576)
    disk_total_gb: float | int = Field(gt=0, le=1048576)
    net_rx_kbps: float | int = Field(default=0.0, ge=0, le=100000000)
    net_tx_kbps: float | int = Field(default=0.0, ge=0, le=100000000)


class TaskPyroUserCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    username: str
    name: str
    password: str
    role: Literal["admin", "user", "readonly"] = "user"
    allowed_paths: list[str] | None = None
    allowed_projects: list[str] | None = None
    allowed_environments: list[str] | None = None


class TaskPyroUserUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    name: str
    password: str | None = None
    role: Literal["admin", "user", "readonly"] = "user"
    allowed_paths: list[str] | None = None
    allowed_projects: list[str] | None = None
    allowed_environments: list[str] | None = None


class TaskPyroUserDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class TaskPyroUserLoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    username: str
    password: str
    # Browsers send cookie_only; legacy API consumers may still request their short-lived bearer.
    cookie_only: bool = False
    remember_me: bool = False


class TaskPyroChangePasswordRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    current_password: str
    new_password: str


class TaskPyroLogoutRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class GlobalEnvVarUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    name: str
    value: str
    is_secret: bool = False
    description: str = ""


class GlobalEnvVarDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class RuntimePackageInstallRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    package_spec: str


class RuntimePackageDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class BridgeResumeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class RuntimeNpmPackageDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    package_name: str


class MirrorUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    ecosystem: Literal["pypi", "npm"]
    key: str
    url: str
    description: str = ""
    is_default: bool = True


class MirrorDeleteRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    ecosystem: Literal["pypi", "npm"]
    key: str


class DistributedEnvCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    env_name: str
    worker_ids: list[str]
    python_enabled: bool = True
    python_version: str = "3.11"
    python_path: str = ""
    pip_packages_spec: str = ""
    node_enabled: bool = False
    node_version: str = "20.11"
    node_path: str = ""
    npm_packages_spec: str = ""
    collaborator_usernames: list[str] = Field(default_factory=list)


class DistributedEnvSyncRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    target_worker_ids: list[str]


class NodeEnvDiscoverRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str = ""
    force_rescan: bool = False


class NodeScheduleCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool
    interval_hours: float | int
    target_worker_id: str | None = None


class WorkerJoinTokenIssueRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    worker_id: str
    deploy_mode: Literal["docker", "windows_exe", "linux_bin"] = "docker"
    os_family: Literal["linux", "windows"] = "linux"
    host_hint: str = ""
    description: str = ""
    ttl_hours: int = Field(default=8760, ge=1, le=87600)


class WorkerTokenJoinRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    join_token: str
    onboarding_id: str
    certificate_sha256: str
    os: Literal["linux", "windows"]
    arch: Literal["amd64", "arm64"] = "amd64"
    worker_hostname: str
    python_version: str = ""
    python_path: str = ""
    node_version: str = ""
    node_path: str = ""
    install_dir: str = ""
    envs_dir: str = ""
    projects_dir: str = ""
    cpu_percent: float | int = 5.0
    mem_used_mb: int = 1024
    mem_total_mb: int = 8192
    disk_used_gb: float | int = 10.0
    disk_total_gb: float | int = 100.0


class WorkerPollRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    join_token: str


class WorkerProbeResultRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    join_token: str
    request_id: str
    result: dict


class EnvShellExecRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    command: str
    workdir: str = ""
    timeout_sec: int = Field(default=120, ge=5, le=600)


class EnvAdminActionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["UPDATE", "DELETE", "OFFLINE_PKG"]
    display_note: str = ""
    http_proxy: str = ""
    offline_filename: str = ""
    offline_content_b64: str = ""


class MirrorSpeedTestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    ecosystem: Literal["pypi", "npm"] = "pypi"


class GitProjectUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    project_id: str
    source_kind: Literal["zip", "git"] = "git"
    repo_url: str = ""
    branch: str = "main"
    workdir: str = "/"
    description: str = ""
    tags: list[str] = Field(default_factory=list)
    auto_pull_enabled: bool = False
    pull_interval_minutes: int = 60
    auth_username: str = ""
    auth_secret: str = ""
    auto_deploy: bool = True


class EmptyMutationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class PythonVersionAddRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: str
    worker_id: str = ""
    executable_path: str = ""
    is_default: bool = True


class WorkflowWebhookManageRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["ROTATE", "DISABLE"] = "ROTATE"


class WorkflowWebhookPublicTriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=False)
    trace_id: str = "ext-001"
    node_inputs: dict[str, object] = Field(default_factory=dict)


class LogCleanupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    retention_days: int = Field(default=7, ge=0, le=3650)
    auto_clean_enabled: bool = True
    target_task: str = Field(default="", max_length=128)


class MetricSelection(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    kind: Literal["run", "project", "worker", "hour"]
    keys: list[str] = Field(min_length=1, max_length=100)
    project_id: str | None = Field(default=None, max_length=64)
    worker_id: str | None = Field(default=None, max_length=128)


class MetricDeletion(MetricSelection):
    expected_digest: str = Field(pattern="^[0-9a-f]{64}$")
    expected_count: int = Field(ge=1, le=10000)


class AIProviderConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    provider: Literal["deepseek", "custom"]
    model_name: str = "deepseek-chat"
    base_url: str = "https://api.deepseek.com"
    api_key: str = ""
    thinking_mode: bool = False
    action: Literal["UPSERT", "DELETE"] = "UPSERT"


class BotPlatformConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    platform: Literal["feishu", "dingtalk", "wecom"]
    enabled: bool = False
    app_id: str = ""
    app_secret: str = ""
    webhook_url: str = ""
    model_provider: Literal["deepseek", "custom"] = "deepseek"


class AIChatSendRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    session_id: str = "default"
    prompt: str
    provider: Literal["deepseek", "custom"] = "deepseek"
    thinking_mode: bool = False


class AIModelsFetchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    provider: Literal["deepseek", "custom"] = "custom"
    base_url: str = ""
    api_key: str = ""


class SmtpEmailConfigRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    enabled: bool = False
    smtp_host: str = ""
    smtp_port: int = 465
    smtp_user: str = ""
    smtp_password: str = ""
    clear_password: bool = False
    from_email: str = ""
    to_emails: str = ""
    use_tls: bool = True


class SmtpEmailTestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    smtp_host: str = ""
    smtp_port: int = Field(default=0, ge=0, le=65535)
    smtp_user: str = ""
    smtp_password: str = ""
    clear_password: bool = False
    from_email: str = ""
    to_emails: str = ""
    use_tls: bool | None = None


class TaskPyroEntityLifecycleRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    entity_type: Literal["task", "workflow", "project", "node", "pyver", "notification_config"]
    entity_id: str
    action: Literal["UPSERT", "PUBLISH", "UNPUBLISH", "SET_DEFAULT", "DELETE"]
    payload: dict[str, object] = Field(default_factory=dict)


class TaskPyroTaskUpsertRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    name: str
    description: str = ""
    command: str = "python main.py"
    backfill_command: str = ""
    trigger_kind: Literal["INTERVAL", "CRON", "ONCE", "IMMEDIATE"] = "INTERVAL"
    interval_value: int = 30
    interval_unit: Literal["秒", "分", "小时", "天"] = "分"
    cron_expr: str = "0 * * * *"
    once_at: str = ""
    first_start_at: str = ""
    worker_id: str
    node_strategy: str = ""
    project_id: str
    env_id: str
    max_concurrency: int = Field(default=1, ge=1, le=5)
    timeout_sec: int = Field(default=900, ge=10, le=86400)
    tags: list[str] = Field(default_factory=list)
    headed: bool = False
    is_edit: bool = False


class SystemUpdateCheckRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    github_repo: str = ""


class ProjectDebugFileItem(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    path: str
    content_text: str = ""


class ProjectDebugRunRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version_sha256: str = ""
    entry_command: str = "python main.py"
    workdir: str = "/"
    runtime_profile_id: str = ""
    worker_id: str = ""
    files: list[ProjectDebugFileItem] = Field(default_factory=list)
    deleted_paths: list[str] = Field(default_factory=list)
    env_overrides: dict[str, str] = Field(default_factory=dict)
    timeout_sec: int = Field(default=25, ge=1, le=60)


class RuntimeDebugCodeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    filename: str = "debug_main.py"
    code_text: str = ""
    args_text: str = ""
    env_overrides: dict[str, str] = Field(default_factory=dict)
    timeout_sec: int = Field(default=25, ge=1, le=60)


class TaskPyroWorkflowSaveRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    workflow_id: str = ""
    name: str
    description: str = ""
    exec_mode: Literal["SEQ", "PARALLEL"] = "SEQ"
    cron_expr: str = ""
    published: bool = True
    canvas_nodes: list[dict[str, object]] = Field(default_factory=list)
    canvas_edges: list[dict[str, str]] = Field(default_factory=list)


class TaskPyroWorkflowRunInputsRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    node_inputs: dict[str, dict[str, object]] = Field(default_factory=dict)
    trigger_source: str = "MANUAL"


class TaskPyroAlertActionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    action: Literal["TEST", "CLEAR", "SAVE_POLICY"] = "TEST"
    enabled: bool = False
    notify_on_failure: bool = True
    notify_on_stopped: bool = True
    notify_on_node_offline: bool = True
    notify_on_success: bool = False
    notify_on_rule_firing: bool = True
    suppress_high_health_failures: bool = True
    failure_health_threshold_pct: float | int = Field(default=95.0, ge=0.0, le=100.0)
    rule_cooldown_minutes: int = Field(default=30, ge=1, le=1440)


@dataclass(frozen=True)
class Credential:
    actor_id: str
    role: str
    token_sha256: str = field(repr=False)
    tp_role: str = ""
    display_name: str = ""
    allowed_paths: tuple[str, ...] = ()
    allowed_projects: tuple[str, ...] = ()
    allowed_environments: tuple[str, ...] = ()

    def __post_init__(self):
        if (not IDENTIFIER.fullmatch(self.actor_id) or self.role not in {"viewer", "operator"}
                or not re.fullmatch("[0-9a-f]{64}", self.token_sha256)):
            raise ManagementError("MANAGEMENT_AUTH_CONFIG_INVALID")


def create_app(service, credentials: tuple[Credential, ...], *, worker_authenticator=None,
               worker_artifact_authorizer=None, deployments=None,
               enable_background_patrol: bool = False,
               patrol_initial_delay: float = 5.0) -> FastAPI:
    if not 1 <= len(credentials) <= 64 or len({c.token_sha256 for c in credentials}) != len(credentials):
        raise ManagementError("MANAGEMENT_AUTH_CONFIG_INVALID")

    patrol_lock = threading.Lock()
    patrol_state: dict = {"stop_event": None, "thread": None}

    def _start_background_patrol(initial_delay: float | None = None):
        ensure_admin = getattr(service, "ensure_default_admin_user", None)
        if callable(ensure_admin):
            try:
                ensure_admin()
            except Exception:
                logger.warning("DEFAULT_ADMIN_BOOTSTRAP_FAILED", exc_info=True)
        if not hasattr(service, "execute_unattended_patrol"):
            return
        warm_dist = getattr(service, "list_distributed_environments", None)
        warm_metrics = getattr(service, "warm_recent_runs_telemetry", None)
        with patrol_lock:
            existing = patrol_state["thread"]
            if existing is not None and existing.is_alive():
                return
            stop_ev = threading.Event()
            delay = patrol_initial_delay if initial_delay is None else initial_delay
            if callable(warm_metrics):
                def _warm_metrics_bg():
                    if stop_ev.wait(2.0):
                        return
                    try:
                        warm_metrics(limit=100, batch_size=5, stop_event=stop_ev)
                    except Exception:
                        pass
                threading.Thread(target=_warm_metrics_bg, name="sp-metrics-warm", daemon=True).start()
            if callable(warm_dist):
                def _warm_dist_bg():
                    if stop_ev.wait(5.0):
                        return
                    try:
                        warm_dist()
                    except Exception:
                        pass
                threading.Thread(target=_warm_dist_bg, name="sp-dist-warm", daemon=True).start()

            def _patrol_worker():
                if delay > 0 and stop_ev.wait(delay):
                    return
                last_patrol = None
                while not stop_ev.is_set():
                    interval = 30
                    enabled = True
                    try:
                        state = service.get_unattended_patrol(limit=1)
                        cfg = (state or {}).get("config") or {}
                        interval = max(10, min(3600, int(cfg.get("interval_seconds") or 30)))
                        enabled = bool(cfg.get("enabled", True))
                    except Exception:
                        logger.warning("PATROL_CONFIG_READ_FAILED", exc_info=True)
                    if not stop_ev.is_set():
                        now_mono = time.monotonic()
                        if enabled and (last_patrol is None or now_mono - last_patrol >= interval):
                            bucket = int(time.time() // interval)
                            last_patrol = now_mono
                            try:
                                service.execute_unattended_patrol(
                                    "patrol-daemon",
                                    f"bg-patrol-{bucket}",
                                    trigger_mode="DAEMON_AUTO",
                                )
                            except Exception:
                                logger.warning("PATROL_DAEMON_TICK_FAILED", exc_info=True)
                        else:
                            # Alert/patrol policy may be paused or hourly. Neither
                            # should delay cron dispatch for the intervening hour.
                            bucket = int(time.time() // 10)
                            try:
                                service.run_automation_tick(
                                    "patrol-daemon",
                                    f"bg-core-tick-{bucket}",
                                    audit_when_empty=False,
                                )
                            except Exception:
                                logger.warning("CORE_AUTOMATION_TICK_FAILED", exc_info=True)
                    if stop_ev.wait(10):
                        break

            th = threading.Thread(
                target=_patrol_worker,
                name="spiderpro-unattended-patrol",
                daemon=True,
            )
            patrol_state["stop_event"] = stop_ev
            patrol_state["thread"] = th
            th.start()

    def _stop_background_patrol():
        with patrol_lock:
            stop_ev = patrol_state["stop_event"]
            th = patrol_state["thread"]
            patrol_state["stop_event"] = None
            patrol_state["thread"] = None
        if stop_ev is not None:
            stop_ev.set()
        if th is not None and th.is_alive():
            th.join(timeout=3.0)

    @asynccontextmanager
    async def _lifespan(_app: FastAPI):
        if enable_background_patrol:
            _start_background_patrol()
        try:
            yield
        finally:
            _stop_background_patrol()

    app = FastAPI(title="Crawler Management", docs_url=None, redoc_url=None, openapi_url=None, lifespan=_lifespan)
    app.state.start_background_patrol = _start_background_patrol
    app.state.stop_background_patrol = _stop_background_patrol

    app.add_middleware(BodyBounds)
    deployment_ledger = deployments if deployments is not None else getattr(service, "deployments", None)

    async def worker_identity(request):
        # The adapter must obtain this principal from a verified TLS peer,
        # never from a client-supplied identity/forwarded header.
        if worker_authenticator is None:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_DISABLED", 503)
        if "authorization" in request.headers:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_REQUEST_INVALID", 400)
        try:
            identity = worker_authenticator(request)
            if inspect.isawaitable(identity):
                identity = await identity
        except ManagementError:
            raise
        except Exception:
            raise ManagementError("MANAGEMENT_WORKER_UNAUTHENTICATED", 401) from None
        return identity

    def ledger_required():
        if deployment_ledger is None:
            raise ManagementError("MANAGEMENT_DEPLOYMENTS_DISABLED", 503)
        return deployment_ledger

    def principal(request: Request) -> Credential:
        values = request.headers.getlist("authorization")
        token = values[0][7:] if len(values) == 1 and values[0].startswith("Bearer ") else ""
        if not token and not values:
            cookie_tok = request.cookies.get("tp_session", "")
            if cookie_tok == "logged_out":
                raise ManagementError("MANAGEMENT_UNAUTHENTICATED", 401)
            if re.fullmatch(r"tpsess_[A-Za-z0-9_-]{32,128}", cookie_tok):
                token = cookie_tok
        if not re.fullmatch(r"[A-Za-z0-9_-]{32,256}", token):
            raise ManagementError("MANAGEMENT_UNAUTHENTICATED", 401)
        candidate = hashlib.sha256(token.encode()).hexdigest()
        matches = [c for c in credentials if hmac.compare_digest(candidate, c.token_sha256)]
        if len(matches) == 1:
            c = matches[0]
            eff_tp = c.tp_role or ("admin" if c.role == "operator" else "readonly")
            return Credential(
                actor_id=c.actor_id,
                role=c.role,
                token_sha256=c.token_sha256,
                tp_role=eff_tp,
                display_name=c.display_name or c.actor_id,
                allowed_paths=c.allowed_paths or tuple(TASKPYRO_ALLOWED_PATHS),
                allowed_projects=c.allowed_projects or ("*",),
                allowed_environments=c.allowed_environments or ("*",),
            )
        auth_fn = getattr(service, "authenticate_session_token", None)
        session_user = auth_fn(candidate) if callable(auth_fn) else None
        if not session_user:
            raise ManagementError("MANAGEMENT_UNAUTHENTICATED", 401)
        u_role = session_user["role"]
        mapped_role = "viewer" if u_role == "readonly" else "operator"
        allowed_p = tuple(session_user.get("allowed_paths") or ())
        # Enforce page-level RBAC on mutating requests and sensitive GETs for non-admin DB users
        self_service_paths = {"/api/v1/me", "/api/v1/users/logout", "/api/v1/users/me/password"}
        if u_role != "admin" and "*" not in allowed_p and request.url.path not in self_service_paths:
            req_path = request.url.path
            if request.method != "GET":
                route_gate = (
                    ("/api/v1/workers/schedule-check", ("/distribution", "/alerts")),
                    ("/api/v1/ai/bots", ("/alerts", "/chat", "/settings")),
                    ("/api/v1/ai/settings", ("/settings",)),
                    ("/api/v1/ai/models", ("/chat", "/settings")),
                    ("/api/v1/settings/email", ("/alerts", "/settings")),
                    ("/api/v1/settings/env-vars", ("/settings", "/settings/env-vars")),
                    ("/api/v1/users", ("/users",)),
                    ("/api/v1/access", ("/users",)),
                    ("/api/v1/projects", ("/projects",)),
                    ("/api/v1/deployments", ("/projects",)),
                    ("/api/v1/runs", ("/tasks",)),
                    ("/api/v1/schedules", ("/tasks", "/workflows")),
                    ("/api/v1/workflows", ("/tasks", "/workflows")),
                    ("/api/v1/environments", ("/environments",)),
                    ("/api/v1/templates", ("/environments", "/tasks", "/python-versions")),
                    ("/api/v1/workers", ("/distribution",)),
                    ("/api/v1/files", ("/settings", "/settings/persistent-files")),
                    ("/api/v1/alerts", ("/alerts",)),
                    ("/api/v1/notifications", ("/alerts", "/settings")),
                    ("/api/v1/spiderpro/tasks", ("/tasks",)),
                    ("/api/v1/spiderpro/workflows", ("/tasks", "/workflows")),
                    ("/api/v1/spiderpro/alerts", ("/alerts",)),
                    ("/api/v1/taskpyro/tasks", ("/tasks",)),
                    ("/api/v1/taskpyro/workflows", ("/tasks", "/workflows")),
                    ("/api/v1/taskpyro/alerts", ("/alerts",)),
                    ("/api/v1/ai", ("/", "/chat", "/settings")),
                    ("/api/v1/logs", ("/settings", "/tasks", "/logs")),
                    ("/api/v1/settings", ("/settings",)),
                    ("/api/v1/audit", ("/users", "/audit")),
                )
                for prefix, tp_paths in route_gate:
                    if req_path.startswith(prefix):
                        if not any(tp in allowed_p for tp in tp_paths):
                            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                        break
            else:
                sensitive_get_gate = (
                    ("/api/v1/workers/schedule-check", ("/distribution", "/alerts")),
                    ("/api/v1/settings/env-vars", ("/settings", "/settings/env-vars")),
                    ("/api/v1/settings/email", ("/alerts", "/settings")),
                    ("/api/v1/settings", ("/settings",)),
                    ("/api/v1/users", ("/users",)),
                    ("/api/v1/access", ("/users",)),
                    ("/api/v1/audit", ("/users", "/audit")),
                    ("/api/v1/ai/settings", ("/", "/alerts", "/chat", "/settings")),
                    ("/api/v1/ai", ("/", "/chat", "/settings")),
                    ("/api/v1/notifications", ("/alerts", "/settings")),
                    ("/api/v1/alerts", ("/alerts",)),
                    ("/api/v1/spiderpro/alerts", ("/alerts",)),
                    ("/api/v1/taskpyro/alerts", ("/alerts",)),
                    ("/api/v1/files", ("/settings", "/settings/persistent-files")),
                    ("/api/v1/logs", ("/settings", "/tasks", "/logs")),
                )
                for prefix, tp_paths in sensitive_get_gate:
                    if req_path.startswith(prefix):
                        if not any(tp in allowed_p for tp in tp_paths):
                            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                        break
        return Credential(
            actor_id=session_user["username"],
            role=mapped_role,
            token_sha256=candidate,
            tp_role=u_role,
            display_name=session_user["name"],
            allowed_paths=allowed_p,
            allowed_projects=tuple(session_user.get("allowed_projects") or ("*",)),
            allowed_environments=tuple(session_user.get("allowed_environments") or ("*",)),
        )

    def operator(p: Credential = Depends(principal)):
        if p.role != "operator":
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return p

    def admin_principal(p: Credential = Depends(operator)):
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        if eff_tp != "admin":
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return p

    def _is_project_scoped(p: Credential) -> bool:
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return eff_tp != "admin" and bool(p.allowed_projects) and "*" not in p.allowed_projects

    def _is_env_scoped(p: Credential) -> bool:
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return eff_tp != "admin" and bool(p.allowed_environments) and "*" not in p.allowed_environments

    def _is_project_allowed(p: Credential, project_id: str | None) -> bool:
        if not _is_project_scoped(p):
            return True
        return bool(project_id) and str(project_id) in p.allowed_projects

    def _is_env_allowed(p: Credential, profile_id: str | None) -> bool:
        if not _is_env_scoped(p):
            return True
        return bool(profile_id) and str(profile_id) in p.allowed_environments

    def _check_project_scope(p: Credential, project_id: str) -> None:
        if not _is_project_allowed(p, project_id):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)

    def _check_env_scope(p: Credential, profile_id: str) -> None:
        if not _is_env_allowed(p, profile_id):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)

    def _enforce_workflow_nodes_scope(p: Credential, nodes: list | None) -> None:
        if not _is_project_scoped(p) and not _is_env_scoped(p):
            return
        for nd in (nodes or []):
            if not isinstance(nd, dict):
                continue
            npid = str(nd.get("project_id") or "").strip()
            neid = str(nd.get("env_id") or "").strip()
            if npid:
                _check_project_scope(p, npid)
            if neid:
                _check_env_scope(p, neid)

    def _enforce_workflow_id_scope(p: Credential, workflow_id: str, *, allow_create: bool = False) -> None:
        if not _is_project_scoped(p) and not _is_env_scoped(p):
            return
        nodes = None
        wf_found = False
        if hasattr(service, "_latest_entity_map"):
            try:
                ent = (service._latest_entity_map("workflow") or {}).get(workflow_id)
                if isinstance(ent, dict) and ent.get("action") != "DELETE":
                    wf_found = True
                    nodes = (ent.get("payload") or {}).get("canvas_nodes")
            except ManagementError:
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if not wf_found and hasattr(service, "list_taskpyro_workflows"):
            try:
                for wf in (service.list_taskpyro_workflows() or {}).get("workflows", []):
                    if wf.get("workflow_id") == workflow_id:
                        wf_found = True
                        nodes = wf.get("canvas_nodes")
                        break
            except ManagementError:
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if wf_found:
            _enforce_workflow_nodes_scope(p, nodes)
            return
        if hasattr(service, "get_workflow_scope"):
            try:
                wf_row = service.get_workflow_scope(workflow_id)
            except ManagementError:
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            if isinstance(wf_row, dict):
                for st in (wf_row.get("steps_json") or []):
                    if isinstance(st, dict) and st.get("template_id"):
                        _enforce_template_project_scope(p, str(st["template_id"]))
                return
        elif hasattr(service, "list_workflows"):
            try:
                for wf in (service.list_workflows(100) or {}).get("workflows", []):
                    if wf.get("workflow_id") == workflow_id:
                        for st in (wf.get("steps_json") or []):
                            if isinstance(st, dict) and st.get("template_id"):
                                _enforce_template_project_scope(p, str(st["template_id"]))
                        return
            except ManagementError:
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if allow_create:
            return
        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)

    def _enforce_run_project_scope(p: Credential, run_id: str, *, allow_missing: bool = False) -> None:
        if not _is_project_scoped(p):
            return
        if hasattr(service, "get_run_project_scope"):
            try:
                raw_proj = service.get_run_project_scope(run_id)
            except ManagementError as exc:
                if allow_missing and exc.code == "MANAGEMENT_RUN_NOT_FOUND":
                    return
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            if raw_proj is None:
                if allow_missing:
                    return
                raise ManagementError("MANAGEMENT_RUN_NOT_FOUND", 404)
            proj_id = str(raw_proj).strip()
            if not proj_id:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            _check_project_scope(p, proj_id)
            return
        if hasattr(service, "get_run"):
            try:
                run_obj = service.get_run(run_id)
            except ManagementError as exc:
                if allow_missing and exc.code == "MANAGEMENT_RUN_NOT_FOUND":
                    return
                raise
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            if not isinstance(run_obj, dict):
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            proj_id = str(run_obj.get("project_version_id") or "").split("@", 1)[0].strip()
            if not proj_id:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            _check_project_scope(p, proj_id)
            return
        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)

    def _is_legacy_workflow_allowed(p: Credential, wf: dict) -> bool:
        if not _is_project_scoped(p) and not _is_env_scoped(p):
            return True
        for st in (wf.get("steps_json") or []):
            if not isinstance(st, dict) or not st.get("template_id"):
                continue
            try:
                _enforce_template_project_scope(p, str(st["template_id"]))
            except ManagementError:
                return False
        return True

    def _resolve_task_scope(task_name: str) -> tuple[bool, str, str]:
        """Return (found, project_id, env_id) for an existing task/schedule."""
        prev_ent = None
        if hasattr(service, "_latest_entity_map"):
            try:
                prev_ent = (service._latest_entity_map("task") or {}).get(task_name)
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        found = isinstance(prev_ent, dict) and prev_ent.get("action") != "DELETE"
        prev_pl = (prev_ent.get("payload") or {}) if found else {}
        prev_proj = str(prev_pl.get("project_id") or "").strip()
        prev_env = str(prev_pl.get("env_id") or "").strip()
        if not prev_proj and hasattr(service, "get_schedule"):
            try:
                sc = service.get_schedule(task_name)
                if isinstance(sc, dict):
                    found = True
                    prev_proj = str(sc.get("project_version_id") or "").split("@", 1)[0].strip()
                    if not prev_proj and sc.get("template_id") and hasattr(service, "_resolve_template"):
                        tpl = service._resolve_template(str(sc["template_id"]))
                        if tpl is not None:
                            prev_proj = str(getattr(tpl, "project_version_id", "") or "").split("@", 1)[0].strip()
                            if not prev_env and isinstance(getattr(tpl, "task", None), dict):
                                prev_env = str(tpl.task.get("runtime_profile") or "").strip()
            except Exception:
                pass
        return found, prev_proj, prev_env

    def _scoped_ai_session_id(p: Credential, raw_session_id: str) -> str:
        clean = re.sub(r"[^A-Za-z0-9._-]", "", (raw_session_id or "default"))[:32] or "default"
        actor_part = re.sub(r"[^A-Za-z0-9._-]", "_", str(p.actor_id or "user"))[:28] or "user"
        prefix = f"{actor_part}__"
        return clean if clean.startswith(prefix) else f"{prefix}{clean}"[:64]

    _login_rate_lock = threading.Lock()
    _login_failures: dict[str, list[float]] = {}
    _LOGIN_MAX_ATTEMPTS = 5
    _LOGIN_WINDOW_SEC = 300.0

    def _client_ip(request: Request) -> str:
        xff = (request.headers.get("x-forwarded-for") or "").split(",")[0].strip()
        if xff:
            return xff[:64]
        return str((request.client.host if request.client else "unknown") or "unknown")[:64]

    def _is_https_request(request: Request) -> bool:
        xfp = (request.headers.get("x-forwarded-proto") or "").split(",")[0].strip().lower()
        if xfp in ("http", "https"):
            return xfp == "https"
        return request.url.scheme == "https"

    @app.exception_handler(ManagementError)
    async def safe_error(request, error):
        body = {"code": error.code}
        if getattr(error, "detail", ""):
            body["detail"] = error.detail
        return JSONResponse(body, status_code=error.status,
            headers={"WWW-Authenticate": "Bearer"} if error.status == 401 else None)

    @app.exception_handler(RequestValidationError)
    async def validation_error(request, error):
        return JSONResponse({"code": "MANAGEMENT_REQUEST_INVALID"}, status_code=422)

    @app.exception_handler(HTTPException)
    async def http_error(request, error):
        return JSONResponse({"code": "MANAGEMENT_HTTP_ERROR"}, status_code=error.status_code)

    @app.exception_handler(Exception)
    async def unexpected_error(request, error):
        logger.exception("MANAGEMENT_UNEXPECTED_ERROR %s %s", request.method, request.url.path)
        return JSONResponse({"code": "MANAGEMENT_UNAVAILABLE"}, status_code=503)

    @app.get("/healthz")
    def health():
        now_local = datetime.now().astimezone()
        offset = now_local.utcoffset()
        return {
            "status": "alive",  # liveness only, not database/Worker readiness
            "server_time": now_local.strftime("%Y-%m-%d %H:%M:%S"),
            "server_timezone": now_local.tzname() or "UTC+08:00",
            "server_utc_offset_seconds": int(offset.total_seconds()) if offset is not None else 28800,
        }

    @app.get("/api/v1/me")
    def me(p: Credential = Depends(principal)):
        now_local = datetime.now().astimezone()
        offset = now_local.utcoffset()
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return {
            "actor_id": p.actor_id,
            "username": p.actor_id,
            "name": p.display_name or p.actor_id,
            "role": p.role,
            "tp_role": eff_tp,
            "allowed_paths": list(p.allowed_paths or TASKPYRO_ALLOWED_PATHS),
            "allowed_projects": list(p.allowed_projects or ("*",)),
            "allowed_environments": list(p.allowed_environments or ("*",)),
            "server_time": now_local.strftime("%Y-%m-%d %H:%M:%S"),
            "server_timezone": now_local.tzname() or "UTC+08:00",
            "server_utc_offset_seconds": int(offset.total_seconds()) if offset is not None else 28800,
        }

    @app.post("/api/v1/users/login")
    def login_taskpyro_user(body: TaskPyroUserLoginRequest, request: Request, response: Response):
        rate_key = f"{(body.username or '').strip().lower()}|{_client_ip(request)}"
        now_m = time.monotonic()
        with _login_rate_lock:
            recent = [t for t in _login_failures.get(rate_key, ()) if now_m - t < _LOGIN_WINDOW_SEC]
            if len(recent) >= _LOGIN_MAX_ATTEMPTS:
                _login_failures[rate_key] = recent
                raise ManagementError("MANAGEMENT_LOGIN_RATE_LIMITED", 429)
            if recent:
                _login_failures[rate_key] = recent
            else:
                _login_failures.pop(rate_key, None)
        try:
            ttl = SESSION_REMEMBER_SECONDS if body.remember_me else SESSION_SHORT_SECONDS
            res = service.login_platform_user(body.username, body.password, ttl_seconds=ttl)
        except ManagementError:
            with _login_rate_lock:
                recent = [t for t in _login_failures.get(rate_key, ()) if now_m - t < _LOGIN_WINDOW_SEC]
                recent.append(now_m)
                _login_failures[rate_key] = recent
                if len(_login_failures) > 2048:
                    for k in list(_login_failures.keys()):
                        kept = [t for t in _login_failures[k] if now_m - t < _LOGIN_WINDOW_SEC]
                        if kept:
                            _login_failures[k] = kept
                        else:
                            _login_failures.pop(k, None)
                    if len(_login_failures) > 2048:
                        overflow = len(_login_failures) - 2048
                        oldest_keys = sorted(
                            _login_failures.keys(),
                            key=lambda k: max(_login_failures[k]) if _login_failures[k] else 0.0,
                        )[:overflow]
                        for k in oldest_keys:
                            _login_failures.pop(k, None)
            raise
        with _login_rate_lock:
            _login_failures.pop(rate_key, None)
        browser = body.cookie_only or body.remember_me
        response.set_cookie(
            "tp_session", res["access_token"], httponly=True, samesite="lax", secure=_is_https_request(request), path="/",
            max_age=(ttl if body.remember_me or not browser else None),
        )
        if browser:
            return {"user": res["user"], "remembered": body.remember_me, "expires_in": ttl}
        return res

    @app.get("/api/v1/users")
    def list_taskpyro_users(q: str = "", role: str = "", p: Credential = Depends(principal)):
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        if eff_tp != "admin" and "/users" not in (p.allowed_paths or ()):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.list_platform_users(q=q, role_filter=role)

    @app.post("/api/v1/users", status_code=201)
    def create_taskpyro_user(
        body: TaskPyroUserCreateRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_platform_user(
            p.actor_id, body.username, body.name, body.password,
            body.role, body.allowed_paths, body.allowed_projects, body.allowed_environments,
            key=idempotency_key,
        )

    @app.post("/api/v1/users/{username}/update")
    def update_taskpyro_user(
        username: str, body: TaskPyroUserUpdateRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.update_platform_user(
            p.actor_id, username, body.name, body.password,
            body.role, body.allowed_paths, body.allowed_projects, body.allowed_environments,
            key=idempotency_key,
        )

    @app.post("/api/v1/users/{username}/delete")
    def delete_taskpyro_user(
        username: str, body: TaskPyroUserDeleteRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.delete_platform_user(p.actor_id, username, key=idempotency_key)

    @app.post("/api/v1/users/logout")
    def logout_taskpyro_user(body: TaskPyroLogoutRequest, request: Request, response: Response, p: Credential = Depends(principal)):
        res = service.logout_session_token(p.actor_id, p.token_sha256)
        response.set_cookie(
            "tp_session", "logged_out",
            httponly=True, samesite="lax", secure=_is_https_request(request), path="/", max_age=SESSION_REMEMBER_SECONDS,
        )
        return res

    @app.post("/api/v1/users/bridge-resume")
    def resume_bridge_operator_session(body: BridgeResumeRequest, response: Response):
        response.delete_cookie("tp_session", path="/")
        return {"resumed": True}

    @app.post("/api/v1/users/me/password")
    def change_own_taskpyro_password(
        body: TaskPyroChangePasswordRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.change_own_password(p.actor_id, body.current_password, body.new_password, key=idempotency_key)

    @app.get("/api/v1/settings/env-vars")
    def list_global_env_vars(p: Credential = Depends(principal)):
        return service.list_global_env_vars()

    @app.post("/api/v1/settings/env-vars", status_code=201)
    def upsert_global_env_var(
        body: GlobalEnvVarUpsertRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.upsert_global_env_var(
            p.actor_id, body.name, body.value, body.is_secret, body.description, key=idempotency_key,
        )

    @app.post("/api/v1/settings/env-vars/{var_name}/delete")
    def delete_global_env_var(
        var_name: str, body: GlobalEnvVarDeleteRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.delete_global_env_var(p.actor_id, var_name, key=idempotency_key)

    @app.get("/api/v1/environments/runtimes/{profile_id}/packages")
    def list_runtime_pip_packages(profile_id: str, p: Credential = Depends(principal)):
        _check_env_scope(p, profile_id)
        return service.list_runtime_packages(profile_id)

    @app.post("/api/v1/environments/runtimes/{profile_id}/packages", status_code=201)
    def install_runtime_pip_package(
        profile_id: str, body: RuntimePackageInstallRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if p.allowed_environments and "*" not in p.allowed_environments and profile_id not in p.allowed_environments:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.install_runtime_package(p.actor_id, profile_id, body.package_spec, key=idempotency_key)

    @app.post("/api/v1/environments/runtimes/{profile_id}/packages/{package_name}/delete")
    def uninstall_runtime_pip_package(
        profile_id: str, package_name: str, body: RuntimePackageDeleteRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if p.allowed_environments and "*" not in p.allowed_environments and profile_id not in p.allowed_environments:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.uninstall_runtime_package(p.actor_id, profile_id, package_name, key=idempotency_key)

    @app.get("/api/v1/environments/runtimes/{profile_id}/npm-packages")
    def list_runtime_npm_pkgs(profile_id: str, p: Credential = Depends(principal)):
        _check_env_scope(p, profile_id)
        return service.list_runtime_npm_packages(profile_id)

    @app.post("/api/v1/environments/runtimes/{profile_id}/npm-packages", status_code=201)
    def install_runtime_npm_pkg(
        profile_id: str, body: RuntimePackageInstallRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if p.allowed_environments and "*" not in p.allowed_environments and profile_id not in p.allowed_environments:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.install_runtime_npm_package(p.actor_id, profile_id, body.package_spec, key=idempotency_key)

    @app.post("/api/v1/environments/runtimes/{profile_id}/npm-packages/delete")
    def uninstall_runtime_npm_pkg(
        profile_id: str, body: RuntimeNpmPackageDeleteRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if p.allowed_environments and "*" not in p.allowed_environments and profile_id not in p.allowed_environments:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.uninstall_runtime_npm_package(p.actor_id, profile_id, body.package_name, key=idempotency_key)

    @app.get("/api/v1/environments/mirrors")
    def get_package_mirrors(p: Credential = Depends(principal)):
        return service.list_package_mirrors()

    @app.post("/api/v1/environments/mirrors", status_code=201)
    def save_package_mirror(
        body: MirrorUpsertRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.upsert_package_mirror(
            p.actor_id, body.ecosystem, body.key, body.url, body.description, body.is_default, key=idempotency_key,
        )

    @app.post("/api/v1/environments/mirrors/delete")
    def remove_package_mirror(
        body: MirrorDeleteRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.delete_package_mirror(p.actor_id, body.ecosystem, body.key, key=idempotency_key)

    @app.get("/api/v1/environments/distributed")
    def get_distributed_environments(p: Credential = Depends(principal)):
        res = service.list_distributed_environments()
        if _is_env_scoped(p) and isinstance(res, dict) and isinstance(res.get("environments"), list):
            res = dict(res, environments=[e for e in res["environments"] if _is_env_allowed(p, e.get("profile_id"))])
        return res

    @app.post("/api/v1/environments/discover")
    def discover_node_environments(
        body: NodeEnvDiscoverRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.discover_worker_environments(
            p.actor_id, body.worker_id, force_rescan=body.force_rescan, key=idempotency_key,
        )

    @app.post("/api/v1/environments/distributed", status_code=201)
    def create_distributed_env(
        body: DistributedEnvCreateRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        if body.collaborator_usernames and eff_tp != "admin":
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.create_distributed_environment(
            p.actor_id, body.env_name, body.worker_ids,
            python_enabled=body.python_enabled, python_version=body.python_version, python_path=body.python_path,
            pip_packages_spec=body.pip_packages_spec,
            node_enabled=body.node_enabled, node_version=body.node_version, node_path=body.node_path,
            npm_packages_spec=body.npm_packages_spec,
            collaborator_usernames=body.collaborator_usernames,
            key=idempotency_key,
        )

    @app.post("/api/v1/environments/runtimes/{profile_id}/sync-nodes", status_code=201)
    def sync_runtime_env_to_nodes(
        profile_id: str, body: DistributedEnvSyncRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        return service.sync_environment_to_nodes(p.actor_id, profile_id, body.target_worker_ids, key=idempotency_key)

    @app.get("/api/v1/workers/schedule-check")
    def get_worker_schedule_check(p: Credential = Depends(principal)):
        return service.get_node_schedule_check_config()

    @app.post("/api/v1/workers/schedule-check")
    def save_worker_schedule_check(
        body: NodeScheduleCheckRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.save_node_schedule_check_config(
            p.actor_id, body.enabled, float(body.interval_hours), body.target_worker_id, key=idempotency_key,
        )

    @app.post("/api/v1/workers/join-tokens", status_code=201)
    def create_worker_join_token(
        body: WorkerJoinTokenIssueRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.issue_worker_join_token(
            p.actor_id, body.worker_id, body.deploy_mode, body.os_family,
            body.host_hint, body.description, body.ttl_hours, key=idempotency_key,
            request_host=(request.headers.get("x-forwarded-host") or request.headers.get("host") or ""),
            request_proto=(request.headers.get("x-forwarded-proto") or ""),
        )

    @app.post("/api/v1/workers/{worker_id}/join", status_code=201)
    def join_worker_node(
        worker_id: str, body: WorkerTokenJoinRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.join_worker_with_token(
            worker_id, body.join_token, body.onboarding_id, body.certificate_sha256,
            body.os, body.worker_hostname,
            body.python_version, body.python_path, body.node_version, body.node_path,
            float(body.cpu_percent), body.mem_used_mb, body.mem_total_mb,
            float(body.disk_used_gb), float(body.disk_total_gb),
            arch=body.arch,
            install_dir=body.install_dir, envs_dir=body.envs_dir, projects_dir=body.projects_dir,
            key=idempotency_key,
        )

    @app.post("/api/v1/workers/{worker_id}/poll")
    def poll_worker_node(worker_id: str, body: WorkerPollRequest):
        return service.poll_worker_tasks(worker_id, body.join_token)

    @app.post("/api/v1/workers/{worker_id}/probe-result")
    def submit_worker_probe_res(
        worker_id: str, body: WorkerProbeResultRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.submit_worker_probe_result(
            worker_id, body.join_token, body.request_id, body.result, key=idempotency_key,
        )

    # --- r50: All 10 SpiderPro Full Parity Endpoints ---
    @app.post("/api/v1/environments/runtimes/{profile_id}/shell")
    def exec_runtime_shell(
        profile_id: str, body: EnvShellExecRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return service.execute_env_shell_command(
            p.actor_id, profile_id, body.command,
            workdir=body.workdir, timeout_sec=body.timeout_sec, is_admin=(eff_tp == "admin"), key=idempotency_key,
        )

    @app.get("/api/v1/environments/runtimes/{profile_id}/install-logs")
    def get_runtime_install_logs(profile_id: str, p: Credential = Depends(principal)):
        _check_env_scope(p, profile_id)
        return service.get_env_install_logs(profile_id)

    @app.post("/api/v1/environments/runtimes/{profile_id}/admin")
    def admin_runtime_profile(
        profile_id: str, body: EnvAdminActionRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        return service.manage_env_admin_or_offline(
            p.actor_id, profile_id, body.action,
            display_note=body.display_note, http_proxy=body.http_proxy,
            offline_filename=body.offline_filename, offline_content_b64=body.offline_content_b64,
            key=idempotency_key,
        )

    @app.post("/api/v1/environments/mirrors/speed-test")
    def speed_test_mirrors(body: MirrorSpeedTestRequest, p: Credential = Depends(operator)):
        return service.test_mirror_speeds(body.ecosystem)

    @app.get("/api/v1/projects/cards")
    def get_project_cards(p: Credential = Depends(principal)):
        res = service.list_projects_enriched()
        if _is_project_scoped(p) and isinstance(res, dict) and isinstance(res.get("projects"), list):
            res = dict(res, projects=[pr for pr in res["projects"] if _is_project_allowed(p, pr.get("project_id"))])
        return res

    @app.post("/api/v1/projects/git-sync", status_code=201)
    def save_and_sync_git_project(
        body: GitProjectUpsertRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, body.project_id)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        try:
            res = service.upsert_git_project_and_sync(
                p.actor_id, body.project_id, body.source_kind,
                repo_url=body.repo_url, branch=body.branch, workdir=body.workdir,
                description=body.description, tags=body.tags,
                auto_pull_enabled=body.auto_pull_enabled, pull_interval_minutes=body.pull_interval_minutes,
                auth_username=body.auth_username, auth_secret=body.auth_secret,
                auto_deploy=body.auto_deploy, key=idempotency_key,
                is_admin=(eff_tp == "admin"),
            )
        except TypeError as exc:
            if "is_admin" not in str(exc):
                raise
            res = service.upsert_git_project_and_sync(
                p.actor_id, body.project_id, body.source_kind,
                repo_url=body.repo_url, branch=body.branch, workdir=body.workdir,
                description=body.description, tags=body.tags,
                auto_pull_enabled=body.auto_pull_enabled, pull_interval_minutes=body.pull_interval_minutes,
                auth_username=body.auth_username, auth_secret=body.auth_secret,
                auto_deploy=body.auto_deploy, key=idempotency_key,
            )
        if body.source_kind == "zip":
            deployed_wids: set[str] = set()
            deploy_failures: list[dict] = []
            if body.auto_deploy and res.get("archive_sha256") and deployment_ledger is not None and not int(res.get("deployed_workers") or 0):
                deployed_cnt = 0
                for w in service.list_workers():
                    if w.get("online"):
                        try:
                            deployment_ledger.issue(p.actor_id, w["worker_id"], body.project_id, res["archive_sha256"], f"{idempotency_key[:88]}-gd-{w['worker_id']}"[:128], 86400)
                            deployed_cnt += 1
                            deployed_wids.add(str(w["worker_id"]))
                        except Exception as exc:
                            deploy_failures.append({
                                "worker_id": str(w["worker_id"]),
                                "error": getattr(exc, "code", type(exc).__name__),
                            })
                res["deployed_workers"] = deployed_cnt
                if deploy_failures:
                    res["deploy_failures"] = deploy_failures
            if res.get("project_version_id") and res.get("archive_sha256") and hasattr(service, "_auto_sync_project_tasks_version"):
                try:
                    res["synced_tasks"] = service._auto_sync_project_tasks_version(
                        p.actor_id, body.project_id, res["project_version_id"], res["archive_sha256"],
                        f"{idempotency_key[:92]}-gpsync",
                        deployed_worker_ids=deployed_wids if (body.auto_deploy and deployment_ledger is not None) else None,
                    )
                except Exception as exc:
                    res["synced_tasks"] = 0
                    res["sync_error"] = getattr(exc, "code", type(exc).__name__)
        return res

    @app.post("/api/v1/projects/{project_id}/git-pull")
    def pull_git_project(
        project_id: str, body: EmptyMutationRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, project_id)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        try:
            res = service.pull_git_project_now(p.actor_id, project_id, key=idempotency_key, is_admin=(eff_tp == "admin"))
        except TypeError as exc:
            if "is_admin" not in str(exc):
                raise
            res = service.pull_git_project_now(p.actor_id, project_id, key=idempotency_key)
        if res.get("archive_sha256") and deployment_ledger is not None and not int(res.get("deployed_workers") or 0):
            deployed_cnt = 0
            deploy_failures: list[dict] = []
            for w in service.list_workers():
                if w.get("online"):
                    try:
                        deployment_ledger.issue(
                            p.actor_id, w["worker_id"], project_id, res["archive_sha256"],
                            f"{idempotency_key[:88]}-gp-{w['worker_id']}"[:128], 86400,
                        )
                        deployed_cnt += 1
                    except Exception as exc:
                        deploy_failures.append({
                            "worker_id": str(w["worker_id"]),
                            "error": getattr(exc, "code", type(exc).__name__),
                        })
            res["deployed_workers"] = deployed_cnt
            if deploy_failures:
                res["deploy_failures"] = deploy_failures
        return res

    @app.get("/api/v1/environments/python-versions")
    def list_python_versions(p: Credential = Depends(principal)):
        return service.list_managed_python_versions()

    @app.post("/api/v1/environments/python-versions", status_code=201)
    def add_python_version(
        body: PythonVersionAddRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.add_managed_python_version(
            p.actor_id, body.version, body.worker_id, body.executable_path, body.is_default, key=idempotency_key,
        )

    @app.get("/api/v1/workflows/{workflow_id}/webhook")
    def get_wf_webhook(workflow_id: str, p: Credential = Depends(principal)):
        _enforce_workflow_id_scope(p, workflow_id)
        return service.get_workflow_webhook_info(workflow_id)

    @app.post("/api/v1/workflows/{workflow_id}/webhook")
    def manage_wf_webhook(
        workflow_id: str, body: WorkflowWebhookManageRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_workflow_id_scope(p, workflow_id)
        return service.manage_workflow_webhook(
            p.actor_id, workflow_id, body.action, key=idempotency_key,
            request_host=(request.headers.get("x-forwarded-host") or request.headers.get("host") or ""),
            request_proto=(request.headers.get("x-forwarded-proto") or request.url.scheme or ""),
        )

    @app.post("/api/v1/workflows/hooks/{hook_token}")
    def trigger_wf_by_public_hook(
        hook_token: str, body: WorkflowWebhookPublicTriggerRequest, request: Request,
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key", min_length=1, max_length=128),
    ):
        eff_key = idempotency_key or uuid4().hex
        return service.trigger_workflow_by_webhook(hook_token, body.trace_id, body.node_inputs, key=eff_key)

    @app.get("/api/v1/logs/files")
    def get_task_log_files(days: int | None = Query(default=None, ge=1, le=3650), p: Credential = Depends(principal)):
        res = service.list_task_log_files(days)
        if (_is_project_scoped(p) or _is_env_scoped(p)) and isinstance(res, dict) and isinstance(res.get("log_files"), list):
            kept_lf = []
            for lf in res["log_files"]:
                if not isinstance(lf, dict):
                    continue
                proj = str(lf.get("project_id") or "").strip()
                env_id = str(lf.get("env_id") or "").strip()
                if not proj or (_is_env_scoped(p) and not env_id):
                    t_nm = str(lf.get("task_name") or "").strip()
                    if t_nm:
                        try:
                            _, t_proj, t_env = _resolve_task_scope(t_nm)
                            proj = proj or t_proj
                            env_id = env_id or t_env
                        except ManagementError:
                            continue
                if not proj and lf.get("latest_run_id") and hasattr(service, "get_run_project_scope"):
                    try:
                        proj = str(service.get_run_project_scope(str(lf["latest_run_id"])) or "").strip()
                    except Exception:
                        proj = ""
                if _is_project_scoped(p) and not _is_project_allowed(p, proj):
                    continue
                if _is_env_scoped(p) and env_id and not _is_env_allowed(p, env_id):
                    continue
                kept_lf.append(lf)
            res = dict(res, log_files=kept_lf)
        return res

    @app.post("/api/v1/logs/cleanup")
    def clean_task_log_files(
        body: LogCleanupRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if _is_project_scoped(p) or _is_env_scoped(p):
            clean_target = (body.target_task or "").strip()
            if not clean_target:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            found_t, t_proj, t_env = _resolve_task_scope(clean_target)
            if _is_project_scoped(p):
                if not found_t or not t_proj:
                    raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                _check_project_scope(p, t_proj)
            if _is_env_scoped(p):
                if not found_t or not t_env:
                    raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                _check_env_scope(p, t_env)
        return service.cleanup_task_log_files(
            p.actor_id, body.retention_days, body.auto_clean_enabled, body.target_task, key=idempotency_key,
        )

    @app.get("/api/v1/ai/settings")
    def get_ai_settings(p: Credential = Depends(principal)):
        return service.get_ai_and_bot_settings()

    @app.post("/api/v1/ai/settings")
    def update_ai_settings(
        body: AIProviderConfigRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.save_ai_provider_config(
            p.actor_id, body.provider, body.model_name, body.base_url,
            body.api_key, body.thinking_mode, body.action, key=idempotency_key,
        )

    @app.post("/api/v1/ai/bots")
    def update_bot_settings(
        body: BotPlatformConfigRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.save_bot_platform_config(
            p.actor_id, body.platform, body.enabled, body.app_id,
            body.app_secret, body.webhook_url, body.model_provider, key=idempotency_key,
        )

    @app.get("/api/v1/ai/messages")
    def get_ai_messages(session_id: str = "default", p: Credential = Depends(principal)):
        return service.list_ai_chat_messages(_scoped_ai_session_id(p, session_id))

    @app.post("/api/v1/ai/chat")
    def send_ai_chat(body: AIChatSendRequest, p: Credential = Depends(operator)):
        return service.send_ai_chat_message(
            p.actor_id, _scoped_ai_session_id(p, body.session_id), body.prompt, body.provider, body.thinking_mode,
        )

    @app.post("/api/v1/ai/messages/clear")
    def clear_ai_messages(session_id: str = "default", p: Credential = Depends(operator)):
        return service.clear_ai_chat_messages(_scoped_ai_session_id(p, session_id))

    @app.post("/api/v1/ai/models")
    def fetch_ai_models(body: AIModelsFetchRequest, p: Credential = Depends(admin_principal)):
        return service.fetch_ai_models(body.provider, body.base_url, body.api_key)

    @app.get("/api/v1/settings/email")
    def get_email_smtp(p: Credential = Depends(principal)):
        return service.get_smtp_email_config()

    @app.post("/api/v1/settings/email")
    def save_email_smtp(
        body: SmtpEmailConfigRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.save_smtp_email_config(
            p.actor_id, body.enabled, body.smtp_host, body.smtp_port,
            body.smtp_user, body.smtp_password, body.from_email, body.to_emails, body.use_tls,
            clear_password=body.clear_password, key=idempotency_key,
        )

    @app.post("/api/v1/settings/email/test")
    def test_email_smtp(body: SmtpEmailTestRequest, p: Credential = Depends(operator)):
        import socket
        saved = service.get_smtp_email_config()
        raw_saved = service._get_raw_smtp_config() if hasattr(service, "_get_raw_smtp_config") else None
        merged = dict(raw_saved or saved or {})
        # Omitted fields request a test of the saved configuration. An explicitly blank
        # recipient, sender, account or host is a draft edit, not a request to restore it.
        for field in ("smtp_host", "smtp_user", "from_email", "to_emails"):
            if field in body.model_fields_set:
                merged[field] = getattr(body, field).strip()
        if body.smtp_port > 0:
            merged["smtp_port"] = int(body.smtp_port)
        if body.use_tls is not None:
            merged["use_tls"] = bool(body.use_tls)
        host = str(merged.get("smtp_host") or "").strip()
        port = int(merged.get("smtp_port") or 465)
        if not host:
            raise ManagementError("MANAGEMENT_SMTP_HOST_REQUIRED")
        merged["smtp_password"] = "" if body.clear_password else ManagementService.resolve_smtp_password(raw_saved, merged, body.smtp_password)
        eff_sender = str(merged.get("from_email") or merged.get("smtp_user") or "").strip()
        if eff_sender and merged.get("to_emails") and hasattr(service, "_deliver_smtp_email"):
            if not merged.get("from_email"):
                merged["from_email"] = eff_sender
            res = service._deliver_smtp_email(
                merged,
                "[SpiderPro] SMTP 邮件告警连通性测试",
                f"这是一封来自 SpiderPro 分布式爬虫监控平台的测试邮件（操作人: {p.actor_id}）。",
                timeout=8.0,
            )
            ok = bool(res.get("delivered"))
            return {
                "reachable": ok,
                "delivered": ok,
                "detail": "SMTP 测试邮件发送成功" if ok else f"SMTP 发送失败 ({res.get('detail') or 'unknown'})",
                "smtp_host": host,
                "smtp_port": port,
            }
        reachable = False
        try:
            with socket.create_connection((host, port), timeout=4.0):
                reachable = True
        except Exception:
            reachable = False
        return {
            "reachable": reachable,
            "delivered": False,
            "detail": "SMTP 端口连通正常（填写发件人与收件人可实测发信）" if reachable else "SMTP 端口连接超时或被拒绝",
            "smtp_host": host,
            "smtp_port": port,
        }

    # --- Unified SpiderPro CRUD Lifecycle Endpoints (with legacy /taskpyro aliases) ---
    @app.post("/api/v1/spiderpro/entities")
    @app.post("/api/v1/taskpyro/entities")
    def mutate_taskpyro_entity(
        body: TaskPyroEntityLifecycleRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        clean_eid = (body.entity_id or "").strip()
        reserved_prefixes = (
            "tpl_args:", "runtpl:", "ai_custom_provider:", "system_update:",
            "alert_policy:", "alert_rule_notify:", "ai_clear:", "heartbeat:",
            "alert_patrol:", "task_backfill:", "envscan:", "dirs:", "excluded_paths:", "wf_cron:",
        )
        reserved_exact = {"license_pro", "alert_history"}
        if clean_eid in reserved_exact or any(clean_eid.startswith(pfx) for pfx in reserved_prefixes):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        if body.entity_type == "notification_config" and eff_tp != "admin":
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if body.entity_type == "node" and body.action == "DELETE" and eff_tp != "admin":
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if eff_tp != "admin" and "*" not in (p.allowed_paths or ()):
            ent_path_map = {
                "task": ("/tasks",),
                "workflow": ("/tasks", "/workflows"),
                "project": ("/projects",),
                "node": ("/distribution",),
                "pyver": ("/environments", "/python-versions"),
                "notification_config": ("/alerts", "/settings"),
            }
            req_paths = ent_path_map.get(body.entity_type, ())
            if req_paths and not any(tp in (p.allowed_paths or ()) for tp in req_paths):
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if body.entity_type == "project":
            _check_project_scope(p, body.entity_id)
        elif body.entity_type == "pyver":
            if _is_env_scoped(p):
                in_pl = body.payload or {}
                target_prof = str(in_pl.get("profile_id") or "").strip()
                target_path = str(in_pl.get("path") or "").strip()
                checked_any = False
                if target_prof:
                    _check_env_scope(p, target_prof)
                    checked_any = True
                wid_part, ver_part = body.entity_id.split(":", 1) if ":" in body.entity_id else ("", "")
                if wid_part:
                    rts_all = None
                    if hasattr(service, "_list_all_runtimes"):
                        try:
                            rts_all = service._list_all_runtimes(include_deleted=False)
                        except Exception:
                            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                    elif hasattr(service, "list_environments"):
                        try:
                            rts_all = (service.list_environments(100) or {}).get("runtimes", [])
                        except Exception:
                            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                    if isinstance(rts_all, list):
                        matched_rt = next(
                            (
                                r for r in rts_all
                                if (target_prof and r.get("profile_id") == target_prof)
                                or (target_path and r.get("worker_id") == wid_part and r.get("python_path") == target_path)
                                or (not target_prof and not target_path and r.get("worker_id") == wid_part and str(r.get("python_version") or "") == ver_part)
                            ),
                            None,
                        )
                        if isinstance(matched_rt, dict) and matched_rt.get("profile_id"):
                            _check_env_scope(p, str(matched_rt["profile_id"]))
                            checked_any = True
                if not checked_any:
                    if wid_part and ver_part:
                        auto_pid = f"py-{ver_part.replace('.', '')}-{wid_part}"[:64]
                        _check_env_scope(p, auto_pid)
                    else:
                        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        elif body.entity_type == "workflow":
            _enforce_workflow_id_scope(p, body.entity_id, allow_create=(body.action == "UPSERT"))
            _enforce_workflow_nodes_scope(p, (body.payload or {}).get("canvas_nodes"))
        elif body.entity_type == "task":
            if _is_project_scoped(p) or _is_env_scoped(p):
                prev_found, prev_proj, prev_env = _resolve_task_scope(body.entity_id)
                in_pl = body.payload or {}
                in_proj = str(in_pl.get("project_id") or "").strip()
                in_env = str(in_pl.get("env_id") or "").strip()
                if _is_project_scoped(p):
                    if prev_found and not prev_proj:
                        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                    if prev_proj:
                        _check_project_scope(p, prev_proj)
                    if in_proj:
                        _check_project_scope(p, in_proj)
                    if not prev_proj and not in_proj:
                        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                if _is_env_scoped(p):
                    if prev_env:
                        _check_env_scope(p, prev_env)
                    if in_env:
                        _check_env_scope(p, in_env)
                    if not prev_env and not in_env and (prev_found or body.action == "DELETE"):
                        raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        return service.record_entity_lifecycle(
            p.actor_id, body.entity_type, body.entity_id, body.action, body.payload, key=idempotency_key,
        )

    @app.get("/api/v1/spiderpro/tasks")
    @app.get("/api/v1/taskpyro/tasks")
    def get_taskpyro_tasks(p: Credential = Depends(principal)):
        res = service.list_taskpyro_tasks()
        if (_is_project_scoped(p) or _is_env_scoped(p)) and isinstance(res, dict) and isinstance(res.get("tasks"), list):
            kept_t = []
            for t in res["tasks"]:
                if not _is_project_allowed(p, t.get("project_id")):
                    continue
                if t.get("env_id") and not _is_env_allowed(p, t.get("env_id")):
                    continue
                kept_t.append(t)
            res = dict(res, tasks=kept_t)
        return res

    @app.post("/api/v1/spiderpro/tasks", status_code=201)
    @app.post("/api/v1/taskpyro/tasks", status_code=201)
    def save_taskpyro_task(
        body: TaskPyroTaskUpsertRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if _is_project_scoped(p) or _is_env_scoped(p):
            clean_tname = (body.name or "").strip()
            if clean_tname:
                prev_found, prev_proj, prev_env = _resolve_task_scope(clean_tname)
                if prev_found:
                    if _is_project_scoped(p):
                        if not prev_proj:
                            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
                        _check_project_scope(p, prev_proj)
                    if _is_env_scoped(p) and prev_env:
                        _check_env_scope(p, prev_env)
        _check_project_scope(p, body.project_id)
        _check_env_scope(p, body.env_id)
        return service.upsert_taskpyro_task(
            p.actor_id, body.name,
            description=body.description, command=body.command,
            backfill_command=body.backfill_command,
            trigger_kind=body.trigger_kind, interval_value=body.interval_value, interval_unit=body.interval_unit,
            cron_expr=body.cron_expr, once_at=body.once_at, first_start_at=body.first_start_at,
            worker_id=body.worker_id, node_strategy=body.node_strategy,
            project_id=body.project_id, env_id=body.env_id,
            max_concurrency=body.max_concurrency, timeout_sec=body.timeout_sec,
            tags=body.tags, headed=body.headed, is_edit=body.is_edit, key=idempotency_key,
        )

    @app.get("/api/v1/spiderpro/workflows")
    @app.get("/api/v1/taskpyro/workflows")
    def get_taskpyro_workflows(p: Credential = Depends(principal)):
        res = service.list_taskpyro_workflows()
        if (_is_project_scoped(p) or _is_env_scoped(p)) and isinstance(res, dict) and isinstance(res.get("workflows"), list):
            kept_w = []
            for wf in res["workflows"]:
                ok_wf = True
                for nd in (wf.get("canvas_nodes") or []):
                    if not isinstance(nd, dict):
                        continue
                    npid = str(nd.get("project_id") or "").strip()
                    neid = str(nd.get("env_id") or "").strip()
                    if (npid and not _is_project_allowed(p, npid)) or (neid and not _is_env_allowed(p, neid)):
                        ok_wf = False
                        break
                if ok_wf:
                    kept_w.append(wf)
            res = dict(res, workflows=kept_w)
        return res

    @app.post("/api/v1/spiderpro/workflows/save", status_code=201)
    @app.post("/api/v1/taskpyro/workflows/save", status_code=201)
    def save_tp_visual_workflow(
        body: TaskPyroWorkflowSaveRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        clean_wf_id = (body.workflow_id or "").strip()
        if clean_wf_id and not clean_wf_id.startswith("new:"):
            _enforce_workflow_id_scope(p, clean_wf_id, allow_create=True)
        _enforce_workflow_nodes_scope(p, body.canvas_nodes)
        return service.save_taskpyro_visual_workflow(
            p.actor_id, body.workflow_id, body.name,
            description=body.description, exec_mode=body.exec_mode, cron_expr=body.cron_expr,
            canvas_nodes=body.canvas_nodes, canvas_edges=body.canvas_edges,
            published=body.published, key=idempotency_key,
        )

    @app.post("/api/v1/spiderpro/workflows/{workflow_id}/run")
    @app.post("/api/v1/taskpyro/workflows/{workflow_id}/run")
    def run_tp_visual_workflow(
        workflow_id: str, body: TaskPyroWorkflowRunInputsRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_workflow_id_scope(p, workflow_id)
        return service.run_taskpyro_workflow_with_inputs(
            p.actor_id, workflow_id,
            node_inputs=body.node_inputs, trigger_source=body.trigger_source, key=idempotency_key,
        )

    @app.post("/api/v1/projects/{project_id}/debug-run")
    def debug_run_project_endpoint(
        project_id: str, body: ProjectDebugRunRequest,
        p: Credential = Depends(operator),
    ):
        _check_project_scope(p, project_id)
        if body.runtime_profile_id:
            _check_env_scope(p, body.runtime_profile_id)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return service.debug_run_project_code(
            p.actor_id, project_id,
            version_sha256=body.version_sha256, entry_command=body.entry_command,
            workdir=body.workdir, runtime_profile_id=body.runtime_profile_id,
            worker_id=body.worker_id, files=[f.model_dump() for f in body.files],
            deleted_paths=body.deleted_paths, env_overrides=body.env_overrides,
            timeout_sec=body.timeout_sec, is_admin=(eff_tp == "admin"),
        )

    @app.post("/api/v1/environments/runtimes/{profile_id}/debug-code")
    def debug_run_env_inline_endpoint(
        profile_id: str, body: RuntimeDebugCodeRequest,
        p: Credential = Depends(operator),
    ):
        _check_env_scope(p, profile_id)
        eff_tp = p.tp_role or ("admin" if p.role == "operator" else "readonly")
        return service.debug_run_inline_script(
            p.actor_id, profile_id,
            filename=body.filename, code_text=body.code_text,
            args_text=body.args_text, env_overrides=body.env_overrides,
            timeout_sec=body.timeout_sec, is_admin=(eff_tp == "admin"),
        )

    @app.get("/api/v1/spiderpro/alerts-overview")
    @app.get("/api/v1/taskpyro/alerts-overview")
    def get_tp_alerts_overview(p: Credential = Depends(principal)):
        return service.get_taskpyro_alerts_overview()

    @app.post("/api/v1/spiderpro/alerts-action")
    @app.post("/api/v1/taskpyro/alerts-action")
    def run_tp_alerts_action(
        body: TaskPyroAlertActionRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.trigger_taskpyro_alert_test_or_clear(
            p.actor_id,
            body.action,
            policy={
                "enabled": body.enabled,
                "notify_on_failure": body.notify_on_failure,
                "notify_on_stopped": body.notify_on_stopped,
                "notify_on_node_offline": body.notify_on_node_offline,
                "notify_on_success": body.notify_on_success,
                "notify_on_rule_firing": body.notify_on_rule_firing,
                "suppress_high_health_failures": body.suppress_high_health_failures,
                "failure_health_threshold_pct": float(body.failure_health_threshold_pct),
                "rule_cooldown_minutes": int(body.rule_cooldown_minutes),
            } if body.action == "SAVE_POLICY" else None,
            key=idempotency_key,
        )

    @app.get("/api/v1/spiderpro/license")
    @app.get("/api/v1/taskpyro/license")
    def get_tp_license_endpoint(p: Credential = Depends(principal)):
        return service.get_taskpyro_license_info()

    @app.get("/api/v1/settings/update-status")
    def get_system_update_status(p: Credential = Depends(principal)):
        return service.get_system_update_status()

    @app.post("/api/v1/settings/check-update")
    def check_system_update(
        body: SystemUpdateCheckRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.check_github_system_update(p.actor_id, body.github_repo, key=idempotency_key)

    @app.get("/api/v1/workers")
    def workers(p: Credential = Depends(principal)):
        return {"workers": service.list_workers()}

    @app.get("/api/v1/templates")
    def templates(p: Credential = Depends(principal)):
        return {"templates": service.list_templates()}

    @app.get("/api/v1/projects")
    def list_projects(p: Credential = Depends(principal)):
        res = service.list_projects()
        if _is_project_scoped(p) and isinstance(res, dict) and isinstance(res.get("projects"), list):
            res = dict(res, projects=[pr for pr in res["projects"] if _is_project_allowed(p, pr.get("project_id"))])
        return res

    @app.get("/api/v1/projects/scaffold-template")
    def get_project_scaffold_template(project_id: str = "custom-business-spider", p: Credential = Depends(principal)):
        return service.build_project_scaffold_template(project_id)

    @app.get("/api/v1/projects/{project_id}/versions")
    def list_project_versions(project_id: str, p: Credential = Depends(principal)):
        _check_project_scope(p, project_id)
        return service.list_project_versions(project_id)

    @app.get("/api/v1/audit")
    def audit_events(limit: int = 50, p: Credential = Depends(principal)):
        return service.list_audit(limit)

    @app.post("/api/v1/projects/{project_id}/versions", status_code=201)
    async def upload_project(project_id: str, request: Request, p: Credential = Depends(operator)):
        if not PROJECT_ID.fullmatch(project_id):
            raise ManagementError("MANAGEMENT_PROJECT_REQUEST_INVALID")
        _check_project_scope(p, project_id)
        store = getattr(service, "projects", None)
        if store is None:
            raise ManagementError("MANAGEMENT_PROJECT_STORAGE_DISABLED", 503)
        hashes = request.headers.getlist("x-archive-sha256")
        if len(hashes) != 1 or not SHA256.fullmatch(hashes[0]):
            raise ManagementError("MANAGEMENT_PROJECT_DIGEST_REQUIRED")
        if request.headers.get("content-type") != "application/zip" or request.headers.get("content-encoding"):
            raise ManagementError("MANAGEMENT_PROJECT_MEDIA_TYPE_INVALID", 415)
        expected, length = hashes[0], int(request.headers["content-length"])
        if length < 22:
            raise ManagementError("MANAGEMENT_PROJECT_ARCHIVE_REJECTED", 422)
        # Entering the one-upload lease reserves all staging/unpack budgets.
        # No client filename is consumed, no uploaded code is executed.
        try:
            lease = store.upload(expected)
            archive, stream = await run_in_threadpool(lease.__enter__)
            try:
                count, sha = 0, hashlib.sha256()
                with anyio.fail_after(60):
                    async for block in request.stream():
                        count += len(block)
                        if count > length or count > MAX_UPLOAD_BYTES:
                            raise ManagementError("MANAGEMENT_CONTENT_LENGTH_MISMATCH", 400)
                        sha.update(block)
                        stream.write(block)
                if count != length:
                    raise ManagementError("MANAGEMENT_CONTENT_LENGTH_MISMATCH", 400)
                if sha.hexdigest() != expected:
                    raise ManagementError("MANAGEMENT_PROJECT_DIGEST_MISMATCH", 422)
                stream.flush()
                os.fsync(stream.fileno())
                stream.close()
                metadata = await run_in_threadpool(store.publish, archive, expected)
                return await run_in_threadpool(service.register_project_version, p.actor_id,
                                              project_id, expected, count, metadata)
            finally:
                # Shield cleanup: threadpool publication must finish before
                # its exclusive upload lease is released on cancellation.
                with anyio.CancelScope(shield=True):
                    await run_in_threadpool(lease.__exit__, None, None, None)
        except ClientDisconnect:
            raise ManagementError("MANAGEMENT_UPLOAD_DISCONNECTED", 400) from None
        except TimeoutError:
            raise ManagementError("MANAGEMENT_UPLOAD_TIMEOUT", 408) from None
        except OSError:
            raise ManagementError("MANAGEMENT_PROJECT_STORAGE_FAILED", 503) from None

    @app.get("/api/v1/projects/{project_id}/versions/{archive_sha256}")
    def project_version(project_id: str, archive_sha256: str, p: Credential = Depends(principal)):
        _check_project_scope(p, project_id)
        return service.get_project_version(project_id, archive_sha256)

    @app.get("/api/v1/projects/{project_id}/versions/{archive_sha256}/files")
    def project_files(project_id: str, archive_sha256: str, p: Credential = Depends(principal)):
        _check_project_scope(p, project_id)
        return service.list_project_files(project_id, archive_sha256)

    @app.get("/api/v1/projects/{project_id}/versions/{archive_sha256}/file")
    def project_file(project_id: str, archive_sha256: str,
                     path: str = Query(min_length=1, max_length=4096),
                     p: Credential = Depends(principal)):
        _check_project_scope(p, project_id)
        return service.get_project_file(project_id, archive_sha256, path)

    @app.post("/api/v1/projects/{project_id}/versions/{archive_sha256}/deployments", status_code=201)
    def issue_deployment(project_id: str, archive_sha256: str, body: DeploymentRequest, request: Request,
                         idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                         p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, project_id)
        return ledger_required().issue(p.actor_id, body.worker_id, project_id, archive_sha256,
                                       idempotency_key, body.ttl_seconds)

    @app.get("/api/v1/deployments/{grant_id}")
    def deployment_status(grant_id: str, p: Credential = Depends(principal)):
        res = ledger_required().get(grant_id)
        if _is_project_scoped(p) and isinstance(res, dict) and res.get("project_id"):
            _check_project_scope(p, str(res["project_id"]))
        return res

    @app.post("/api/v1/deployments/{grant_id}/revoke")
    def revoke_deployment(grant_id: str, p: Credential = Depends(operator)):
        ledger = ledger_required()
        if _is_project_scoped(p):
            grant_info = ledger.get(grant_id)
            if isinstance(grant_info, dict) and grant_info.get("project_id"):
                _check_project_scope(p, str(grant_info["project_id"]))
        return ledger.revoke(p.actor_id, grant_id)

    @app.post("/internal/v1/deployments/{grant_id}/receipt")
    async def deployment_receipt(grant_id: str, body: DeploymentReceiptRequest, request: Request):
        from .deployments import WorkerPrincipal
        ledger = ledger_required()
        if "content-encoding" in request.headers or "range" in request.headers:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_REQUEST_INVALID", 400)
        identity = await worker_identity(request)
        if not isinstance(identity, WorkerPrincipal):
            raise ManagementError("MANAGEMENT_WORKER_UNAUTHENTICATED", 401)
        return await run_in_threadpool(ledger.record_receipt, identity.worker_id, grant_id,
            body.archive_sha256, body.manifest_sha256, certificate_sha256=identity.certificate_sha256)

    @app.get("/internal/v1/deployments/pending")
    async def pending_deployments(request: Request):
        """List certificate-bound grants awaiting Worker installation.

        This is a read-only Worker endpoint. It has no query/body protocol,
        never accepts management Bearer credentials, and returns only the
        immutable grant inputs required for the Worker to fetch and report a
        receipt.
        """
        ledger = ledger_required()
        if (request.query_params or "content-encoding" in request.headers
                or "range" in request.headers or "transfer-encoding" in request.headers
                or len(request.headers.getlist("content-length")) > 1
                or request.headers.get("content-length") not in (None, "0")):
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_REQUEST_INVALID", 400)
        body = await request.body()
        if body:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_REQUEST_INVALID", 400)
        from .deployments import WorkerPrincipal
        identity = await worker_identity(request)
        if not isinstance(identity, WorkerPrincipal):
            raise ManagementError("MANAGEMENT_WORKER_UNAUTHENTICATED", 401)
        return await run_in_threadpool(ledger.pending, identity.worker_id,
            certificate_sha256=identity.certificate_sha256)

    @app.get("/internal/v1/projects/{project_id}/versions/{archive_sha256}/archive")
    async def worker_project_archive(project_id: str, archive_sha256: str, request: Request):
        """Worker-only artifact response; management Bearer auth is not used.

        The callback is deliberately injected by the eventual mTLS/Edge
        adapter.  Without it this route is disabled rather than becoming a
        public filesystem reader.  The first slice buffers at most one
        management-sized archive; no Range or client-selected path is
        honored.
        """
        # Authentication and authorization are deliberately separate. The
        # authenticator is the future mTLS/Edge identity boundary and must
        # return a worker id. The claim callback then binds that identity to
        # this exact project/version. Neither may fall back to management
        # Bearer credentials or a client-supplied worker header.
        if worker_authenticator is None:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_DISABLED", 503)
        if worker_artifact_authorizer is None and deployment_ledger is None:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_AUTHORIZATION_DISABLED", 503)
        if (not PROJECT_ID.fullmatch(project_id) or not SHA256.fullmatch(archive_sha256)
                or "authorization" in request.headers
                or request.headers.get("range")
                or request.headers.get("content-encoding")
                or request.headers.get("transfer-encoding")
                or len(request.headers.getlist("content-length")) > 1
                or request.headers.get("content-length") not in (None, "0")):
            if request.headers.get("range"):
                raise ManagementError("MANAGEMENT_PROJECT_RANGE_UNSUPPORTED", 416)
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_REQUEST_INVALID", 400)
        identity = await worker_identity(request)
        try:
            if deployment_ledger is not None:
                from .deployments import WorkerPrincipal
                if not isinstance(identity, WorkerPrincipal):
                    raise ManagementError("MANAGEMENT_WORKER_UNAUTHENTICATED", 401)
                allowed = await run_in_threadpool(deployment_ledger.authorize, identity.worker_id,
                    project_id, archive_sha256, certificate_sha256=identity.certificate_sha256)
            else:
                # Explicit injected test/library adapter only. The CLI uses
                # the certificate-bound PG ledger and cannot bypass it here.
                if not isinstance(identity, str) or not re.fullmatch(r"[A-Za-z0-9._-]{1,128}", identity):
                    raise ManagementError("MANAGEMENT_WORKER_UNAUTHENTICATED", 401)
                allowed = worker_artifact_authorizer(identity, project_id, archive_sha256)
                if inspect.isawaitable(allowed):
                    allowed = await allowed
        except ManagementError:
            raise
        except Exception:
            raise ManagementError("MANAGEMENT_PROJECT_ARTIFACT_AUTHORIZATION_FAILED", 503) from None
        if allowed is not True:
            raise ManagementError("MANAGEMENT_PROJECT_NOT_AUTHORIZED", 403)
        service_version = await run_in_threadpool(service.get_project_version, project_id, archive_sha256)
        store = getattr(service, "projects", None)
        if store is None or not hasattr(store, "read_archive"):
            raise ManagementError("MANAGEMENT_PROJECT_STORAGE_DISABLED", 503)
        try:
            raw = await run_in_threadpool(store.read_archive, archive_sha256)
        except ManagementError:
            raise
        except Exception:
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409) from None
        expected = service_version.get("archive_bytes")
        if type(expected) is not int or expected != len(raw):
            raise ManagementError("MANAGEMENT_PROJECT_VERIFICATION_FAILED", 409)
        return Response(content=raw, media_type="application/zip", headers={
            "Content-Length": str(len(raw)),
            "ETag": '"' + archive_sha256 + '"',
            "Cache-Control": "no-store",
        })

    def _enforce_template_project_scope(p: Credential, template_id: str) -> None:
        if not _is_project_scoped(p) and not _is_env_scoped(p):
            return
        resolved = False
        proj_id = ""
        rt_prof = ""
        resolver = getattr(service, "_resolve_template", None)
        tpl = None
        if callable(resolver):
            try:
                tpl = resolver(template_id)
            except ManagementError as exc:
                if exc.code != "MANAGEMENT_TEMPLATE_DISABLED":
                    raise
                tpl = None
            except Exception:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if tpl is not None:
            resolved = True
            proj_id = str(getattr(tpl, "project_version_id", "") or "").split("@", 1)[0].strip()
            task_cfg = getattr(tpl, "task", None)
            if isinstance(task_cfg, dict):
                rt_prof = str(task_cfg.get("runtime_profile") or "").strip()
        if (not resolved) or (_is_env_scoped(p) and not rt_prof):
            cat_row = None
            if hasattr(service, "get_template_catalog_scope"):
                try:
                    cat_row = service.get_template_catalog_scope(template_id)
                except ManagementError:
                    raise
                except Exception:
                    raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            elif hasattr(service, "list_template_catalog"):
                try:
                    for t_row in (service.list_template_catalog(100) or {}).get("templates", []):
                        if t_row.get("template_id") == template_id:
                            cat_row = t_row
                            break
                except ManagementError:
                    raise
                except Exception:
                    raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            if isinstance(cat_row, dict):
                resolved = True
                if not proj_id:
                    proj_id = str(cat_row.get("project_version_id") or "").split("@", 1)[0].strip()
                if not rt_prof:
                    rt_prof = str(cat_row.get("runtime_profile_id") or "").strip()
                    if rt_prof == "-":
                        rt_prof = ""
        if not resolved:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if _is_project_scoped(p):
            if not proj_id:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            _check_project_scope(p, proj_id)
        if _is_env_scoped(p) and rt_prof:
            _check_env_scope(p, rt_prof)

    def _enforce_schedule_project_scope(p: Credential, schedule_id: str) -> None:
        if not _is_project_scoped(p) and not _is_env_scoped(p):
            return
        getter = getattr(service, "get_schedule", None)
        if not callable(getter):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        try:
            sched = getter(schedule_id)
        except Exception:
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if not isinstance(sched, dict):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        proj_id = str(sched.get("project_version_id") or "").split("@", 1)[0].strip()
        tpl_id = str(sched.get("template_id") or "").strip()
        if _is_project_scoped(p):
            if proj_id:
                _check_project_scope(p, proj_id)
            elif not tpl_id:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
        if tpl_id:
            _enforce_template_project_scope(p, tpl_id)
        elif _is_env_scoped(p):
            raise ManagementError("MANAGEMENT_FORBIDDEN", 403)

    @app.post("/api/v1/runs", status_code=201)
    def create(
        body: RunRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_template_project_scope(p, body.template_id)
        if body.node_strategy:
            return service.create_run(p.actor_id, body.template_id, body.worker_id, idempotency_key, node_strategy=body.node_strategy)
        return service.create_run(p.actor_id, body.template_id, body.worker_id, idempotency_key)

    @app.get("/api/v1/runs/{run_id}")
    def run(run_id: str, p: Credential = Depends(principal)):
        res = service.get_run(run_id)
        if _is_project_scoped(p) and isinstance(res, dict):
            proj_id = str(res.get("project_version_id") or "").split("@", 1)[0]
            if proj_id:
                _check_project_scope(p, proj_id)
        return res

    @app.get("/api/v1/runs")
    def runs_list(limit: int = Query(default=20, ge=1, le=100), p: Credential = Depends(principal)):
        rows = service.list_runs(limit)
        if _is_project_scoped(p) and isinstance(rows, list):
            rows = [r for r in rows if _is_project_allowed(p, str(r.get("project_version_id") or "").split("@", 1)[0])]
        return {"runs": rows}

    @app.get("/api/v1/schedules")
    def schedules_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        res = service.list_schedules(limit)
        if _is_project_scoped(p) and isinstance(res, dict) and isinstance(res.get("schedules"), list):
            res = dict(
                res,
                schedules=[
                    s for s in res["schedules"]
                    if _is_project_allowed(p, str(s.get("project_version_id") or "").split("@", 1)[0])
                ],
            )
        return res

    @app.post("/api/v1/schedules", status_code=201)
    def create_schedule(body: ScheduleCreateRequest, request: Request,
                        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                        p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_template_project_scope(p, body.template_id)
        return service.create_schedule(
            p.actor_id, body.schedule_id, body.template_id, body.worker_id, body.trigger_kind,
            cron_expr=body.cron_expr, interval_seconds=body.interval_seconds, once_at=body.once_at,
            timezone_name=body.timezone, overlap_policy=body.overlap_policy,
            max_retries=body.max_retries, enabled=body.enabled, key=idempotency_key)

    @app.get("/api/v1/schedules/unattended")
    def unattended_patrol_status(limit: int = Query(default=30, ge=1, le=100),
                                 p: Credential = Depends(principal)):
        return service.get_unattended_patrol(limit)

    @app.get("/api/v1/schedules/{schedule_id}")
    def schedule_detail(schedule_id: str, p: Credential = Depends(principal)):
        res = service.get_schedule(schedule_id)
        if _is_project_scoped(p) and isinstance(res, dict):
            proj_id = str(res.get("project_version_id") or "").split("@", 1)[0]
            if proj_id:
                _check_project_scope(p, proj_id)
            elif res.get("template_id"):
                _enforce_template_project_scope(p, str(res["template_id"]))
        return res

    @app.post("/api/v1/schedules/{schedule_id}/state")
    def schedule_state(schedule_id: str, body: ScheduleStateRequest, request: Request,
                       idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                       p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_schedule_project_scope(p, schedule_id)
        return service.set_schedule_state(p.actor_id, schedule_id, body.enabled, idempotency_key)

    @app.post("/api/v1/schedules/{schedule_id}/trigger", status_code=201)
    def schedule_trigger(schedule_id: str, body: ScheduleTriggerRequest, request: Request,
                         idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                         p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_schedule_project_scope(p, schedule_id)
        return service.trigger_schedule(p.actor_id, schedule_id, idempotency_key, source=body.source)

    @app.get("/api/v1/environments")
    def environments_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        res = service.list_environments(limit)
        if _is_env_scoped(p) and isinstance(res, dict) and isinstance(res.get("runtimes"), list):
            res = dict(res, runtimes=[r for r in res["runtimes"] if _is_env_allowed(p, r.get("profile_id"))])
        return res

    @app.get("/api/v1/environments/runtimes/{profile_id}")
    def runtime_detail(profile_id: str, p: Credential = Depends(principal)):
        _check_env_scope(p, profile_id)
        return service.get_runtime_profile(profile_id)

    @app.post("/api/v1/environments/browsers", status_code=201)
    def create_browser(body: BrowserProfileRequest, request: Request,
                       idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                       p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_browser_profile(
            p.actor_id, body.browser_id, body.worker_id, body.platform, body.kind,
            body.protocol, body.binary_path, body.version, driver_path=body.driver_path,
            driver_version=body.driver_version, headful=body.headful, labels=body.labels,
            key=idempotency_key)

    @app.post("/api/v1/environments/runtimes", status_code=201)
    def create_runtime(body: RuntimeProfileRequest, request: Request,
                       idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                       p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_runtime_profile(
            p.actor_id, body.profile_id, body.worker_id, body.os, body.arch,
            python=body.python.model_dump(exclude_none=True) if body.python else None,
            node=body.node.model_dump(exclude_none=True) if body.node else None,
            browser_profiles=body.browser_profiles, max_concurrency=body.max_concurrency,
            labels=body.labels, enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/environments/runtimes/{profile_id}/state")
    def runtime_state(profile_id: str, body: RuntimeStateRequest, request: Request,
                      idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                      p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        return service.set_runtime_profile_state(p.actor_id, profile_id, body.enabled, idempotency_key)

    @app.post("/api/v1/environments/runtimes/{profile_id}/probe", status_code=201)
    def runtime_probe(profile_id: str, body: RuntimeProbeRequest, request: Request,
                      idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                      p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        return service.probe_runtime_profile(p.actor_id, profile_id, idempotency_key, template_id=body.template_id)

    @app.get("/api/v1/dashboard/activity")
    def dashboard_activity(p: Credential = Depends(principal)):
        scope = None if p.tp_role == "admin" or not p.allowed_projects or "*" in p.allowed_projects else tuple(p.allowed_projects)
        return service.dashboard_activity(project_scope=scope)

    def metric_project_scope(p):
        if p.tp_role == 'admin' or not p.allowed_projects or '*' in p.allowed_projects:
            return None
        return list(p.allowed_projects)

    def metric_operator(p: Credential = Depends(operator)):
        if (
            p.tp_role != 'admin'
            and '/' not in p.allowed_paths
            and '/metrics' not in p.allowed_paths
            and '*' not in p.allowed_paths
        ):
            raise ManagementError('MANAGEMENT_FORBIDDEN', 403)
        return p

    @app.post("/api/v1/metrics/deletions/preview")
    def preview_metric_delete(body: MetricSelection, p: Credential = Depends(metric_operator)):
        from .metric_deletions import remove_metrics
        return remove_metrics(service, p.actor_id, allowed_projects=metric_project_scope(p), **body.model_dump())

    @app.post("/api/v1/metrics/deletions/confirm")
    def confirm_metric_delete(body: MetricDeletion, request: Request, p: Credential = Depends(metric_operator),
                              key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128)):
        from .metric_deletions import remove_metrics
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return remove_metrics(service, p.actor_id, allowed_projects=metric_project_scope(p), idempotency_key=key, **body.model_dump())

    @app.get("/api/v1/metrics")
    def metrics_summary(limit: int = Query(default=50, ge=1, le=100),
                        project_id: str | None = Query(default=None, max_length=64),
                        worker_id: str | None = Query(default=None, max_length=128),
                        p: Credential = Depends(principal)):
        if project_id: _check_project_scope(p, project_id)
        scope = metric_project_scope(p)
        return service.get_metrics(limit, project_id=project_id, worker_id=worker_id, **({'allowed_projects': scope} if scope is not None else {}))

    @app.get("/api/v1/alerts")
    def alerts_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        return service.list_alerts(limit)

    @app.post("/api/v1/alerts/rules", status_code=201)
    def create_alert_rule(body: AlertRuleCreateRequest, request: Request,
                          idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                          p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_alert_rule(
            p.actor_id, body.rule_id, body.name, body.condition_kind,
            threshold=body.threshold, window_minutes=body.window_minutes,
            severity=body.severity, worker_id=body.worker_id,
            project_id=body.project_id, enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/alerts/rules/{rule_id}/state")
    def alert_rule_state(rule_id: str, body: AlertRuleStateRequest, request: Request,
                         idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                         p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.set_alert_rule_state(p.actor_id, rule_id, body.enabled, idempotency_key)

    @app.post("/api/v1/alerts/rules/{rule_id}/evaluate", status_code=201)
    def evaluate_alert_rule(rule_id: str, body: AlertEvaluateRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.evaluate_alert_rule(p.actor_id, rule_id, idempotency_key)

    @app.post("/api/v1/alerts/events/{alert_id}/ack")
    def acknowledge_alert(alert_id: str, body: AlertAckRequest, request: Request,
                          idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                          p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.acknowledge_alert_event(p.actor_id, alert_id, body.note, idempotency_key)

    @app.get("/api/v1/access")
    def access_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        return service.list_access(limit, principals=credentials)

    @app.post("/api/v1/access/policies", status_code=201)
    def create_access_policy(body: AccessPolicyCreateRequest, request: Request,
                             idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                             p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_access_policy(
            p.actor_id, body.policy_id, body.subject_actor_id, body.subject_role,
            body.resource_kind, body.resource_id, body.permission, body.effect,
            enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/access/policies/{policy_id}/state")
    def access_policy_state(policy_id: str, body: AccessPolicyStateRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.set_access_policy_state(p.actor_id, policy_id, body.enabled, idempotency_key)

    @app.post("/api/v1/access/check")
    def access_check(body: AccessCheckRequest, p: Credential = Depends(principal)):
        return service.check_access(
            body.subject_actor_id, body.subject_role, body.resource_kind,
            body.resource_id, body.permission)

    @app.get("/api/v1/files")
    def managed_files_list(limit: int = Query(default=50, ge=1, le=100),
                           namespace: Literal["PROJECT_DATA", "RUN_OUTPUT"] | None = None,
                           project_id: str | None = Query(default=None, max_length=64),
                           p: Credential = Depends(principal)):
        if project_id:
            _check_project_scope(p, project_id)
        res = service.list_managed_files(limit, namespace=namespace, project_id=project_id)
        if _is_project_scoped(p) and isinstance(res, dict):
            scoped_res = dict(res)
            if isinstance(res.get("files"), list):
                scoped_res["files"] = [f for f in res["files"] if _is_project_allowed(p, f.get("project_id"))]
            if isinstance(res.get("quotas"), list):
                scoped_res["quotas"] = [q for q in res["quotas"] if _is_project_allowed(p, q.get("project_id"))]
            elif isinstance(res.get("quotas"), dict):
                scoped_res["quotas"] = {k: v for k, v in res["quotas"].items() if _is_project_allowed(p, k)}
            res = scoped_res
        return res

    @app.get("/api/v1/files/{file_id}")
    def managed_file_detail(file_id: str, p: Credential = Depends(principal)):
        res = service.get_managed_file(file_id)
        if _is_project_scoped(p) and isinstance(res, dict):
            _check_project_scope(p, str(res.get("project_id") or ""))
        return res

    @app.post("/api/v1/files", status_code=201)
    def create_managed_file(body: ManagedFileCreateRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, body.project_id)
        return service.create_managed_file(
            p.actor_id, body.namespace, body.project_id, body.relative_path,
            body.content_text, content_type=body.content_type,
            retention_days=body.retention_days, run_id=body.run_id, key=idempotency_key)

    @app.post("/api/v1/files/runs/{run_id}/archive", status_code=201)
    def archive_run_output(run_id: str, body: ManagedFileArchiveRunRequest, request: Request,
                           idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                           p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_run_project_scope(p, run_id)
        return service.archive_run_output_file(
            p.actor_id, run_id, idempotency_key, retention_days=body.retention_days)

    @app.post("/api/v1/files/{file_id}/state")
    def managed_file_state(file_id: str, body: ManagedFileStateRequest, request: Request,
                           idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                           p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if _is_project_scoped(p):
            f_meta = service.get_managed_file(file_id)
            _check_project_scope(p, str((f_meta or {}).get("project_id") or ""))
        return service.set_managed_file_state(p.actor_id, file_id, body.archived, idempotency_key)

    @app.get("/api/v1/notifications")
    def notifications_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        return service.list_notifications(limit)

    @app.post("/api/v1/notifications/channels", status_code=201)
    def create_notification_channel(body: NotificationChannelCreateRequest, request: Request,
                                    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                    p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_notification_channel(
            p.actor_id, body.channel_id, body.name, body.channel_kind,
            body.target_ref, body.secret_ref, message_template=body.message_template,
            max_retries=body.max_retries, enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/notifications/channels/{channel_id}/state")
    def notification_channel_state(channel_id: str, body: NotificationChannelStateRequest, request: Request,
                                   idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                   p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.set_notification_channel_state(p.actor_id, channel_id, body.enabled, idempotency_key)

    @app.post("/api/v1/notifications/channels/{channel_id}/test", status_code=201)
    def test_notification_channel(channel_id: str, body: NotificationDispatchRequest, request: Request,
                                  idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                  p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.dispatch_notification(p.actor_id, channel_id, idempotency_key, alert_id=body.alert_id)

    @app.get("/api/v1/settings")
    def system_settings(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        return service.get_system_settings(limit)

    @app.post("/api/v1/settings/checkpoints", status_code=201)
    def create_system_checkpoint(body: SystemCheckpointCreateRequest, request: Request,
                                 idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                 p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_system_checkpoint(
            p.actor_id, body.checkpoint_id, body.checkpoint_kind,
            body.rollback_ref, retention_days=body.retention_days, key=idempotency_key)

    @app.post("/api/v1/settings/releases", status_code=201)
    def create_agent_release(body: AgentReleaseCreateRequest, request: Request,
                             idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                             p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_agent_release(
            p.actor_id, body.release_id, body.component, body.os, body.version,
            body.binary_sha256, body.rollback_ref, worker_id=body.worker_id,
            stage=body.stage, key=idempotency_key)

    @app.post("/api/v1/settings/releases/{release_id}/stage")
    def agent_release_stage(release_id: str, body: AgentReleaseStageRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.set_agent_release_stage(
            p.actor_id, release_id, body.stage, body.note, idempotency_key)

    @app.get("/api/v1/templates/catalog")
    def template_catalog_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        res = service.list_template_catalog(limit)
        if (_is_project_scoped(p) or _is_env_scoped(p)) and isinstance(res, dict) and isinstance(res.get("templates"), list):
            kept_t = []
            for t in res["templates"]:
                if not isinstance(t, dict):
                    continue
                proj_id = str(t.get("project_version_id") or "").split("@", 1)[0]
                if _is_project_scoped(p) and not _is_project_allowed(p, proj_id):
                    continue
                rt_prof = str(t.get("runtime_profile_id") or "").strip()
                if _is_env_scoped(p) and rt_prof and not _is_env_allowed(p, rt_prof):
                    continue
                kept_t.append(t)
            res = dict(res, templates=kept_t)
        return res

    @app.post("/api/v1/templates/catalog", status_code=201)
    def create_template_catalog(body: TemplateCatalogCreateRequest, request: Request,
                                idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        proj_id = str(body.project_version_id or "").split("@", 1)[0]
        _check_project_scope(p, proj_id)
        _check_env_scope(p, body.runtime_profile_id)
        return service.create_template_catalog(
            p.actor_id, body.template_id, body.project_version_id, body.runtime_profile_id,
            body.script_path, workdir=body.workdir, timeout_sec=body.timeout_sec,
            env_vars=body.env_vars, headed=body.headed, enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/templates/catalog/{template_id}/state")
    def template_catalog_state(template_id: str, body: TemplateCatalogStateRequest, request: Request,
                               idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                               p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_template_project_scope(p, template_id)
        return service.set_template_catalog_state(
            p.actor_id, template_id, body.enabled, body.note, idempotency_key)

    @app.post("/api/v1/schedules/due/run")
    def run_due_schedules(body: DueScheduleSweepRequest, request: Request,
                          idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                          p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.run_due_schedules(p.actor_id, idempotency_key, limit=body.limit)

    @app.get("/api/v1/workers/overview")
    def workers_overview(p: Credential = Depends(principal)):
        return service.list_workers_overview()

    @app.post("/api/v1/runs/reconcile-expired")
    def reconcile_expired_runs(body: ExpiredRunsReconcileRequest, request: Request,
                               idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                               p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.reconcile_expired_runs(
            p.actor_id, idempotency_key,
            min_expired_seconds=body.min_expired_seconds, limit=body.limit)

    @app.get("/api/v1/audit/unified")
    def audit_unified(limit: int = Query(default=50, ge=1, le=200),
                      module: str | None = Query(default=None, max_length=32),
                      actor_id: str | None = Query(default=None, max_length=128),
                      q: str | None = Query(default=None, max_length=64),
                      p: Credential = Depends(principal)):
        return service.list_unified_audit(limit, module=module, actor_id=actor_id, q=q)

    @app.post("/api/v1/workers/{worker_id}/state")
    def worker_state(worker_id: str, body: WorkerStateUpdateRequest, request: Request,
                     idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                     p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.set_worker_state(p.actor_id, worker_id, body.status, body.note, idempotency_key)

    @app.get("/api/v1/projects/{project_id}/pointers")
    def project_pointers(project_id: str, limit: int = Query(default=50, ge=1, le=100),
                         p: Credential = Depends(principal)):
        _check_project_scope(p, project_id)
        return service.list_project_pointers(project_id, limit)

    @app.post("/api/v1/projects/{project_id}/pointers", status_code=201)
    def set_project_pointer(project_id: str, body: ProjectPointerUpdateRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, project_id)
        return service.set_project_pointer(
            p.actor_id, project_id, body.pointer_tag,
            body.project_version_id, body.note, idempotency_key)

    @app.get("/api/v1/workflows")
    def workflows_list(limit: int = Query(default=50, ge=1, le=100), p: Credential = Depends(principal)):
        res = service.list_workflows(limit)
        if (_is_project_scoped(p) or _is_env_scoped(p)) and isinstance(res, dict) and isinstance(res.get("workflows"), list):
            kept_w = [wf for wf in res["workflows"] if isinstance(wf, dict) and _is_legacy_workflow_allowed(p, wf)]
            allowed_wids = {wf.get("workflow_id") for wf in kept_w}
            step_runs = res.get("step_runs")
            if isinstance(step_runs, list):
                step_runs = [sr for sr in step_runs if isinstance(sr, dict) and sr.get("workflow_id") in allowed_wids]
            res = dict(res, workflows=kept_w, **({"step_runs": step_runs} if isinstance(res.get("step_runs"), list) else {}))
        return res

    @app.post("/api/v1/workflows", status_code=201)
    def create_workflow(body: WorkflowCreateRequest, request: Request,
                        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                        p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        for st in body.steps:
            _enforce_template_project_scope(p, st.template_id)
        return service.create_workflow(
            p.actor_id, body.workflow_id, body.name,
            [s.model_dump() for s in body.steps],
            enabled=body.enabled, key=idempotency_key)

    @app.post("/api/v1/workflows/{workflow_id}/trigger", status_code=201)
    def trigger_workflow(workflow_id: str, body: WorkflowTriggerRequest, request: Request,
                         idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                         p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _enforce_workflow_id_scope(p, workflow_id)
        return service.trigger_workflow(
            p.actor_id, workflow_id, idempotency_key,
            workflow_run_id=body.workflow_run_id, source=body.source)

    @app.post("/api/v1/schedules/automation/tick")
    def automation_tick(body: AutomationTickRequest, request: Request,
                        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                        p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.run_automation_tick(
            p.actor_id, idempotency_key,
            due_limit=body.due_limit, expired_min_seconds=body.expired_min_seconds)

    @app.post("/api/v1/projects/{project_id}/versions/from-edits", status_code=201)
    def publish_project_version_from_edits(
        project_id: str, body: ProjectOnlineEditRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(operator),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_project_scope(p, project_id)
        return service.publish_project_version_from_edits(
            p.actor_id, project_id, [e.model_dump() for e in body.edits],
            base_archive_sha256=body.base_archive_sha256,
            deleted_paths=list(body.deleted_paths),
            note=body.note, auto_deploy=body.auto_deploy, key=idempotency_key)

    @app.post("/api/v1/files/purge-expired")
    def purge_expired_files(body: ManagedFilesPurgeRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        if _is_project_scoped(p):
            if not body.project_id:
                raise ManagementError("MANAGEMENT_FORBIDDEN", 403)
            _check_project_scope(p, body.project_id)
        return service.purge_expired_managed_files(
            p.actor_id, idempotency_key,
            project_id=body.project_id,
            include_due_within_days=body.include_due_within_days)

    @app.post("/api/v1/audit/export", status_code=201)
    def export_unified_audit(body: AuditExportRequest, request: Request,
                             idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                             p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.export_unified_audit(
            p.actor_id, limit=body.limit, module=body.module, q=body.q)

    @app.post("/api/v1/environments/runtimes/{profile_id}/provision", status_code=201)
    def provision_runtime_profile(profile_id: str, body: RuntimeProvisionRequest, request: Request,
                                  idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                  p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        _check_env_scope(p, profile_id)
        return service.provision_runtime_profile(
            p.actor_id, profile_id, body.provision_kind, body.lock_spec,
            idempotency_key, template_id=body.template_id)

    @app.post("/api/v1/access/credentials/rotate", status_code=201)
    def rotate_access_credential(body: CredentialRotateRequest, request: Request,
                                 idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                 p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.rotate_access_credential(
            p.actor_id, body.subject_actor_id, body.subject_role, body.verifier_sha256,
            idempotency_key, tenant_scope=body.tenant_scope,
            ttl_days=body.ttl_days, note=body.note)

    @app.post("/api/v1/notifications/retry-queue/process", status_code=201)
    def process_notification_retry_queue(body: NotificationRetryProcessRequest, request: Request,
                                         idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                         p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.process_notification_retry_queue(
            p.actor_id, idempotency_key, delivery_id=body.delivery_id,
            simulate_transient_failures=body.simulate_transient_failures, limit=body.limit)

    @app.get("/api/v1/environments/workers/{worker_id}/disks")
    def worker_disks_get(worker_id: str, p: Credential = Depends(principal)):
        return service.get_worker_disks(worker_id)

    @app.post("/api/v1/environments/workers/{worker_id}/disks", status_code=201)
    def worker_disks_report(worker_id: str, body: WorkerDiskReportRequest, request: Request,
                            idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                            p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.report_worker_disks(
            p.actor_id, worker_id, idempotency_key,
            os_name=body.os, disks=body.disks)

    @app.get("/api/v1/environments/install-options")
    def runtime_install_options_list(limit: int = Query(default=50, ge=1, le=100),
                                     p: Credential = Depends(principal)):
        return service.list_runtime_install_options(limit)

    @app.post("/api/v1/environments/install-options", status_code=201)
    def create_runtime_install_option(body: RuntimeInstallOptionRequest, request: Request,
                                      idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                      p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.create_runtime_install_option(
            p.actor_id, body.worker_id, body.source_mode, body.source_ref,
            idempotency_key, os_name=body.os, install_root=body.install_root)

    @app.post("/api/v1/environments/install-options/{option_id}/lifecycle", status_code=201)
    def execute_runtime_env_lifecycle(option_id: str, body: RuntimeEnvLifecycleRequest, request: Request,
                                      idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                      p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.execute_runtime_env_lifecycle(
            p.actor_id, option_id, body.action_kind, body.env_name,
            idempotency_key, template_id=body.template_id)

    @app.post("/api/v1/environments/install-options/{option_id}/stage-cache", status_code=201)
    def stage_runtime_install_cache(option_id: str, request: Request,
                                    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                    p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.stage_runtime_install_cache(p.actor_id, option_id, idempotency_key)

    @app.post("/api/v1/schedules/unattended/config", status_code=201)
    def configure_unattended_patrol(body: UnattendedPatrolConfigRequest, request: Request,
                                    idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                    p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.configure_unattended_patrol(
            p.actor_id, body.enabled, body.interval_seconds, idempotency_key,
            advance_workflows=body.advance_workflows,
            evaluate_alerts=body.evaluate_alerts,
            purge_expired_files=body.purge_expired_files,
            note=body.note)

    @app.post("/api/v1/schedules/unattended/patrol", status_code=201)
    def execute_unattended_patrol(body: UnattendedPatrolExecuteRequest, request: Request,
                                  idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                  p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.execute_unattended_patrol(
            p.actor_id, idempotency_key,
            trigger_mode=body.trigger_mode,
            due_limit=body.due_limit,
            expired_min_seconds=body.expired_min_seconds)

    @app.post("/api/v1/workers/register", status_code=201)
    def register_worker_onboarding(body: WorkerOnboardRequest, request: Request,
                                   idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                   p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.register_worker_onboarding(
            p.actor_id, body.worker_id, body.os, body.arch,
            body.host_label, body.install_dir, body.certificate_sha256,
            body.validity_days, idempotency_key)

    @app.post("/api/v1/workers/probe-connectivity", status_code=201)
    def probe_worker_connectivity(body: WorkerConnectivityProbeRequest, request: Request,
                                  idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                  p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.probe_worker_connectivity(
            p.actor_id, body.worker_id, body.worker_host,
            body.probe_port, body.os, idempotency_key)

    @app.post("/api/v1/workers/bootstrap-package", status_code=201)
    def generate_worker_bootstrap_package(body: WorkerBootstrapPackageRequest, request: Request,
                                          idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                          p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.generate_worker_bootstrap_package(
            p.actor_id, body.worker_id, body.os, body.arch,
            body.worker_host, body.probe_port, body.install_dir,
            body.validity_days, idempotency_key,
            certificate_sha256=body.certificate_sha256,
            request_host=(request.headers.get("x-forwarded-host") or request.headers.get("host") or ""),
        )

    @app.post("/api/v1/workers/{worker_id}/bootstrap-complete", status_code=201)
    def complete_worker_bootstrap(worker_id: str, body: WorkerBootstrapCompleteRequest, request: Request,
                                  idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.complete_worker_bootstrap(
            worker_id, body.onboarding_id, body.certificate_sha256,
            body.os, body.worker_hostname, body.service_state,
            body.initialized_dirs, body.config_files,
            float(body.cpu_percent), body.mem_used_mb, body.mem_total_mb,
            float(body.disk_used_gb), float(body.disk_total_gb),
            float(body.net_rx_kbps), float(body.net_tx_kbps),
            idempotency_key)

    @app.post("/api/v1/workers/{worker_id}/delete")
    def delete_worker(
        worker_id: str, body: EmptyMutationRequest, request: Request,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
        p: Credential = Depends(admin_principal),
    ):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.delete_worker_node(p.actor_id, worker_id, key=idempotency_key)

    @app.post("/api/v1/workers/{worker_id}/telemetry", status_code=201)
    def report_worker_telemetry(worker_id: str, body: WorkerTelemetryReportRequest, request: Request,
                                idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.report_worker_telemetry(
            p.actor_id, worker_id, body.os,
            float(body.cpu_percent), body.mem_used_mb, body.mem_total_mb,
            float(body.disk_used_gb), float(body.disk_total_gb),
            float(body.net_rx_kbps), float(body.net_tx_kbps),
            idempotency_key, run_id=body.run_id)

    @app.post("/api/v1/workers/{worker_id}/telemetry/collect", status_code=201)
    def collect_worker_telemetry(worker_id: str, request: Request,
                                 idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                 p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.collect_worker_telemetry_now(p.actor_id, worker_id, idempotency_key)

    @app.post("/api/v1/deployments/renew-active", status_code=201)
    def renew_active_deployments(body: DeploymentRenewActiveRequest, request: Request,
                                 idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                 p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.renew_active_deployments(
            p.actor_id, idempotency_key,
            ttl_seconds=body.ttl_seconds,
            min_remaining_seconds=body.min_remaining_seconds)

    @app.post("/api/v1/workers/{worker_id}/journal-maintenance", status_code=201)
    def maintain_worker_journal(worker_id: str, body: WorkerJournalMaintenanceRequest, request: Request,
                                idempotency_key: str = Header(alias="Idempotency-Key", min_length=1, max_length=128),
                                p: Credential = Depends(operator)):
        if len(request.headers.getlist("idempotency-key")) != 1:
            raise ManagementError("MANAGEMENT_REQUEST_INVALID")
        return service.maintain_worker_journal(p.actor_id, worker_id, idempotency_key, note=body.note)

    spiderpro_dir = Path(__file__).resolve().parent / "spiderpro"
    _asset_cache: dict[str, tuple[int, int, bytes, bytes]] = {}
    _asset_cache_lock = threading.Lock()

    def _serve_spiderpro_asset(request: Request, filename: str, media_type: str) -> Response:
        asset_path = spiderpro_dir / filename
        st = asset_path.stat()
        key = (st.st_mtime_ns, st.st_size)
        with _asset_cache_lock:
            entry = _asset_cache.get(filename)
            if entry is None or entry[0] != key[0] or entry[1] != key[1]:
                raw = asset_path.read_bytes()
                gz = gzip.compress(raw, compresslevel=6)
                entry = (key[0], key[1], raw, gz)
                _asset_cache[filename] = entry
        accept_enc = (request.headers.get("accept-encoding") or "").lower()
        if "gzip" in accept_enc and len(entry[3]) < len(entry[2]):
            return Response(
                entry[3],
                media_type=media_type,
                headers={"Content-Encoding": "gzip", "Vary": "Accept-Encoding"},
            )
        return Response(entry[2], media_type=media_type, headers={"Vary": "Accept-Encoding"})

    @app.get("/spiderpro", include_in_schema=False)
    def ui_index(request: Request):
        return _serve_spiderpro_asset(request, "index.html", "text/html")

    @app.get("/favicon.ico", include_in_schema=False)
    def ui_favicon():
        return Response(status_code=204, headers={"Cache-Control": "no-store"})

    @app.get("/spiderpro/app.js", include_in_schema=False)
    def ui_js(request: Request):
        return _serve_spiderpro_asset(request, "app.js", "text/javascript")

    @app.get("/spiderpro/app.css", include_in_schema=False)
    def ui_css(request: Request):
        return _serve_spiderpro_asset(request, "app.css", "text/css")

    @app.get("/spiderpro/redesign.css", include_in_schema=False)
    def ui_redesign_css(request: Request):
        return _serve_spiderpro_asset(request, "redesign.css", "text/css")

    @app.post("/api/v1/runs/{run_id}/cancel", status_code=202)
    def cancel(run_id: str, p: Credential = Depends(operator)):
        _enforce_run_project_scope(p, run_id, allow_missing=True)
        return service.cancel_run(p.actor_id, run_id)

    @app.get("/api/v1/runs/{run_id}/logs")
    def logs(run_id: str, attempt_id: str, stream: Literal["STDOUT", "STDERR", "EVENT"],
             after: int = Query(default=-1, ge=-1, le=2**63-1),
             limit: int = Query(default=8, ge=1, le=16),
             tail: bool = Query(default=False),
             before: int | None = Query(default=None, ge=0, le=2**63-1),
             p: Credential = Depends(principal)):
        _enforce_run_project_scope(p, run_id, allow_missing=True)
        if tail or before is not None:
            return service.logs(run_id, attempt_id, stream, after, limit, tail=tail, before=before)
        return service.logs(run_id, attempt_id, stream, after, limit)

    @app.get("/api/v1/runs/{run_id}/logs/download")
    def download_run_logs(run_id: str, p: Credential = Depends(principal)):
        _enforce_run_project_scope(p, run_id, allow_missing=False)
        return service.export_run_logs_text(run_id)

    return app
