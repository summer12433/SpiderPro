"""Plan or explicitly operate a dedicated LOCAL Linux Master infrastructure root."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys

CODE = Path(__file__).resolve().parent
sys.path.insert(0, str(CODE / "src"))
from crawler_contracts import ContractError
from crawler_contracts.schema import loads_json
from crawler_operations.master import LinuxMaster, operation_plan


class Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ContractError("OPS_ARGUMENT_INVALID")


def read(path):
    with path.open("rb") as handle:
        raw = handle.read(2 * 1024 * 1024 + 1)
    if len(raw) > 2 * 1024 * 1024:
        raise ContractError("OPS_INPUT_TOO_LARGE")
    return raw


def main():
    try:
        parser = Parser(description=__doc__)
        parser.add_argument("action", choices=["plan", "prepare", "import-images", "initialize-test-secrets", "storage-health", "preflight", "start", "retry-start", "migrate", "backup", "restore", "stop", "rollback"])
        parser.add_argument("--config", type=Path, required=True)
        parser.add_argument("--images", type=Path, required=True)
        parser.add_argument("--owners", type=Path, required=True)
        parser.add_argument("--topology", type=Path, help="selectable edge/internal ports and optional local Worker topology")
        parser.add_argument("--bundle", type=Path)
        parser.add_argument("--execute", action="store_true")
        parser.add_argument("--acknowledge-ipam", default="")
        parser.add_argument("--claim-empty-root", action="store_true")
        parser.add_argument("--offline-assets", type=Path)
        parser.add_argument("--oci-pack", type=Path)
        parser.add_argument("--maintenance-reference", default="")
        parser.add_argument("--backup-dir", type=Path)
        parser.add_argument("--manifest-sha256", default="")
        parser.add_argument("--trust-backup-source", action="store_true")
        parser.add_argument("--acknowledge-test-secret-creation", action="store_true")
        parser.add_argument("--acknowledge-failed-start", action="store_true")
        args = parser.parse_args()
        owners = loads_json(read(args.owners))
        topology = loads_json(read(args.topology)) if args.topology is not None else None
        plan, recipe = operation_plan(read(args.config).decode("utf-8-sig"), loads_json(read(args.images)), owners, topology)
        if not args.execute:
            print(json.dumps(dict(recipe, requested_action=args.action), ensure_ascii=False, indent=2))
            return 0
        if args.action == "plan" or args.bundle is None:
            raise ContractError("OPS_EXECUTION_BUNDLE_REQUIRED")
        # Only this CLI child process is modified, never the system environment.
        for name in list(os.environ):
            if name.startswith("PG"):
                os.environ.pop(name)
        host = LinuxMaster(plan, recipe, owners, args.bundle,
                           execute=True, ipam_ack=args.acknowledge_ipam)
        if args.action == "prepare":
            result = host.prepare(claim_empty_root=args.claim_empty_root)
        else:
            with host.lock():
                if args.action == "import-images":
                    if args.oci_pack is not None:
                        if args.offline_assets is not None:
                            raise ContractError("OPS_IMAGE_SOURCE_AMBIGUOUS")
                        result = host.import_oci(args.oci_pack)
                    elif args.offline_assets is None:
                        raise ContractError("OPS_OFFLINE_ASSETS_REQUIRED")
                    else:
                        result = host.import_images(loads_json(read(args.offline_assets)), args.offline_assets.absolute().parent)
                elif args.action in ("stop", "rollback"):
                    result = host.stop()
                elif args.action == "initialize-test-secrets":
                    result = host.initialize_test_secrets(explicit_test_scope=args.acknowledge_test_secret_creation)
                elif args.action == "retry-start":
                    host.reset_failed_start(acknowledge=args.acknowledge_failed_start)
                    result = host.start()
                elif args.action == "backup":
                    result = host.backup(args.maintenance_reference)
                elif args.action == "restore":
                    if args.backup_dir is None:
                        raise ContractError("OPS_BACKUP_SOURCE_REQUIRED")
                    result = host.restore(args.backup_dir, args.manifest_sha256, args.trust_backup_source)
                else:
                    result = getattr(host, args.action.replace("-", "_"))()
        print(json.dumps({"scope": "local-linux-infrastructure-only", "action": args.action,
                          "deployment_ready": False, "result": result}, ensure_ascii=False))
        return 0
    except ContractError as error:
        print(json.dumps({"pass": False, "code": error.code, "path": error.path, "deployment_ready": False}), file=sys.stderr)
        return 1
    except Exception as error:
        print(json.dumps({"pass": False, "code": "OPS_OPERATION_FAILED", "error_type": type(error).__name__,
                          "deployment_ready": False}), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
