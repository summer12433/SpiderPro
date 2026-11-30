"""Read local assets; preserve each verification attempt; no load/pull/extraction."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))
from crawler_contracts import ContractError
from crawler_contracts.offline_images import verify_assets
from crawler_contracts.schema import loads_json
from crawler_contracts.project import MAX_CONFIG_BYTES


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--request", type=Path, required=True)
    parser.add_argument("--evidence-dir", type=Path, required=True)
    args = parser.parse_args()
    try:
        args.evidence_dir.mkdir(parents=True, exist_ok=True)
        attempt = Path(tempfile.mkdtemp(prefix="images-", dir=args.evidence_dir))
        marker = attempt / ".incomplete"
        marker.write_bytes(b"verification attempt incomplete\n")
    except OSError:
        print('{"pass":false,"code":"EVIDENCE_IO_UNAVAILABLE","lock":null}')
        return 2
    result, exit_code = {"pass": False, "scope": "offline-byte-verification", "deployment_ready": False}, 1
    try:
        with args.request.open("rb") as handle:
            raw = handle.read(MAX_CONFIG_BYTES + 1)
        if len(raw) > MAX_CONFIG_BYTES:
            raise ContractError("OFFLINE_REQUEST_TOO_LARGE")
        result, lock = verify_assets(loads_json(raw.decode("utf-8-sig")), base_dir=args.request.resolve().parent)
        (attempt / "images.lock.verified.json").write_text(json.dumps(lock, indent=2) + "\n", encoding="utf-8")
        exit_code = 0
    except ContractError as error:
        result["pass"] = False
        result.update(code=error.code, path=error.path, keyword=error.keyword)
    except OSError:
        result["pass"] = False
        result.update(code="ASSET_IO_UNAVAILABLE")
        exit_code = 2
    except UnicodeError:
        result["pass"] = False
        result.update(code="OFFLINE_REQUEST_INVALID")
    summary = {"pass": exit_code == 0 and result["pass"], "report": attempt.name + "/verification.json",
               "lock": attempt.name + "/images.lock.verified.json" if exit_code == 0 else None, "exit_code": exit_code}
    try:
        (attempt / "verification.json").write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        temporary = attempt / "summary.pending.json"
        temporary.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        temporary.replace(args.evidence_dir / "offline-images-summary.json")
        if exit_code != 2:
            marker.unlink()
    except OSError:
        print('{"pass":false,"code":"EVIDENCE_IO_UNAVAILABLE","lock":null}')
        return 2
    print(json.dumps(summary))
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
