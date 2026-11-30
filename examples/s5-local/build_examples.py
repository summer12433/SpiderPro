"""Build deterministic S5 local example ZIPs and a hash manifest.

The builder writes only to a fresh directory below code/.cache. It does not
execute any example, start Chrome, contact a Worker, or change source files.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import secrets
from datetime import datetime, timezone
from pathlib import Path
import zipfile


ROOT = Path(__file__).resolve().parent
CODE = ROOT.parents[1]
CACHE_ROOT = CODE / ".cache"
DEFAULT_PARENT = CACHE_ROOT / "s5-local-examples"
ZIP_TIME = (1980, 1, 1, 0, 0, 0)

EXAMPLES = {
    "python": {
        "archive": "python-hello.zip",
        "source_files": ("python/python_stdout_stderr.py",),
        "project_template": "python/project.template.yaml",
        "expected_stdout": "python-example:stdout\n",
        "expected_stderr": "python-example:stderr\n",
        "status": "SOURCE_READY_NOT_EXECUTED",
    },
    "node": {
        "archive": "node-hello.zip",
        "source_files": ("node/node_stdout_stderr.js",),
        "project_template": "node/project.template.yaml",
        "expected_stdout": "node-example:stdout\n",
        "expected_stderr": "node-example:stderr\n",
        "status": "SOURCE_READY_NOT_EXECUTED",
    },
    "chrome": {
        "archive": "chrome-local.zip",
        "source_files": ("chrome/browser_local.cjs", "chrome/local.html"),
        "project_template": "chrome/project.template.yaml",
        "expected_stdout": "chrome-example:stdout\n",
        "expected_stderr": "chrome-example:stderr\n",
        "status": "SOURCE_READY_NOT_RUN",
    },
}

SOURCE_FILES = (
    "README.md",
    "build_examples.py",
    "python/project.template.yaml",
    "python/python_stdout_stderr.py",
    "node/project.template.yaml",
    "node/node_stdout_stderr.js",
    "chrome/project.template.yaml",
    "chrome/browser_local.cjs",
    "chrome/local.html",
)


def sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_source(relative: str) -> bytes:
    path = ROOT / relative
    if not path.is_file() or path.is_symlink():
        raise ValueError(f"UNSAFE_SOURCE_FILE:{relative}")
    return path.read_bytes()


def zip_bytes(entries: list[tuple[str, bytes]]) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w", compression=zipfile.ZIP_DEFLATED,
                         compresslevel=9) as archive:
        for relative, data in entries:
            if not relative or relative.startswith("/") or "\\" in relative:
                raise ValueError(f"UNSAFE_ZIP_ENTRY:{relative!r}")
            info = zipfile.ZipInfo(relative, date_time=ZIP_TIME)
            info.compress_type = zipfile.ZIP_DEFLATED
            info.create_system = 3
            info.external_attr = 0o100644 << 16
            archive.writestr(info, data)
    return buffer.getvalue()


def archive_entries(source_files: tuple[str, ...]) -> list[tuple[str, bytes]]:
    entries = []
    for source in source_files:
        name = Path(source).name
        entries.append((name, read_source(source)))
    return entries


def fresh_output(requested: str | None) -> Path:
    cache = CACHE_ROOT.resolve()
    if requested is None:
        tag = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        output = DEFAULT_PARENT / f"run-{tag}-{secrets.token_hex(5)}"
    else:
        output = Path(requested).resolve()
    if output == cache or not output.is_relative_to(cache):
        raise ValueError("OUTPUT_MUST_BE_UNDER_CODE_CACHE")
    if output.exists():
        raise ValueError("FRESH_OUTPUT_REQUIRED")
    output.mkdir(parents=True, exist_ok=False)
    return output


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path,
                        help="fresh output directory below code/.cache")
    parser.add_argument("--json", action="store_true",
                        help="print only the final manifest")
    args = parser.parse_args()

    output = fresh_output(str(args.output) if args.output else None)
    manifest: dict[str, object] = {
        "schema": "crawler.s5-local-examples.pack.v1",
        "scope": "source-only local examples; not S5 acceptance",
        "source_root": str(ROOT),
        "output_root": str(output),
        "execution_performed": False,
        "chrome_executed": False,
        "remote_contacted": False,
        "network_used_by_builder": False,
        "examples": {},
    }

    generated: dict[str, dict[str, object]] = {}
    for name, spec in EXAMPLES.items():
        entries = archive_entries(spec["source_files"])
        archive = zip_bytes(entries)
        archive_path = output / spec["archive"]
        archive_path.write_bytes(archive)
        generated[name] = {
            "archive": spec["archive"],
            "bytes": len(archive),
            "sha256": sha256(archive),
            "status": spec["status"],
            "source_files": list(spec["source_files"]),
            "payload_files": [
                {"path": entry_name, "bytes": len(data),
                 "sha256": sha256(data)}
                for entry_name, data in entries
            ],
            "project_template": spec["project_template"],
            "project_template_sha256": sha256(read_source(spec["project_template"])),
            "expected_stdout": spec["expected_stdout"],
            "expected_stderr": spec["expected_stderr"],
        }

    source_hashes = {
        relative: {"bytes": len(read_source(relative)), "sha256": sha256(read_source(relative))}
        for relative in SOURCE_FILES
    }
    bundle_entries = [(relative, read_source(relative)) for relative in SOURCE_FILES]
    bundle = zip_bytes(bundle_entries)
    (output / "s5-local-examples.zip").write_bytes(bundle)

    manifest["source_files"] = source_hashes
    manifest["examples"] = generated
    manifest["bundle"] = {
        "archive": "s5-local-examples.zip",
        "bytes": len(bundle),
        "sha256": sha256(bundle),
    }
    manifest["limits"] = {
        "upload_archive_max_bytes": 32 * 1024**2,
        "upload_expanded_max_bytes": 128 * 1024**2,
        "upload_max_files": 512,
        "zip_entries_are_regular_files_only": True,
    }
    manifest["chrome"] = {
        "executed": False,
        "requires_windows_interactive_session": True,
        "requires_existing_controlled_profile": True,
        "auto_login": False,
        "profile_binding": "REPLACE_WITH_CONTROLLED_CHROME_PROFILE",
        "runtime_binding": "REPLACE_WITH_CONTROLLED_WINDOWS_RUNTIME_PROFILE",
        "current_managed_task_adapter_rejects_profile_fields": True,
        "local_url_only": "file: or data:",
        "loopback_cdp_only": True,
    }
    manifest["limitations"] = [
        "Generated payloads are source artifacts, not executed results.",
        "No management API upload or Worker receipt was performed.",
        "Chrome was not started; profile/runtime IDs in its template require controlled target values.",
        "The examples do not establish S5 minimum-entry completion.",
    ]

    manifest_path = output / "manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    if args.json:
        print(json.dumps(manifest, ensure_ascii=False, indent=2))
    else:
        print(f"OUTPUT={output}")
        for name in ("python", "node", "chrome"):
            item = generated[name]
            print(f"{name.upper()}_ZIP={item['archive']} SHA256={item['sha256']}")
        print(f"BUNDLE_SHA256={manifest['bundle']['sha256']}")
        print(f"MANIFEST={manifest_path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
