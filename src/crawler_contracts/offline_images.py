"""Read-only Docker-save + local OCI provenance verifier. No extraction/daemon/network.

Pins are supplied by trusted local metadata; this checks consistency with those
pins, NOT publisher signatures, software safety, or runtime RepoDigest lookup.
"""
from __future__ import annotations

from dataclasses import dataclass
import gzip
import hashlib
import os
from pathlib import Path, PurePosixPath
import re
import stat
import tarfile
import zlib
from typing import Any, BinaryIO

from .infrastructure import IMAGE_REFERENCE, _images, _validate
from .schema import ContractError, loads_json

CHUNK = 1024 * 1024
DIGEST = re.compile(r"^sha256:[0-9a-f]{64}$")
INDEX_TYPES = {"application/vnd.oci.image.index.v1+json", "application/vnd.docker.distribution.manifest.list.v2+json"}
MANIFEST_TYPES = {"application/vnd.oci.image.manifest.v1+json", "application/vnd.docker.distribution.manifest.v2+json"}
CONFIG_TYPES = {"application/vnd.oci.image.config.v1+json", "application/vnd.docker.container.image.v1+json"}
LAYER_TYPES = {"application/vnd.oci.image.layer.v1.tar+gzip", "application/vnd.docker.image.rootfs.diff.tar.gzip"}


@dataclass(frozen=True)
class Limits:
    archive_bytes: int = 2 * 1024**3
    layer_bytes: int = 1024**3
    total_layer_bytes: int = 4 * 1024**3
    metadata_bytes: int = 4 * 1024**2
    members: int = 512
    layers: int = 128
    metadata_headers: int = 64


def _fail(code: str, path: str = "") -> None:
    raise ContractError(code, path)


def _sha(data: bytes) -> str:
    return "sha256:" + hashlib.sha256(data).hexdigest()


def _digest(value: Any) -> str:
    if not isinstance(value, str) or not DIGEST.fullmatch(value):
        _fail("IMAGE_ANCHOR_INVALID")
    return value


def _relative(value: Any) -> str:
    if (not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._/-]+", value) or
            value.startswith("/") or any(p in ("", ".", "..") for p in value.rstrip("/").split("/"))):
        _fail("ASSET_PATH_UNSAFE")
    return value.rstrip("/")


def _asset_path(root: Path, relative: str, *, directory: bool = False) -> Path:
    parts = _relative(relative).split("/")
    if relative.endswith("/") and not directory:
        _fail("ASSET_PATH_UNSAFE")
    candidate = root
    for part in parts:
        candidate = candidate / part
        if candidate.is_symlink() or getattr(candidate, "is_junction", lambda: False)():
            _fail("ASSET_PATH_UNSAFE")
    try:
        actual = candidate.resolve(strict=True)
        if not actual.is_relative_to(root):
            _fail("ASSET_PATH_UNSAFE")
        mode = actual.stat().st_mode
        if not (stat.S_ISDIR(mode) if directory else stat.S_ISREG(mode)):
            _fail("ASSET_TYPE_INVALID")
        return actual
    except FileNotFoundError:
        _fail("ASSET_MISSING")


def _snapshot(handle: BinaryIO) -> tuple:
    value = os.fstat(handle.fileno())
    return value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns


def _hash_stream(stream: BinaryIO, limit: int) -> tuple[str, int]:
    digest = hashlib.sha256()
    size = 0
    while chunk := stream.read(min(CHUNK, limit - size + 1)):
        size += len(chunk)
        if size > limit:
            _fail("IMAGE_RESOURCE_LIMIT")
        digest.update(chunk)
    return "sha256:" + digest.hexdigest(), size


def _small(path: Path, limits: Limits) -> bytes:
    with path.open("rb") as handle:
        before = _snapshot(handle)
        data = handle.read(limits.metadata_bytes + 1)
        if len(data) > limits.metadata_bytes:
            _fail("IMAGE_RESOURCE_LIMIT")
        if before != _snapshot(handle):
            _fail("ASSET_CHANGED_DURING_READ")
    return data


def _json(data: bytes) -> Any:
    try:
        return loads_json(data.decode("utf-8"))
    except (ContractError, UnicodeError):
        _fail("IMAGE_JSON_INVALID")


def _descriptor(value: Any, types: set[str]) -> dict:
    if (not isinstance(value, dict) or type(value.get("size")) is not int or value["size"] < 0):
        _fail("DESCRIPTOR_INVALID")
    _digest(value.get("digest"))
    if value.get("mediaType") not in types:
        _fail("IMAGE_MEDIA_UNSUPPORTED")
    return value


class _BudgetReader:
    def __init__(self, stream: BinaryIO, limit: int):
        self.stream, self.limit, self.size = stream, limit, 0

    def read(self, size: int = -1) -> bytes:
        data = self.stream.read(min(size if size >= 0 else CHUNK, self.limit - self.size + 1))
        self.size += len(data)
        if self.size > self.limit:
            _fail("IMAGE_RESOURCE_LIMIT")
        return data


def _checked_tar_info(max_metadata: int, max_headers: int):
    # tarfile processes extension headers before yielding a TarInfo. Guard their
    # allocation first, not only the regular members seen by the caller. Covered
    # by PAX/oversized-header regression on our Python 3.13 toolchain.
    class CheckedTarInfo(tarfile.TarInfo):
        def _check_extension(self, archive):
            count = getattr(archive, "_offline_extension_count", 0) + 1
            archive._offline_extension_count = count
            if self.size > max_metadata or count > max_headers:
                _fail("IMAGE_RESOURCE_LIMIT")

        def _proc_pax(self, archive):
            self._check_extension(archive)
            return super()._proc_pax(archive)

        def _proc_gnulong(self, archive):
            self._check_extension(archive)
            return super()._proc_gnulong(archive)

        def _proc_sparse(self, *args):
            _fail("IMAGE_LAYOUT_UNSUPPORTED")

        def _proc_gnusparse_00(self, *args):
            _fail("IMAGE_LAYOUT_UNSUPPORTED")

        def _proc_gnusparse_01(self, *args):
            _fail("IMAGE_LAYOUT_UNSUPPORTED")

        def _proc_gnusparse_10(self, *args):
            _fail("IMAGE_LAYOUT_UNSUPPORTED")

    return CheckedTarInfo


def _archive(handle: BinaryIO, compressed: bool, limits: Limits) -> tuple[dict, dict, dict]:
    small, layers, directories = {}, {}, set()
    decoded = gzip.GzipFile(fileobj=handle) if compressed else handle
    reader = _BudgetReader(decoded, limits.total_layer_bytes + limits.metadata_bytes * limits.members)
    count, total = 0, 0
    try:
        with tarfile.open(fileobj=reader, mode="r|", tarinfo=_checked_tar_info(limits.metadata_bytes, limits.metadata_headers)) as archive:
            seen = set()
            for member in archive:
                count += 1
                if count > limits.members:
                    _fail("IMAGE_RESOURCE_LIMIT")
                name = _relative(member.name)
                if name in seen:
                    _fail("ARCHIVE_DUPLICATE_MEMBER")
                seen.add(name)
                if member.isdir():
                    directories.add(name)
                    continue
                if not member.isfile() or member.sparse is not None:
                    _fail("ARCHIVE_MEMBER_TYPE_INVALID")
                if member.size < 0:
                    _fail("ARCHIVE_INVALID")
                source = archive.extractfile(member)  # read only; NEVER extract/extractall
                if source is None:
                    _fail("ARCHIVE_INVALID")
                if re.fullmatch(r"[0-9a-f]{64}/layer\.tar", name):
                    if member.size > limits.layer_bytes:
                        _fail("IMAGE_RESOURCE_LIMIT")
                    digest, size = _hash_stream(source, limits.layer_bytes)
                    total += size
                    if total > limits.total_layer_bytes:
                        _fail("IMAGE_RESOURCE_LIMIT")
                    layers[name] = (digest, size)
                else:
                    if member.size > limits.metadata_bytes:
                        _fail("IMAGE_RESOURCE_LIMIT")
                    small[name] = source.read(limits.metadata_bytes + 1)
                    if len(small[name]) != member.size:
                        _fail("ARCHIVE_INVALID")
            # Drain the tar stream's own buffered tail, checking zero padding and
            # the gzip footer. Do not silently accept trailing second archives.
            tail = 0
            while data := archive.fileobj.read(CHUNK):
                tail += len(data)
                if data.strip(b"\x00"):
                    _fail("ARCHIVE_TRAILING_DATA")
            if tail < 512:
                _fail("ARCHIVE_INVALID")
        if "manifest.json" not in small:
            _fail("IMAGE_LAYOUT_UNSUPPORTED")
        manifest = _json(small["manifest.json"])
        if not isinstance(manifest, list) or len(manifest) != 1 or not isinstance(manifest[0], dict):
            _fail("ARCHIVE_IMAGE_COUNT_INVALID")
        item = manifest[0]
        if not isinstance(item.get("Config"), str) or not isinstance(item.get("Layers"), list):
            _fail("ARCHIVE_MANIFEST_INVALID")
        for name in [item["Config"], *item["Layers"]]:
            _relative(name)
        if set(small) != {"manifest.json", item["Config"]} or set(layers) != set(item["Layers"]):
            _fail("ARCHIVE_MEMBERS_MISMATCH")
        if len(set(item["Layers"])) != len(item["Layers"]):
            _fail("ARCHIVE_MANIFEST_INVALID")
        allowed_dirs = {str(PurePosixPath(n).parent) for n in layers}
        if not directories.issubset(allowed_dirs):
            _fail("ARCHIVE_MEMBERS_MISMATCH")
        return item, small, layers
    finally:
        if compressed:
            decoded.close()  # caller-owned raw handle remains open


def _verify_asset(root: Path, spec: dict, role: str, limits: Limits) -> tuple[dict, dict]:
    metadata_bytes = _small(_asset_path(root, spec["metadata"]), limits)
    records = _json(metadata_bytes)
    if not isinstance(records, list) or len(records) != 1 or not isinstance(records[0], dict):
        _fail("IMAGE_ANCHOR_INVALID")
    anchor = records[0]
    for key in ("index_digest", "manifest_digest", "config_digest"):
        _digest(anchor.get(key))
    if (anchor.get("platform") != "linux/amd64" or type(anchor.get("bytes")) is not int or anchor["bytes"] <= 0 or
            not isinstance(anchor.get("sha256"), str) or not re.fullmatch(r"[0-9a-f]{64}", anchor["sha256"]) or
            not isinstance(anchor.get("image"), str) or
            IMAGE_REFERENCE.fullmatch(anchor["image"] + "@" + anchor["manifest_digest"]) is None):
        _fail("IMAGE_ANCHOR_INVALID")
    archive_path = _asset_path(root, anchor.get("archive"))
    if archive_path.stat().st_size > limits.archive_bytes:
        _fail("IMAGE_RESOURCE_LIMIT")
    index_raw = _small(_asset_path(root, spec["index"]), limits)
    manifest_raw = _small(_asset_path(root, spec["manifest"]), limits)
    if _sha(index_raw) != anchor["index_digest"]:
        _fail("INDEX_DIGEST_MISMATCH")
    if _sha(manifest_raw) != anchor["manifest_digest"]:
        _fail("MANIFEST_DIGEST_MISMATCH")
    index, manifest = _json(index_raw), _json(manifest_raw)
    if not isinstance(index, dict) or index.get("schemaVersion") != 2 or index.get("mediaType") not in INDEX_TYPES:
        _fail("IMAGE_LAYOUT_UNSUPPORTED")
    if not isinstance(index.get("manifests"), list) or len(index["manifests"]) > limits.members:
        _fail("DESCRIPTOR_INVALID")
    matches = [d for d in index["manifests"] if isinstance(d, dict) and isinstance(d.get("platform"), dict) and
               d["platform"].get("os") == "linux" and d["platform"].get("architecture") == "amd64" and
               not d["platform"].get("variant")]
    if len(matches) != 1:
        _fail("IMAGE_PLATFORM_AMBIGUOUS")
    selected = _descriptor(matches[0], MANIFEST_TYPES)
    if selected["digest"] != anchor["manifest_digest"] or selected["size"] != len(manifest_raw):
        _fail("INDEX_BINDING_MISMATCH")
    if not isinstance(manifest, dict) or manifest.get("schemaVersion") != 2 or manifest.get("mediaType") not in MANIFEST_TYPES:
        _fail("IMAGE_MEDIA_UNSUPPORTED")
    config_desc = _descriptor(manifest.get("config"), CONFIG_TYPES)
    if config_desc["digest"] != anchor["config_digest"]:
        _fail("CONFIG_DIGEST_MISMATCH")
    blobs = _asset_path(root, spec["blobs"], directory=True)
    config_raw = _small(_asset_path(blobs, config_desc["digest"][7:]), limits)
    if _sha(config_raw) != config_desc["digest"] or len(config_raw) != config_desc["size"]:
        _fail("CONFIG_DIGEST_MISMATCH")
    config = _json(config_raw)
    if (not isinstance(config, dict) or config.get("os") != "linux" or config.get("architecture") != "amd64" or config.get("variant")):
        _fail("IMAGE_PLATFORM_MISMATCH")
    rootfs = config.get("rootfs")
    if not isinstance(rootfs, dict) or rootfs.get("type") != "layers" or not isinstance(rootfs.get("diff_ids"), list):
        _fail("CONFIG_INVALID")
    diff_ids = [_digest(d) for d in rootfs["diff_ids"]]
    descriptors = manifest.get("layers")
    if (not isinstance(descriptors, list) or not 1 <= len(descriptors) <= limits.layers or
            len(descriptors) != len(diff_ids) or anchor.get("diff_ids") != diff_ids or
            ("layers" in anchor and anchor["layers"] != descriptors)):
        _fail("LAYER_BINDING_MISMATCH")
    verified_layers, total = [], 0
    for i, (descriptor, diff) in enumerate(zip(descriptors, diff_ids)):
        descriptor = _descriptor(descriptor, LAYER_TYPES)
        path = _asset_path(blobs, descriptor["digest"][7:])
        with path.open("rb") as handle:
            before = _snapshot(handle)
            if before[2] != descriptor["size"]:
                _fail("COMPRESSED_LAYER_MISMATCH", f"/layers/{i}")
            raw_digest, raw_size = _hash_stream(handle, limits.archive_bytes)
            if raw_digest != descriptor["digest"] or raw_size != descriptor["size"]:
                _fail("COMPRESSED_LAYER_MISMATCH", f"/layers/{i}")
            handle.seek(0)
            with gzip.GzipFile(fileobj=handle) as uncompressed:
                actual_diff, size = _hash_stream(uncompressed, limits.layer_bytes)
            if before != _snapshot(handle):
                _fail("ASSET_CHANGED_DURING_READ")
        if actual_diff != diff:
            _fail("LAYER_DIFFID_MISMATCH", f"/layers/{i}")
        total += size
        if total > limits.total_layer_bytes:
            _fail("IMAGE_RESOURCE_LIMIT")
        verified_layers.append({"compressed_digest": raw_digest, "compressed_bytes": raw_size, "diff_id": actual_diff,
                                "uncompressed_bytes": size})
    with archive_path.open("rb") as handle:
        before = _snapshot(handle)
        archive_digest, archive_size = _hash_stream(handle, limits.archive_bytes)
        if archive_digest[7:] != anchor["sha256"] or archive_size != anchor["bytes"]:
            _fail("ARCHIVE_DIGEST_MISMATCH")
        handle.seek(0)
        item, files, tar_layers = _archive(handle, archive_path.name.endswith(".gz"), limits)
        if before != _snapshot(handle):
            _fail("ASSET_CHANGED_DURING_READ")
    if item.get("RepoTags") != [anchor["image"]] or item["Config"] != config_desc["digest"][7:] + ".json":
        _fail("ARCHIVE_IDENTITY_MISMATCH")
    if files[item["Config"]] != config_raw:
        _fail("CONFIG_DIGEST_MISMATCH")
    expected_layers = [d[7:] + "/layer.tar" for d in diff_ids]
    if item["Layers"] != expected_layers:
        _fail("ARCHIVE_LAYER_ORDER_MISMATCH")
    for name, layer in zip(expected_layers, verified_layers):
        if tar_layers[name] != (layer["diff_id"], layer["uncompressed_bytes"]):
            _fail("ARCHIVE_LAYER_MISMATCH")
    reference = anchor["image"] + "@" + anchor["manifest_digest"]
    if anchor["image"].startswith("library/"):
        reference = "docker.io/" + reference
    lock_entry = {"status": "locked", "reference": reference, "archive_name": archive_path.name,
                  "archive_sha256": archive_digest[7:], "evidence_reference": "verification.json"}
    report = {"role": role, "source_root": str(root), "metadata_sha256": _sha(metadata_bytes), "archive": anchor["archive"],
              "archive_bytes": archive_size, "archive_sha256": archive_digest,
              "index_digest": _sha(index_raw), "manifest_digest": _sha(manifest_raw), "image_config_id": _sha(config_raw),
              "platform": "linux/amd64", "layers": verified_layers, "uncompressed_layer_bytes": total,
              "declared_user_empty": isinstance(config.get("config"), dict) and not config["config"].get("User"),
              "runtime_user_verified": False, "runtime_reference_resolution_verified": False}
    return report, lock_entry


def verify_assets(request: dict, *, base_dir: Path, limits: Limits = Limits()) -> tuple[dict, dict]:
    _validate("offline-assets", request, "OFFLINE_REQUEST_INVALID")
    reports, images = {}, {}
    for role, spec in request["assets"].items():
        try:
            value = spec["root"]
            if (value.startswith(("//", "\\\\")) or "://" in value or
                    (re.match(r"^[A-Za-z]:", value) and not re.match(r"^[A-Za-z]:[/\\]", value))):
                _fail("ASSET_PATH_UNSAFE", f"/assets/{role}/root")
            root = (base_dir / spec["root"]).resolve(strict=True)
            if not root.is_dir():
                _fail("ASSET_TYPE_INVALID")
            reports[role], images[role] = _verify_asset(root, spec, role, limits)
        except ContractError as error:
            raise ContractError(error.code, f"/assets/{role}" + error.path, error.keyword) from None
        except FileNotFoundError:
            _fail("ASSET_MISSING", f"/assets/{role}")
        except (tarfile.TarError, gzip.BadGzipFile, EOFError, zlib.error, RecursionError):
            _fail("ARCHIVE_INVALID", f"/assets/{role}")
    if len({item["archive_name"] for item in images.values()}) != len(images):
        _fail("ARCHIVE_NAME_COLLISION")
    lock = {"schema": "crawler.images.v1", "platform": request["platform"], "images": images}
    _images(lock)  # same admission as the existing infrastructure renderer
    report = {"schema": "crawler.offline-image-verification.v1", "pass": True, "scope": "local-byte-consistency-with-provided-pins",
              "deployment_ready": False, "docker_accessed": False, "registry_contacted": False,
              "publisher_signature_verified": False, "runtime_reference_resolution_verified": False, "assets": reports}
    return report, lock
