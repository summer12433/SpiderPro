"""Preserve verified registry manifests in digest-only OCI import archives.

Only index annotations are authored. Manifest/config/compressed layer bytes are
never reserialized or recompressed. No Docker, network, extraction or tag writes.
"""
from __future__ import annotations

import copy
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import stat
import tarfile

from .schema import ContractError, loads_json
from .infrastructure import IMAGE_REFERENCE, _images
from .offline_images import (Limits, verify_assets, _asset_path, _small, _json, _sha,
                             _hash_stream, _snapshot, _descriptor, _checked_tar_info,
                             MANIFEST_TYPES, CONFIG_TYPES, LAYER_TYPES)


def fail(code):
    raise ContractError(code)


def digest_reference(reference):
    match = IMAGE_REFERENCE.fullmatch(reference)
    if match is None:
        fail("OCI_REFERENCE_INVALID")
    return match["repository"] + "@" + reference.split("@", 1)[1]


def _index(reference, raw):
    value = _json(raw)
    return {"schemaVersion": 2, "mediaType": "application/vnd.oci.image.index.v1+json", "manifests": [{
        "mediaType": value["mediaType"], "digest": _sha(raw), "size": len(raw),
        "platform": {"os": "linux", "architecture": "amd64"},
        "annotations": {"io.containerd.image.name": digest_reference(reference),
                        "org.opencontainers.image.ref.name": digest_reference(reference)}}]}


def _encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":")) + "\n").encode()


def _safe_root(value):
    path = Path(value).absolute()
    if ".." in path.parts or str(path).startswith(("//", "\\\\")):
        fail("OCI_PATH_UNSAFE")
    for p in (path, *path.parents):
        st = p.lstat()
        if not stat.S_ISDIR(st.st_mode) or getattr(st, "st_file_attributes", 0) & 0x400:
            fail("OCI_PATH_UNSAFE")
    return path


def _file(path):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or getattr(st, "st_file_attributes", 0) & 0x400:
        fail("OCI_PATH_UNSAFE")


def _add(archive, name, data):
    member = tarfile.TarInfo(name)
    member.mode, member.mtime = 0o600, 0
    if isinstance(data, bytes):
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))
    else:
        path, expected = data
        _file(path)
        with path.open("rb") as handle:
            before = _snapshot(handle)
            digest, size = _hash_stream(handle, Limits().archive_bytes)
            if digest != expected["digest"] or size != expected["size"]:
                fail("OCI_SOURCE_CHANGED")
            handle.seek(0)
            member.size = size
            archive.addfile(member, handle)
            if before != _snapshot(handle):
                fail("OCI_SOURCE_CHANGED")


def prepare_oci_pack(request, *, base_dir, output, limits=Limits()):
    report, images = verify_assets(request, base_dir=base_dir, limits=limits)
    output = Path(output).absolute()
    _safe_root(output.parent)
    try:
        output.mkdir(mode=0o700)
    except FileExistsError:
        fail("OCI_OUTPUT_EXISTS")
    (output / ".incomplete").write_bytes(b"Do not import an incomplete OCI pack.\n")
    rows = {}
    for role in ("postgres", "redis"):
        spec = request["assets"][role]
        root = (Path(base_dir) / spec["root"]).resolve(strict=True)
        raw = _small(_asset_path(root, spec["manifest"]), limits)
        expected_digest = images["images"][role]["reference"].split("@", 1)[1]
        if _sha(raw) != expected_digest:
            fail("OCI_SOURCE_CHANGED")
        manifest = _json(raw)
        name = role + ".oci.tar"
        target = output / name
        blobs = _asset_path(root, spec["blobs"], directory=True)
        with target.open("xb") as handle:
            with tarfile.open(fileobj=handle, mode="w", format=tarfile.USTAR_FORMAT) as archive:
                _add(archive, "oci-layout", _encoded({"imageLayoutVersion": "1.0.0"}))
                _add(archive, "index.json", _encoded(_index(images["images"][role]["reference"], raw)))
                _add(archive, "blobs/sha256/" + expected_digest[7:], raw)
                seen = {expected_digest}
                for descriptor in [manifest["config"], *manifest["layers"]]:
                    if descriptor["digest"] not in seen:
                        _add(archive, "blobs/sha256/" + descriptor["digest"][7:],
                             (_asset_path(blobs, descriptor["digest"][7:]), descriptor))
                        seen.add(descriptor["digest"])
            handle.flush()
            os.fsync(handle.fileno())
        with target.open("rb") as handle:
            digest, size = _hash_stream(handle, limits.archive_bytes)
        rows[role] = {"archive": name, "sha256": digest[7:], "bytes": size}
    manifest = {"schema": "crawler.oci-pack.v1", "images": images, "archives": rows}
    (output / "pack.json").write_bytes(_encoded(manifest))
    (output / "source-verification.json").write_bytes(_encoded(report))
    (output / ".incomplete").unlink()
    return verify_oci_pack(output, images, limits=limits)


def _verify_archive(path, reference, limits):
    expected_digest = reference.split("@", 1)[1]
    with path.open("rb") as handle:
        before = _snapshot(handle)
        with tarfile.open(fileobj=handle, mode="r:", tarinfo=_checked_tar_info(limits.metadata_bytes, limits.metadata_headers)) as archive:
            seen, metadata, files = set(), {}, {}
            for member in archive:
                if len(seen) >= limits.members:
                    fail("IMAGE_RESOURCE_LIMIT")
                name = member.name
                if (name in seen or not member.isfile() or member.sparse is not None or
                        (name not in {"oci-layout", "index.json"} and
                         (not name.startswith("blobs/sha256/") or len(name) != 77 or
                          any(c not in "0123456789abcdef" for c in name[13:])))):
                    fail("OCI_ARCHIVE_MEMBERS_INVALID")
                seen.add(name)
                if member.size < 0 or member.size > limits.archive_bytes:
                    fail("IMAGE_RESOURCE_LIMIT")
                source = archive.extractfile(member)  # read only, never extractall
                digest, size = _hash_stream(source, limits.archive_bytes)
                files[name] = (digest, size, member)
                if name in {"oci-layout", "index.json", "blobs/sha256/" + expected_digest[7:]}:
                    if size > limits.metadata_bytes:
                        fail("IMAGE_RESOURCE_LIMIT")
                    metadata[name] = archive.extractfile(member).read(limits.metadata_bytes + 1)
            if _json(metadata.get("oci-layout", b"{}")) != {"imageLayoutVersion": "1.0.0"}:
                fail("OCI_LAYOUT_INVALID")
            raw = metadata.get("blobs/sha256/" + expected_digest[7:], b"")
            if _sha(raw) != expected_digest:
                fail("OCI_MANIFEST_DIGEST_MISMATCH")
            manifest = _json(raw)
            if _json(metadata.get("index.json", b"{}")) != _index(reference, raw):
                fail("OCI_INDEX_BINDING_INVALID")
            if manifest.get("schemaVersion") != 2 or manifest.get("mediaType") not in MANIFEST_TYPES:
                fail("OCI_LAYOUT_INVALID")
            config = _descriptor(manifest.get("config"), CONFIG_TYPES)
            layers = manifest.get("layers")
            if not isinstance(layers, list) or not 1 <= len(layers) <= limits.layers:
                fail("IMAGE_RESOURCE_LIMIT")
            expected = {"oci-layout", "index.json", "blobs/sha256/" + expected_digest[7:]}
            for descriptor in [config, *[_descriptor(d, LAYER_TYPES) for d in layers]]:
                key = "blobs/sha256/" + descriptor["digest"][7:]
                expected.add(key)
                if key not in files or files[key][:2] != (descriptor["digest"], descriptor["size"]):
                    fail("OCI_BLOB_DIGEST_MISMATCH")
            if seen != expected:
                fail("OCI_ARCHIVE_MEMBERS_INVALID")
            if config["size"] > limits.metadata_bytes:
                fail("IMAGE_RESOURCE_LIMIT")
            config_value = _json(archive.extractfile(files["blobs/sha256/" + config["digest"][7:]][2]).read(limits.metadata_bytes + 1))
            rootfs = config_value.get("rootfs", {})
            if (config_value.get("os") != "linux" or config_value.get("architecture") != "amd64" or
                    config_value.get("variant") or rootfs.get("type") != "layers" or
                    not isinstance(rootfs.get("diff_ids"), list) or len(rootfs["diff_ids"]) != len(layers)):
                fail("OCI_PLATFORM_OR_ROOTFS_INVALID")
            total = 0
            for layer, diff in zip(layers, rootfs["diff_ids"]):
                with gzip.GzipFile(fileobj=archive.extractfile(files["blobs/sha256/" + layer["digest"][7:]][2])) as decoded:
                    actual, size = _hash_stream(decoded, limits.layer_bytes)
                total += size
                if actual != diff:
                    fail("OCI_DIFFID_MISMATCH")
                if total > limits.total_layer_bytes:
                    fail("IMAGE_RESOURCE_LIMIT")
            # Iteration leaves the first zero end block consumed. Validate the
            # remaining physical tail independently from earlier random reads.
            end = max(m.offset_data + ((m.size + 511) // 512) * 512 for _, _, m in files.values())
            handle.seek(end)
            tail_size = 0
            while tail := handle.read(1024 * 1024):
                tail_size += len(tail)
                if tail.strip(b"\x00"):
                    fail("OCI_ARCHIVE_TRAILING_DATA")
            if tail_size < 1024:
                fail("OCI_ARCHIVE_TRAILING_DATA")
        if before != _snapshot(handle):
            fail("OCI_SOURCE_CHANGED")
    return {"manifest_digest": expected_digest, "config_digest": config["digest"],
            "reference": reference, "import_name": digest_reference(reference), "layer_count": len(layers)}


def verify_oci_pack(root, images, *, limits=Limits()):
    _images(images)
    root = _safe_root(root)
    if (root / ".incomplete").exists():
        fail("OCI_PACK_INCOMPLETE")
    _file(root / "pack.json")
    value = _json(_small(root / "pack.json", limits))
    if (not isinstance(value, dict) or set(value) != {"schema", "images", "archives"} or
            value["schema"] != "crawler.oci-pack.v1" or value["images"] != images or
            not isinstance(value["archives"], dict) or set(value["archives"]) != {"postgres", "redis"}):
        fail("OCI_PACK_BINDING_INVALID")
    reports = {}
    for role in ("postgres", "redis"):
        row = value["archives"][role]
        if (not isinstance(row, dict) or set(row) != {"archive", "sha256", "bytes"} or
                row["archive"] != role + ".oci.tar" or type(row["bytes"]) is not int or row["bytes"] <= 0):
            fail("OCI_PACK_BINDING_INVALID")
        path = root / row["archive"]
        _file(path)
        with path.open("rb") as handle:
            digest, size = _hash_stream(handle, limits.archive_bytes)
        if (digest[7:], size) != (row["sha256"], row["bytes"]):
            fail("OCI_ARCHIVE_HASH_MISMATCH")
        reports[role] = _verify_archive(path, images["images"][role]["reference"], limits)
    return {"schema": "crawler.oci-verification.v1", "pass": True, "assets": reports,
            "docker_accessed": False, "existing_tags_modified": False, "deployment_ready": False,
            "publisher_authentication_verified": False}
