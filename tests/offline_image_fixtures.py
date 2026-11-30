"""Tiny synthetic Docker-save/OCI-provenance assets; never production locks."""
import gzip
import hashlib
import io
import json
from pathlib import Path
import tarfile


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def encoded(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode()


def tar_bytes(entries, pax=False):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w", format=tarfile.PAX_FORMAT) as archive:
        for name, body, kind in entries:
            member = tarfile.TarInfo(name)
            member.type = kind
            member.size = len(body) if kind in (tarfile.REGTYPE, tarfile.XHDTYPE) else 0
            member.mtime = 0.5 if pax else 0
            if kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
                member.linkname = "../fixture-target"
            archive.addfile(member, io.BytesIO(body))
    return buffer.getvalue()


def make_asset(root: Path, role: str, **options):
    (root / "cache").mkdir(parents=True)
    (root / "provenance").mkdir()
    (root / "images").mkdir()
    version = "17.11-alpine3.23" if role == "postgres" else "7.4.11-alpine3.21"
    image = f"library/{role}:{version}"
    layers = [tar_bytes([(f"file{i}.txt", f"synthetic-{role}-{i}".encode(), tarfile.REGTYPE)]) for i in range(2)]
    diff_ids = [digest(data) for data in layers]
    compressed = [gzip.compress(data, mtime=0) for data in layers]
    if options.get("bad_gzip"):
        compressed[0] = b"not-a-gzip-stream"
    docker = options.get("docker_media", False)
    layer_media = "application/vnd.docker.image.rootfs.diff.tar.gzip" if docker else "application/vnd.oci.image.layer.v1.tar+gzip"
    manifest_media = "application/vnd.docker.distribution.manifest.v2+json" if docker else "application/vnd.oci.image.manifest.v1+json"
    config_media = "application/vnd.docker.container.image.v1+json" if docker else "application/vnd.oci.image.config.v1+json"
    index_media = "application/vnd.docker.distribution.manifest.list.v2+json" if docker else "application/vnd.oci.image.index.v1+json"
    config = {"os": "linux", "architecture": "amd64", "rootfs": {"type": "layers", "diff_ids": diff_ids},
              "config": {"User": "", "Env": ["FIXTURE_SENTINEL=do-not-echo-config-values"]}}
    config.update(options.get("config", {}))
    config_raw = encoded(config)
    config_digest = digest(config_raw)
    descriptors = [{"mediaType": layer_media, "digest": digest(data), "size": len(data)} for data in compressed]
    manifest = {"schemaVersion": 2, "mediaType": manifest_media,
                "config": {"mediaType": config_media, "digest": config_digest, "size": len(config_raw)}, "layers": descriptors}
    if options.get("zstd"):
        manifest["layers"][0]["mediaType"] = "application/vnd.oci.image.layer.v1.tar+zstd"
    if options.get("descriptor_size"):
        manifest["layers"][0]["size"] += 1
    if options.get("descriptor_boolean"):
        manifest["layers"][0]["size"] = True
    manifest_raw = encoded(manifest)
    manifest_digest = digest(manifest_raw)
    target = {"mediaType": manifest_media, "digest": manifest_digest, "size": len(manifest_raw),
              "platform": {"os": "linux", "architecture": "amd64"}}
    index = {"schemaVersion": 2, "mediaType": index_media, "manifests": [target]}
    if options.get("duplicate_platform"):
        index["manifests"].append(dict(target))
    if options.get("wrong_index_binding"):
        target["digest"] = config_digest
    if options.get("wrong_index_size"):
        target["size"] += 1
    index_raw = encoded(index)
    (root / "provenance/index.json").write_bytes(index_raw)
    (root / "provenance/manifest.json").write_bytes(manifest_raw)
    (root / "cache" / config_digest[7:]).write_bytes(config_raw)
    for descriptor, data in zip(descriptors, compressed):
        (root / "cache" / descriptor["digest"][7:]).write_bytes(data)
    config_name = config_digest[7:] + ".json"
    names = [d[7:] + "/layer.tar" for d in diff_ids]
    docker_manifest = [{"Config": config_name, "RepoTags": [options.get("tag", image)],
                        "Layers": list(reversed(names)) if options.get("reverse_layers") else names}]
    if options.get("multiple_images"):
        docker_manifest.append(dict(docker_manifest[0]))
    entries = [(config_name, b'{}' if options.get("wrong_tar_config") else config_raw, tarfile.REGTYPE),
               ("manifest.json", b'{"x":1,"x":2}' if options.get("bad_json") else encoded(docker_manifest), tarfile.REGTYPE)]
    entries.extend((name, body + (b"x" if options.get("wrong_tar_layer") and i == 0 else b""), tarfile.REGTYPE)
                   for i, (name, body) in enumerate(zip(names, layers)))
    if options.get("oci_layout"):
        entries = [("oci-layout", b'{"imageLayoutVersion":"1.0.0"}', tarfile.REGTYPE), ("index.json", index_raw, tarfile.REGTYPE)]
    if options.get("duplicate_member"):
        entries.append(entries[0])
    entries.extend(options.get("extra", []))
    archive_raw = tar_bytes(entries, options.get("pax", False))
    if options.get("trailing_data"):
        archive_raw += b"unexpected-second-archive"
    plain = options.get("plain", False)
    name = options.get("archive_name", f"fixture-{role}.docker.tar" + ("" if plain else ".gz"))
    archive_raw = archive_raw if plain else gzip.compress(archive_raw, mtime=0)
    (root / "images" / name).write_bytes(archive_raw)
    anchor = {"image": image, "platform": "linux/amd64", "index_digest": digest(index_raw),
              "manifest_digest": manifest_digest, "config_digest": config_digest, "diff_ids": config["rootfs"]["diff_ids"],
              "archive": "images/" + name, "sha256": hashlib.sha256(archive_raw).hexdigest(), "bytes": len(archive_raw),
              "layers": descriptors, "source": {"private_note": "fixture-do-not-echo-source-metadata"}}
    (root / "images.lock.json").write_bytes(encoded([anchor]))
    return {"root": str(root), "metadata": "images.lock.json", "index": "provenance/index.json",
            "manifest": "provenance/manifest.json", "blobs": "cache"}
