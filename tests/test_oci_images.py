"""Synthetic verified provenance -> immutable digest-only OCI archive."""
import copy
import hashlib
import io
import json
from pathlib import Path
import sys
import tarfile
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(CODE / "src"), str(CODE / "tests")]
from crawler_contracts import ContractError
from crawler_contracts.oci_images import prepare_oci_pack, verify_oci_pack, digest_reference
from crawler_contracts.offline_images import Limits
from offline_image_fixtures import make_asset


class OCIImagesTests(unittest.TestCase):
    def setUp(self):
        cache = CODE / ".cache/oci-tests"
        cache.mkdir(parents=True, exist_ok=True)
        self.tmp = tempfile.TemporaryDirectory(dir=cache)
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.request = {"schema": "crawler.offline-assets.v1", "platform": "linux/amd64", "assets": {
            role: make_asset(self.root / role, role) for role in ("postgres", "redis")}}
        self.output = self.root / "oci"

    def build(self):
        report = prepare_oci_pack(self.request, base_dir=self.root, output=self.output)
        self.images = json.loads((self.output / "pack.json").read_bytes())["images"]
        return report

    def reject(self, code, callback):
        with self.assertRaises(ContractError) as raised:
            callback()
        self.assertEqual(raised.exception.code, code)

    def retar(self, transform):
        path = self.output / "postgres.oci.tar"
        with tarfile.open(path) as source:
            entries = [(m, source.extractfile(m).read()) for m in source]
        entries = transform(entries)
        with tarfile.open(path, "w", format=tarfile.USTAR_FORMAT) as target:
            for member, data in entries:
                member.size = len(data)
                target.addfile(member, io.BytesIO(data))
        manifest = json.loads((self.output / "pack.json").read_bytes())
        manifest["archives"]["postgres"].update(sha256=hashlib.sha256(path.read_bytes()).hexdigest(), bytes=path.stat().st_size)
        (self.output / "pack.json").write_bytes(json.dumps(manifest).encode())

    def test_original_manifest_config_and_layers_preserved_without_tag_annotations(self):
        with patch("subprocess.run") as run:
            report = self.build()
            run.assert_not_called()
        self.assertTrue(report["pass"])
        for role in ("postgres", "redis"):
            spec = self.request["assets"][role]
            original = (Path(spec["root"]) / spec["manifest"]).read_bytes()
            digest = hashlib.sha256(original).hexdigest()
            with tarfile.open(self.output / (role + ".oci.tar")) as source:
                self.assertEqual(source.extractfile("blobs/sha256/" + digest).read(), original)
                index = json.load(source.extractfile("index.json"))
                name = index["manifests"][0]["annotations"]["io.containerd.image.name"]
                self.assertIn("@sha256:", name)
                self.assertNotIn(":17.", name)
                self.assertNotIn(":7.", name)
        self.assertFalse(report["docker_accessed"])

    def test_repeatable_archives_and_existing_output_refusal(self):
        self.build()
        self.reject("OCI_OUTPUT_EXISTS", lambda: prepare_oci_pack(self.request, base_dir=self.root, output=self.output))
        other = self.root / "second"
        prepare_oci_pack(self.request, base_dir=self.root, output=other)
        for role in ("postgres", "redis"):
            self.assertEqual((other / (role + ".oci.tar")).read_bytes(), (self.output / (role + ".oci.tar")).read_bytes())

    def test_incomplete_or_wrong_expected_images_refused(self):
        self.build()
        images = copy.deepcopy(self.images)
        images["images"]["postgres"]["reference"] = images["images"]["postgres"]["reference"][:-1] + "1"
        self.reject("OCI_PACK_BINDING_INVALID", lambda: verify_oci_pack(self.output, images))
        (self.output / ".incomplete").write_bytes(b"pending")
        self.reject("OCI_PACK_INCOMPLETE", lambda: verify_oci_pack(self.output, self.images))

    def test_corrupt_archive_rejected_before_parse(self):
        self.build()
        with (self.output / "postgres.oci.tar").open("ab") as handle:
            handle.write(b"corrupt")
        self.reject("OCI_ARCHIVE_HASH_MISMATCH", lambda: verify_oci_pack(self.output, self.images))

    def test_unauthorized_tag_annotation_refused_even_with_new_archive_hash(self):
        self.build()
        def transform(entries):
            result = []
            for m, data in entries:
                if m.name == "index.json":
                    value = json.loads(data)
                    value["manifests"][0]["annotations"]["io.containerd.image.name"] = "postgres:17.11-alpine3.23"
                    data = json.dumps(value).encode()
                result.append((m, data))
            return result
        self.retar(transform)
        self.reject("OCI_INDEX_BINDING_INVALID", lambda: verify_oci_pack(self.output, self.images))

    def test_traversal_extra_or_duplicate_member_refused(self):
        self.build()
        for name in ("../outside", "unexpected", "index.json"):
            original = (self.output / "postgres.oci.tar").read_bytes()
            def transform(entries):
                member = tarfile.TarInfo(name)
                return [*entries, (member, b"payload")]
            self.retar(transform)
            self.reject("OCI_ARCHIVE_MEMBERS_INVALID", lambda: verify_oci_pack(self.output, self.images))
            (self.output / "postgres.oci.tar").write_bytes(original)

    def test_blob_corruption_rejected_with_forged_outer_hash(self):
        self.build()
        self.retar(lambda entries: [(m, data + b"changed" if m.name.startswith("blobs/") else data) for m, data in entries])
        self.reject("OCI_MANIFEST_DIGEST_MISMATCH", lambda: verify_oci_pack(self.output, self.images))

    def test_source_provenance_corruption_prevents_output_creation(self):
        spec = self.request["assets"]["postgres"]
        (Path(spec["root"]) / spec["manifest"]).write_bytes(b"corrupt")
        self.reject("MANIFEST_DIGEST_MISMATCH", self.build)
        self.assertFalse(self.output.exists())

    def test_output_failure_keeps_incomplete_and_bounded_verification(self):
        with patch("crawler_contracts.oci_images._add", side_effect=OSError("fixture")):
            with self.assertRaises(OSError):
                self.build()
        self.assertTrue((self.output / ".incomplete").exists())

    def test_reference_digest_only_and_invalid_input(self):
        self.assertEqual(digest_reference("docker.io/library/postgres:17.1@sha256:" + "a" * 64), "docker.io/library/postgres@sha256:" + "a" * 64)
        self.reject("OCI_REFERENCE_INVALID", lambda: digest_reference("postgres:latest"))


if __name__ == "__main__":
    unittest.main()
