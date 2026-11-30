"""Metadata/lease contracts; injected helper, no new ZIP parser."""
import hashlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(CODE / "src"))
from crawler_management.projects import ProjectStore
from crawler_management.service import ManagementError


class ProjectUploadStoreTests(unittest.TestCase):
    def setUp(self):
        (CODE / ".cache").mkdir(parents=True, exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=CODE / ".cache")
        self.base = Path(self.temp.name)
        self.root = self.base / "projects"; self.root.mkdir()
        self.staging = self.base / "staging"; self.staging.mkdir()
        self.helper = self.base / "helper.exe"; self.helper.write_bytes(b"fixture")
        with patch.object(ProjectStore, "_call", return_value={"root_verified": True}):
            self.store = ProjectStore(root=self.root, staging_root=self.staging, helper_binary=self.helper,
                helper_sha256=hashlib.sha256(b"fixture").hexdigest(), max_versions=1)

    def tearDown(self):
        self.temp.cleanup()

    def test_cross_process_lease_blocks_second_and_cleans_exception(self):
        with patch.object(self.store, "_call", return_value={"root_verified": True}):
            with self.assertRaisesRegex(RuntimeError, "stop"):
                with self.store.upload("a" * 64) as (path, stream):
                    stream.write(b"partial")
                    self.assertTrue(path.exists())
                    with self.assertRaisesRegex(ManagementError, "MANAGEMENT_UPLOAD_BUSY"):
                        with self.store.upload("b" * 64):
                            pass
                    raise RuntimeError("stop")
        self.assertEqual(list(self.staging.iterdir()), [])

    def test_quota_full_still_allows_digest_replay(self):
        versions = self.root / "versions"; versions.mkdir()
        (versions / ("a" * 64)).mkdir()
        with patch.object(self.store, "_call", return_value={"root_verified": True}):
            with self.store.upload("a" * 64):
                pass
            with self.assertRaisesRegex(ManagementError, "MANAGEMENT_VERSION_QUOTA"):
                with self.store.upload("b" * 64):
                    pass
        self.assertEqual(list(self.staging.iterdir()), [])

    def test_metadata_rejects_host_paths_duplicates_and_limits(self):
        metadata = {"digest": "a" * 64, "file_count": 1, "total_bytes": 1,
            "manifest_sha256": "b" * 64, "files": [{"path": "main.py", "size": 1, "sha256": "c" * 64}]}
        self.assertEqual(ProjectStore._metadata(metadata, "a" * 64), metadata)
        for path in ("../escape", "/root/x", "C:/x", "x\\y", "a//b", "./main.py"):
            bad = dict(metadata, files=[dict(metadata["files"][0], path=path)])
            with self.assertRaises(ManagementError):
                ProjectStore._metadata(bad, "a" * 64)

    def test_archive_preserved_and_corruption_rejected(self):
        raw = b"synthetic-archive-bytes-0123456789"
        sha = hashlib.sha256(raw).hexdigest()
        source = self.base / "source.zip"; source.write_bytes(raw)
        metadata = {"digest": sha}
        with patch.object(self.store, "_call", return_value=metadata):
            self.store.publish(source, sha)
            self.assertEqual((self.root / "archives" / (sha + ".zip")).read_bytes(), raw)
            self.store.publish(source, sha)
            (self.root / "archives" / (sha + ".zip")).write_bytes(b"changed")
            with self.assertRaises(ManagementError):
                self.store.verify(sha)

    def test_archive_only_orphans_enforce_exact_retention_boundary(self):
        archives = self.root / "archives"; archives.mkdir()
        (archives / ("a" * 64 + ".zip")).write_bytes(b"orphan")
        raw = b"other-public-zip-fixture-0123456789"
        sha = hashlib.sha256(raw).hexdigest()
        source = self.base / "source.zip"; source.write_bytes(raw)
        with patch.object(self.store, "_call", return_value={"digest": sha}):
            with self.assertRaisesRegex(ManagementError, "MANAGEMENT_VERSION_QUOTA"):
                self.store.publish(source, sha)
        self.assertEqual(len(list(archives.iterdir())), 1)

    def test_read_archive_returns_verified_bytes_without_path(self):
        raw = b"verified-archive-bytes"
        sha = hashlib.sha256(raw).hexdigest()
        archives = self.root / "archives"; archives.mkdir()
        (archives / (sha + ".zip")).write_bytes(raw)
        self.assertEqual(self.store.read_archive(sha), raw)

    def test_read_archive_rejects_missing_and_tampered_bytes(self):
        with self.assertRaisesRegex(ManagementError, "MANAGEMENT_PROJECT_ARCHIVE_NOT_FOUND"):
            self.store.read_archive("a" * 64)
        raw = b"verified-archive-bytes"
        sha = hashlib.sha256(raw).hexdigest()
        archives = self.root / "archives"; archives.mkdir()
        (archives / (sha + ".zip")).write_bytes(b"tampered")
        with self.assertRaisesRegex(ManagementError, "MANAGEMENT_PROJECT_VERIFICATION_FAILED"):
            self.store.read_archive(sha)
