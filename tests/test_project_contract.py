"""S1-A positive/negative regression: local files only; no remote hosts."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

CODE = Path(__file__).resolve().parents[1]
ROOT = CODE.parent
FIXTURES = Path(__file__).resolve().parent / "fixtures"
sys.path.insert(0, str(CODE / "src"))

import yaml
from crawler_contracts import CONFIG_VERSION, ContractError, ProfileCatalog, SchemaCatalog, normalize_project_yaml
from crawler_contracts.project import MAX_CONFIG_BYTES
from crawler_contracts.schema import SCHEMA_DIR, load_json


class ProjectContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.schemas = SchemaCatalog()

    def setUp(self):
        self.text = (FIXTURES / "project.yaml").read_text(encoding="utf-8")
        self.source = load_json(FIXTURES / "source.json")
        self.runtimes = load_json(FIXTURES / "runtimes.json")
        self.browsers = load_json(FIXTURES / "browsers.json")

    def catalog(self):
        return ProfileCatalog(self.runtimes, self.browsers, schemas=self.schemas)

    def normalize(self, config=None, text=None, profiles=None):
        return normalize_project_yaml(
            text if text is not None else (self.text if config is None else yaml.safe_dump(config)),
            source=self.source, profiles=profiles if profiles is not None else self.catalog())

    def config(self):
        return yaml.safe_load(self.text)

    def assert_reject(self, code, call, path=None, keyword=None):
        with self.assertRaises(ContractError) as raised:
            call()
        error = raised.exception
        self.assertEqual(error.code, code)
        if path is not None:
            self.assertEqual(error.path, path)
        if keyword is not None:
            self.assertEqual(error.keyword, keyword)

    def test_zip_yaml_normalizes_to_existing_project_schema(self):
        result = self.normalize()
        self.schemas.validate("project", result["project"])
        self.assertEqual(result["contract_version"], CONFIG_VERSION)
        self.assertEqual(result["project_type"], "python")
        self.assertEqual(result["project"]["source"], self.source)
        self.assertNotIn("type", result["project"])
        self.assertNotIn("schema", result["project"])
        self.assertEqual(len(result["config_sha256"]), 64)

    def test_git_source_is_explicit_and_hash_is_lowercase(self):
        self.source = {"kind": "git", "git_url": "https://example.test/project.git", "ref": "abc123",
                       "sha256": "A" * 64}
        self.assertEqual(self.normalize()["project"]["source"]["sha256"], "a" * 64)
        self.assertEqual(self.source["sha256"], "A" * 64)  # caller input untouched

    def test_v1_default_and_type_hint_are_explicit(self):
        config = self.config()
        del config["schema"]
        self.assertEqual(self.normalize(config), self.normalize())
        del config["type"]
        self.assertIsNone(self.normalize(config)["project_type"])

    def test_canonical_config_hash_ignores_order_comments_and_source(self):
        first = self.normalize()
        config = dict(reversed(list(self.config().items())))
        reordered = self.normalize(text="# comment\n" + yaml.safe_dump(config, sort_keys=False))
        self.assertEqual(first, reordered)
        self.source["artifact_id"] = "other-artifact"
        other = self.normalize()
        self.assertEqual(first["config_sha256"], other["config_sha256"])
        self.assertNotEqual(first["project"]["source"], other["project"]["source"])
        config["timeout_sec"] = 61
        self.assertNotEqual(first["config_sha256"], self.normalize(config)["config_sha256"])

    def test_does_not_mutate_yaml_or_profile_inputs(self):
        before = copy.deepcopy((self.source, self.runtimes, self.browsers))
        profiles = self.catalog()
        self.normalize(profiles=profiles)
        self.assertEqual(before, (self.source, self.runtimes, self.browsers))
        self.runtimes[0]["browser_profiles"].clear()
        self.browsers[0]["headful"] = False
        self.normalize(profiles=profiles)  # catalog took its own snapshot

    def test_no_browser_unbound_project_remains_supported(self):
        config = {"name": "plain", "version": "1", "entrypoint": {"mode": "argv", "argv": ["python", "x.py"]}}
        self.normalize(config, profiles=ProfileCatalog([], [], schemas=self.schemas))

    def test_headless_and_shell_positive(self):
        self.browsers[0]["headful"] = False
        config = self.config()
        config["browser"] = {"required": True, "mode": "headless", "session": "service"}
        config["entrypoint"] = {"mode": "shell", "command": "echo fixture", "shell": "powershell"}
        self.assertEqual(self.normalize(config)["project"]["browser"]["mode"], "headless")

    def test_schema_and_unknown_fields_rejected(self):
        for key, value, code, path in (
            ("schema", "crawler.project-config.v99", "CONFIG_VERSION_UNSUPPORTED", "/schema"),
            ("source", self.source, "CONFIG_SOURCE_FORBIDDEN", "/source"),
            ("mystery", True, "CONFIG_INVALID", ""),
            ("type", "typo", "CONFIG_INVALID", "/type"),
            ("browser_profile", ["fixture-chrome"], "CONFIG_INVALID", "/browser_profile"),
        ):
            with self.subTest(key=key):
                config = self.config()
                config[key] = value
                self.assert_reject(code, lambda: self.normalize(config), path)

    def test_nested_schema_errors_and_bool_timeout_rejected(self):
        for value in ({"mode": "argv", "argv": []}, {"mode": "argv", "argv": ["x"], "unexpected": 1}):
            config = self.config()
            config["entrypoint"] = value
            self.assert_reject("CONFIG_INVALID", lambda: self.normalize(config), "/entrypoint", "oneOf")
        config = self.config()
        config["timeout_sec"] = True
        self.assert_reject("CONFIG_INVALID", lambda: self.normalize(config), "/timeout_sec", "type")

    def test_invalid_sources_do_not_reach_normalized_output(self):
        for source, keyword in (
            ({"kind": "zip", "sha256": "c" * 64}, "required"),
            ({"kind": "git", "sha256": "c" * 64, "git_url": "bad uri", "ref": "main"}, "format"),
            ({"kind": "zip", "artifact_id": "x", "sha256": "bad"}, "pattern"),
            ({"kind": "other", "sha256": "c" * 64}, "enum"),
        ):
            with self.subTest(source=source):
                self.source = source
                self.assert_reject("SOURCE_INVALID", self.normalize, keyword=keyword)

    def test_source_discriminator_conflicts_rejected(self):
        self.source["git_url"] = "https://example.test/project.git"
        self.assert_reject("SOURCE_KIND_FIELDS_CONFLICT", self.normalize, "/source")

    def test_source_non_object_rejected(self):
        self.source = []
        self.assert_reject("SOURCE_INVALID", self.normalize, "/source", "type")

    def test_duplicate_yaml_keys_root_and_nested_rejected(self):
        for text in (self.text + "name: second\n", "entrypoint:\n  mode: argv\n  mode: shell\n"):
            self.assert_reject("YAML_DUPLICATE_KEY", lambda: self.normalize(text=text))

    def test_yaml_non_objects_multiple_docs_and_unsafe_tags_rejected(self):
        for text, code in (("", "YAML_ROOT_NOT_OBJECT"), ("[]", "YAML_ROOT_NOT_OBJECT"),
                           ("null", "YAML_ROOT_NOT_OBJECT"), ("a: 1\n---\na: 2", "YAML_INVALID"),
                           ("a: !!python/object:builtins.object {}", "YAML_INVALID"),
                           ("a: !!int not-an-integer", "YAML_INVALID"),
                           ("a: !!float not-a-number", "YAML_INVALID"),
                           ("a: !!timestamp not-a-date", "YAML_INVALID"),
                           ("a: [", "YAML_INVALID"), ("1: value", "YAML_KEY_NOT_STRING")):
            with self.subTest(text=text):
                self.assert_reject(code, lambda: self.normalize(text=text))

    def test_yaml_alias_and_merge_rejected(self):
        for text in ("a: &a 1\nb: *a", "a: &a {name: x}\nb: {<<: *a}", "a: *undefined"):
            self.assert_reject("YAML_ALIAS_FORBIDDEN", lambda: self.normalize(text=text))

    def test_non_json_yaml_scalars_rejected(self):
        for scalar in (".nan", ".inf", "-.inf", "!!binary SGVsbG8=", "!!set {a: null}", '"\\uD800"'):
            with self.subTest(scalar=scalar):
                self.assert_reject("YAML_SCALAR_INVALID", lambda: self.normalize(text="a: " + scalar), "/a")

    def test_yaml_resource_bounds(self):
        for text in ("#" * (MAX_CONFIG_BYTES + 1), "a: " + "[" * 33 + "0" + "]" * 33,
                     "a: [" + ",".join("0" for _ in range(10001)) + "]"):
            self.assert_reject("YAML_LIMIT_EXCEEDED", lambda: self.normalize(text=text))

    def test_date_version_remains_string(self):
        result = self.normalize(text=self.text.replace('"2026.10.23.1"', "2026-10-23"))
        self.assertEqual(result["project"]["version"], "2026-10-23")

    def test_profiles_shape_and_duplicate_ids_rejected(self):
        for profiles, name in ((self.runtimes, "runtime"), (self.browsers, "browser")):
            profiles.append(copy.deepcopy(profiles[0]))
            self.assert_reject("PROFILE_DUPLICATE_ID", self.catalog, f"/{name}s/1/" +
                               ("profile_id" if name == "runtime" else "browser_id"))
            profiles.pop()
        self.runtimes[0] = "not an object"
        self.assert_reject("PROFILE_INVALID", self.catalog, "/runtimes/0", "type")

    def test_profiles_unknown_keys_and_singular_runtime_browser_rejected(self):
        self.runtimes[0]["browser_profile"] = "fixture-chrome"
        self.assert_reject("PROFILE_INVALID", self.catalog, "/runtimes/0", "additionalProperties")

    def test_all_runtime_browser_references_are_checked(self):
        self.runtimes[0]["browser_profiles"] = ["missing"]
        self.assert_reject("BROWSER_NOT_FOUND", self.catalog, "/runtimes/fixture-win2016-python-node/browser_profiles/0")

    def test_catalog_platform_mismatch_rejected(self):
        self.runtimes[0]["os"] = "linux"
        self.assert_reject("PROFILE_PLATFORM_MISMATCH", self.catalog,
                           "/runtimes/fixture-win2016-python-node/browser_profiles/0")

    def test_selected_runtime_and_browser_must_exist(self):
        config = self.config()
        config["runtime_profile"] = "missing"
        self.assert_reject("RUNTIME_NOT_FOUND", lambda: self.normalize(config), "/runtime_profile")
        config = self.config()
        config["browser_profile"] = "missing"
        self.assert_reject("BROWSER_NOT_FOUND", lambda: self.normalize(config), "/browser_profile")

    def test_selected_browser_requires_runtime_and_membership(self):
        config = self.config()
        del config["runtime_profile"]
        self.assert_reject("RUNTIME_PROFILE_REQUIRED", lambda: self.normalize(config), "/runtime_profile")
        self.runtimes[0]["browser_profiles"] = []
        self.assert_reject("BROWSER_NOT_IN_RUNTIME", self.normalize, "/browser_profile")

    def test_worker_platform_browser_kind_and_mode_must_match(self):
        for field, value in (("os", "linux"), ("arch", "arm64")):
            config = self.config()
            config["worker_selector"][field] = value
            self.assert_reject("WORKER_PLATFORM_MISMATCH", lambda: self.normalize(config), "/worker_selector/" + field)
        config = self.config()
        config["worker_selector"]["browser"] = "cloakbrowser"
        self.assert_reject("BROWSER_KIND_MISMATCH", lambda: self.normalize(config), "/worker_selector/browser")
        config["worker_selector"]["browser"] = "chrome"
        config["browser"] = {"mode": "headless", "session": "service"}
        self.assert_reject("BROWSER_MODE_MISMATCH", lambda: self.normalize(config), "/browser/mode")

    def test_browser_required_and_headful_require_single_profile(self):
        config = self.config()
        del config["browser_profile"]
        self.assert_reject("BROWSER_PROFILE_REQUIRED", lambda: self.normalize(config), "/browser_profile")
        config["browser"] = {"required": True, "mode": "headless"}
        self.assert_reject("BROWSER_PROFILE_REQUIRED", lambda: self.normalize(config), "/browser_profile")

    def test_headful_profile_does_not_silently_infer_interactive_session(self):
        config = self.config()
        del config["browser"]
        self.assert_reject("INTERACTIVE_SESSION_REQUIRED", lambda: self.normalize(config), "/browser")
        self.runtimes[0]["labels"] = ["windows"]
        self.assert_reject("INTERACTIVE_CAPABILITY_REQUIRED", self.normalize, "/runtime_profile")

    def test_original_headful_session_schema_stays_in_force(self):
        config = self.config()
        config["browser"]["session"] = "service"
        self.assert_reject("CONFIG_INVALID", lambda: self.normalize(config))
        config = self.config()
        config["worker_selector"]["interactive"] = False
        self.assert_reject("CONFIG_INVALID", lambda: self.normalize(config))

    def test_task_and_project_share_profile_binding_semantics(self):
        project = self.normalize()["project"]
        task = load_json(SCHEMA_DIR / "fixtures/task.valid.json")
        for key in ("runtime_profile", "browser_profile", "worker_selector", "browser"):
            task[key] = project[key]
        self.catalog().validate_task(task)
        task["browser_profile"] = "missing"
        self.assert_reject("BROWSER_NOT_FOUND", lambda: self.catalog().validate_task(task), "/browser_profile")
        task["browser_profile"] = ["fixture-chrome"]
        self.assert_reject("SCHEMA_INVALID", lambda: self.catalog().validate_task(task), "/browser_profile", "type")

    def test_no_secret_values_in_error_strings(self):
        secret = "fixture-do-not-echo"
        config = self.config()
        config["name"] = secret + "?"
        try:
            self.normalize(config)
        except ContractError as error:
            self.assertNotIn(secret, str(error))
        else:
            self.fail("invalid name accepted")

    def test_new_catalog_preserves_all_existing_54_schema_cases(self):
        cases = load_json(SCHEMA_DIR / "fixtures/manifest.json")
        self.assertEqual(len(cases), 54)
        for case in cases:
            with self.subTest(case=case["name"]):
                value = load_json(SCHEMA_DIR / "fixtures" / case["file"])
                errors = list(self.schemas.validators[case["schema"]].iter_errors(value))
                self.assertEqual(not errors, case["valid"])

    def test_frozen_schema_digests_require_explicit_compatibility_review(self):
        lock = load_json(CODE / "contracts.lock.json")
        self.assertEqual(lock["config_contract"], CONFIG_VERSION)
        self.assertEqual(set(lock["schemas"]), {name + ".schema.json" for name in
                                               ("task", "event", "runtime", "browser", "project")})
        for name, digest in lock["schemas"].items():
            self.assertEqual(hashlib.sha256((SCHEMA_DIR / name).read_bytes()).hexdigest(), digest, name)

    def test_architecture_yaml_example_uses_the_same_entrypoint(self):
        arch_path = ROOT / "爬虫监控平台架构设计.md"
        if not arch_path.is_file():
            self.skipTest("monorepo architecture document not packaged in standalone release")
        architecture = arch_path.read_text(encoding="utf-8")
        example = architecture.split("name: news-crawler\n", 1)[1].split("```", 1)[0]
        text = "name: news-crawler\n" + example
        config = yaml.safe_load(text)
        self.runtimes[0]["profile_id"] = config["runtime_profile"]
        self.runtimes[0]["browser_profiles"] = [config["browser_profile"]]
        self.browsers[0]["browser_id"] = config["browser_profile"]
        self.browsers[0]["kind"] = "cloakbrowser"
        self.assertEqual(self.normalize(text=text)["project_type"], "scrapy")

    def test_json_loader_duplicate_and_nonfinite_rejected(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "metadata.json"
            for text, code in (('{"key":1,"key":2}', "JSON_DUPLICATE_KEY"),
                               ('{"seq":NaN}', "JSON_NONFINITE"), ('[', "JSON_INVALID")):
                path.write_text(text, encoding="utf-8")
                self.assert_reject(code, lambda: load_json(path))

    def test_required_formats_cannot_silently_disable(self):
        with patch("crawler_contracts.schema.FormatChecker.conforms", return_value=True):
            self.assert_reject("FORMAT_CHECKER_INACTIVE", SchemaCatalog)

    def test_unknown_ref_is_never_retrieved(self):
        validator = self.schemas.validators["project"].evolve(schema={"$ref": "https://example.test/unknown.json"})
        with self.assertRaises(Exception) as raised:
            list(validator.iter_errors({}))
        # jsonschema wraps referencing errors; its private wrapper class name is
        # not part of this contract. Assert the actual refusal and target URI.
        self.assertIn("Unresolvable", str(raised.exception))
        self.assertIn("https://example.test/unknown.json", str(raised.exception))

    def cli(self, config_path):
        return subprocess.run([sys.executable, "-X", "utf8", str(CODE / "normalize_project.py"),
                               "--config", str(config_path), "--source", str(FIXTURES / "source.json"),
                               "--runtimes", str(FIXTURES / "runtimes.json"),
                               "--browsers", str(FIXTURES / "browsers.json")],
                              capture_output=True, text=True, encoding="utf-8", check=False)

    def test_cli_positive_json_output(self):
        completed = self.cli(FIXTURES / "project.yaml")
        self.assertEqual(completed.returncode, 0, completed.stderr)
        self.assertEqual(json.loads(completed.stdout), self.normalize())

    def test_cli_negative_exit_and_no_partial_output(self):
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "拒绝.yaml"
            for text, code in ((self.text + "source: {secret: fixture-do-not-echo}\n", "CONFIG_SOURCE_FORBIDDEN"),
                               ("a: !!int fixture-do-not-echo", "YAML_INVALID"),
                               ("a: [fixture-do-not-echo", "YAML_INVALID")):
                with self.subTest(code=code):
                    path.write_text(text, encoding="utf-8")
                    completed = self.cli(path)
                    self.assertEqual(completed.returncode, 1)
                    self.assertEqual(completed.stdout, "")
                    self.assertEqual(json.loads(completed.stderr)["code"], code)
                    self.assertNotIn("fixture-do-not-echo", completed.stderr)

    def test_cli_missing_input_exit_2(self):
        completed = self.cli(FIXTURES / "does-not-exist.yaml")
        self.assertEqual(completed.returncode, 2)
        self.assertEqual(json.loads(completed.stderr)["code"], "INPUT_UNREADABLE")


if __name__ == "__main__":
    unittest.main(verbosity=2)
