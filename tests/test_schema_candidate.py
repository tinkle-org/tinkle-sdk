"""Isolated candidate checks without Buf, Cargo, or network; cfg checks use rustc."""

from contextlib import redirect_stdout
import io
import json
import os
from pathlib import Path
import runpy
import shutil
import subprocess
import sys
import tempfile
import tomllib
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]


class SchemaCandidateTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve() / "repo"
        self.output = self.root.parent / "candidate"
        self.schema = self.root.parent / "schema"
        self.schema.mkdir()
        members = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["members"]
        for name in (*members, "scripts", ".cargo"):
            (self.root / name).mkdir(parents=True)
        self.script = self.root / "scripts/schema-candidate.py"
        shutil.copy2(ROOT / "scripts/schema-candidate.py", self.script)
        for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
            shutil.copy2(ROOT / name, self.root / name)
        (self.root / ".cargo/config.toml").write_text("")

    def generate(self, stale_crate=None, fail_command=False, room_queries=False,
                 omit_output=None, local_crate=None, offline_boosts=False):
        """Run the candidate helper on disposable fixtures with Buf and Cargo mocked."""
        commands = []
        def record(command, **kwargs):
            # Keep only assertions about owned overrides, never a diagnostic copy of the env.
            env = kwargs.pop("env", {})
            options = {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "1",
                       "MEDIA_CONTRACT": "singular-thumbnail-compact-wire-reset-v2", "ROOM_QUERIES": "1",
                       "BOOST_REJECTION": "1"}
            kwargs["offline"] = env.get("CARGO_NET_OFFLINE") == "true"
            kwargs["fixture"] = env.get("TINKLE_BOOST_FIXTURE") == str(self.output / "boost-fixture")
            for name, expected in options.items():
                key = "TINKLE_SCHEMA_CANDIDATE_" + name
                if key in env:
                    kwargs[name] = env[key] == expected
            commands.append((command, kwargs))

        def run(command, **kwargs):
            record(command, **kwargs)
            if command[:2] == ["buf", "build"] and omit_output != "descriptor":
                Path(command[-1]).write_bytes(b"descriptor")
            elif command[:2] == ["buf", "generate"] and omit_output != "prost":
                path = self.output / "prost-candidate/src/tinkle/v1/tinkle.v1.rs"
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("generated proto")
            elif command == ["true"] and fail_command:
                raise subprocess.CalledProcessError(1, command)
            return subprocess.CompletedProcess(command, 0)

        packages = [{"name": "tinkle-org_schema_community_neoeinstein-prost",
                     "manifest_path": str(self.output / "prost-candidate/Cargo.toml")}]
        packages += [{"name": name, "id": name, "version": "1.0.0-rc.8" if name == stale_crate else "1.0.0-rc.12",
                      "source": None if name == local_crate else "registry+https://github.com/rust-lang/crates.io-index"}
                     for name in ("syntra-core", "syntra-runtime", "syntra-net")]
        metadata = {"packages": packages, "resolve": {"nodes": [{"id": "syntra-net", "features": ["managed", "media", "reconnect", "tcp"]}]}}

        def check_output(command, **kwargs):
            record(command, **kwargs)
            return json.dumps(metadata).encode()

        args = [str(self.script), "--schema", str(self.schema), "--output", str(self.output), "--async-actions"]
        if room_queries:
            args.append("--room-queries")
        if offline_boosts:
            args.append("--offline-boosts")
        with patch.object(sys, "argv", [*args, "--", "true"]), \
                patch("subprocess.run", side_effect=run), \
                patch("subprocess.check_output", side_effect=check_output), \
                redirect_stdout(io.StringIO()):
            runpy.run_path(str(self.script), run_name="__main__")
        return commands

    def test_offline_contract_is_explicit_and_never_calls_remote_generation(self):
        def generate(root, output, descriptor, crate, package, pin, env):
            self.assertEqual(descriptor.read_bytes(), b"descriptor")
            self.assertEqual(env["CARGO_NET_OFFLINE"], "true")
            path = crate / "src/tinkle/v1/tinkle.v1.rs"
            path.parent.mkdir(parents=True)
            path.write_text("matched")
            return {"plugin": "local:verified-prost-delta"}

        with patch.dict(sys.modules, {"offline_boosts": types.SimpleNamespace(generate=generate)}):
            commands = self.generate(room_queries=True, offline_boosts=True)
        self.assertEqual([c[:2] for c, _ in commands if c[0] == "buf"], [["buf", "build"]])
        self.assertIn("--as-file-descriptor-set", commands[0][0])
        self.assertTrue(all(flags["offline"] for _, flags in commands))
        self.assertTrue(all(flags["BOOST_REJECTION"] and flags["fixture"]
                            for cmd, flags in commands if cmd[0] == "cargo"))
        self.assertTrue(any("service_catalog" in cmd for cmd, _ in commands))
        self.assertFalse((self.output / "buf.gen.yaml").exists())

    def test_general_generation_never_inherits_rejection_or_fixture(self):
        with patch.dict(os.environ, {"TINKLE_SCHEMA_CANDIDATE_BOOST_REJECTION": "1",
                                     "TINKLE_BOOST_FIXTURE": str(self.output / "boost-fixture")}):
            for _, flags in self.generate(room_queries=True):
                self.assertNotIn("BOOST_REJECTION", flags)
                self.assertFalse(flags["fixture"])
        template = (self.output / "buf.gen.yaml").read_text()
        self.assertIn("local: protoc-gen-prost", template)
        self.assertNotIn("remote:", template)

    def test_offline_mode_rejects_shadowed_well_known_types_before_build(self):
        shadow = self.schema / "google/protobuf/empty.proto"
        shadow.parent.mkdir(parents=True)
        shadow.write_text('syntax = "proto3";')
        with self.assertRaisesRegex(SystemExit, "outside tinkle/v1"):
            self.generate(room_queries=True, offline_boosts=True)
        self.assertFalse((self.output / "candidate.json").exists())

    def test_async_actions_capability_is_explicit_and_isolated(self):
        commands = self.generate()
        self.assertTrue(commands[-1][1].get("ASYNC_ACTIONS"))
        evidence = json.loads((self.output / "candidate.json").read_text())
        self.assertTrue(evidence["async_actions"])
        self.assertEqual(evidence["media_contract"], "singular-thumbnail-compact-wire-reset-v2")
        self.assertTrue(commands[-1][1].get("MEDIA_CONTRACT"))

    def test_reset_identity_overrides_stale_environment(self):
        with patch.dict("os.environ", {
            "TINKLE_SCHEMA_CANDIDATE_WIRE_ID": "stale-candidate",
            "TINKLE_SCHEMA_CANDIDATE_MEDIA_CONTRACT": "singular-thumbnail-v1",
        }):
            commands = self.generate()
        evidence = json.loads((self.output / "candidate.json").read_text())
        self.assertEqual(evidence["wire_identity"], "compact-wire-reset-v2")
        for command, options in commands:
            if command[0] != "buf":
                self.assertTrue(options.get("WIRE_ID"), f"wrong wire identity for {command[:2]}")

    def test_room_queries_require_candidate_opt_in(self):
        key = "TINKLE_SCHEMA_CANDIDATE_ROOM_QUERIES"
        with patch.dict(os.environ, {key: "1"}):
            for command, options in self.generate():
                self.assertNotIn("ROOM_QUERIES", options, f"unexpected opt-in for {command[:2]}")
        commands = self.generate(room_queries=True)
        for command, options in commands:
            if command[0] != "buf":
                self.assertTrue(options.get("ROOM_QUERIES"), f"missing opt-in for {command[:2]}")
        self.assertTrue(json.loads((self.output / "candidate.json").read_text())["room_queries"])

    def test_generator_uses_one_isolated_source_snapshot(self):
        """Both generation operations consume the same frozen source, never the live checkout."""
        (self.schema / "media.proto").write_text("source before generation")
        commands = self.generate()
        inputs = [command[2] for command, _ in commands if command[:2] in (["buf", "build"], ["buf", "generate"])]
        self.assertEqual(inputs, [str(self.output / "schema-source")] * 2)
        self.assertEqual((self.output / "schema-source/media.proto").read_text(), "source before generation")

    def test_source_hash_and_snapshot_exclude_build_and_git_directories(self):
        """Ignored protos/configs are neither traversed for hashing nor copied into generation."""
        (self.schema / "media.proto").write_text("included source")
        (self.schema / "buf.yaml").write_text("included config")
        self.generate()
        before = json.loads((self.output / "candidate.json").read_text())["schema_source_sha256"]
        for parent in (self.schema, self.schema / "nested"):
            for name in (".git", "node_modules", "target", "__pycache__"):
                ignored = parent / name
                ignored.mkdir(parents=True)
                (ignored / "excluded.proto").write_text("not a generation input")
                (ignored / "buf.yaml").write_text("not a generation config")
        original_read = Path.read_bytes

        def read_input(path):
            """Fail if hashing attempts to read any ignored schema input."""
            if path.is_relative_to(self.schema):
                self.assertFalse(set(path.relative_to(self.schema).parts) & {
                    ".git", "node_modules", "target", "__pycache__"
                })
            return original_read(path)

        with patch.object(Path, "read_bytes", read_input):
            self.generate()
        evidence = json.loads((self.output / "candidate.json").read_text())
        self.assertEqual(evidence["schema_source_sha256"], before)
        snapshot = self.output / "schema-source"
        self.assertEqual((snapshot / "media.proto").read_text(), "included source")
        self.assertEqual((snapshot / "buf.yaml").read_text(), "included config")
        for parent in (snapshot, snapshot / "nested"):
            for name in (".git", "node_modules", "target", "__pycache__"):
                self.assertFalse((parent / name).exists())
        (self.schema / "media.proto").write_text("changed included source")
        self.generate()
        self.assertNotEqual(
            json.loads((self.output / "candidate.json").read_text())["schema_source_sha256"], before
        )

    def test_candidate_requires_explicit_actions_before_creating_output(self):
        stderr = io.StringIO()
        with patch.dict("os.environ", {"TINKLE_SCHEMA_CANDIDATE_ASYNC_ACTIONS": "1"}), \
                patch.object(sys, "argv", [str(self.script), "--output", str(self.output)]), \
                patch("subprocess.run") as invoke, patch.object(sys, "stderr", stderr):
            with self.assertRaises(SystemExit) as error:
                runpy.run_path(str(self.script), run_name="__main__")
            self.assertEqual(error.exception.code, 2)
            self.assertIn("required: --async-actions", stderr.getvalue())
            invoke.assert_not_called()
        self.assertFalse(self.output.exists())

    def test_repeat_copy_removes_deleted_sources(self):
        workspace = self.output / "workspace"
        workspace.mkdir(parents=True)
        stale = workspace / "deleted.rs"
        stale.write_text("stale")
        self.generate()
        self.assertFalse(stale.exists())

    def test_missing_source_retires_prior_success_before_generation(self):
        self.generate()
        self.assertTrue((self.output / "candidate.json").is_file())
        self.schema.rmdir()
        with self.assertRaisesRegex(SystemExit, "schema directory is missing"):
            self.generate()
        self.assertFalse((self.output / "candidate.json").exists())

    def test_repeat_generation_cannot_use_stale_outputs(self):
        for omitted in ("descriptor", "prost"):
            with self.subTest(omitted=omitted):
                self.generate()
                with self.assertRaisesRegex(SystemExit, "candidate .* did not produce"):
                    self.generate(omit_output=omitted)
                self.assertFalse((self.output / "candidate.json").exists())

    def test_candidate_runs_in_isolated_workspace_without_changing_source_pins(self):
        originals = {name: (self.root / name).read_bytes() for name in ("Cargo.toml", "Cargo.lock")}
        commands = self.generate()
        command, options = commands[-1]
        self.assertEqual(command, ["true"])
        self.assertEqual(options["cwd"], self.output / "workspace")
        self.assertTrue(options["check"])
        self.assertEqual((self.output / "prost-candidate/src/public.binpb").read_bytes(), b"descriptor")
        evidence = json.loads((self.output / "candidate.json").read_text())
        self.assertEqual(evidence["workspace"], str(self.output / "workspace"))
        for name, content in originals.items():
            self.assertEqual((self.root / name).read_bytes(), content)

    def test_candidate_copies_member_manifests_and_shared_cfg(self):
        members = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["members"]
        inputs = [Path(member) / "Cargo.toml" for member in members]
        inputs.append(Path("scripts/schema-cfg.rs"))
        for path in inputs:
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(ROOT / path, self.root / path)
        for unrelated in ("crates/not-a-member/Cargo.toml", "bindings/apple/Package.swift"):
            path = self.root / unrelated
            path.parent.mkdir(parents=True)
            path.touch()

        self.generate()

        workspace = self.output / "workspace"
        self.assertFalse((workspace / "crates/not-a-member").exists())
        self.assertFalse((workspace / "bindings/apple").exists())
        for path in inputs:
            self.assertEqual((workspace / path).read_bytes(), (ROOT / path).read_bytes())
        for member in members:
            crate = workspace / member
            manifest = tomllib.loads((crate / "Cargo.toml").read_text())
            self.assertEqual((crate / manifest["package"]["build"]).resolve(),
                             workspace / "scripts/schema-cfg.rs")

    def test_command_failure_propagates(self):
        self.generate()
        with self.assertRaises(subprocess.CalledProcessError):
            self.generate(fail_command=True)
        self.assertFalse((self.output / "candidate.json").exists())

    def test_dependency_pin_is_enforced(self):
        for name in ("syntra-core", "syntra-runtime", "syntra-net"):
            for use_local in (False, True):
                with self.subTest(crate=name, use_local=use_local):
                    with self.assertRaisesRegex(SystemExit, r"exact published Syntra rc\.12"):
                        self.generate(stale_crate=None if use_local else name,
                                      local_crate=name if use_local else None)
                    self.assertFalse((self.output / "candidate.json").exists())

    def test_output_cannot_overwrite_sources_or_repository_ancestors(self):
        for output in (self.root / "crates", self.root / "bindings", self.root / "scripts", self.root.parent):
            with self.subTest(output=output), patch.object(sys, "argv", [
                str(self.script), "--async-actions", "--output", str(output)
            ]), patch("subprocess.run") as invoke:
                with self.assertRaisesRegex(SystemExit, "separate temporary/build directory"):
                    runpy.run_path(str(self.script), run_name="__main__")
                invoke.assert_not_called()


class OfflineBindingTests(unittest.TestCase):
    """Exercise descriptor comparisons without a registry, checkout or compiler."""

    def setUp(self):
        try:
            from scripts import offline_boosts as generator
        except ModuleNotFoundError as error:
            if error.name not in ("google", "google.protobuf"):
                raise
            self.skipTest("Python protobuf is required only for offline generation")
        self.generator = generator
        self.descriptor = generator.pb.FileDescriptorSet()
        for file, name in [("boosts", "ApplyBoostsResponse"), ("channels", "ChannelFull")]:
            entry = self.descriptor.file.add(name=f"tinkle/v1/{file}.proto", package="tinkle.v1")
            entry.message_type.add(name=name)
        wire = ", ".join(f"0x{byte:02x}" for byte in self.descriptor.SerializeToString())
        self.source = ("pub struct ApplyBoostsResponse {\n}\npub struct ChannelFull {\n}\n"
                       f"pub const FILE_DESCRIPTOR_SET: &[u8] = &[{wire}];")
        boosts, channels = self.descriptor.file
        response = boosts.message_type[0]
        stale = generator.pb.DescriptorProto(name="ApplyBoostsStaleFirstExecution")
        stale.field.add(name="request_id", number=1, type=9, label=1, json_name="requestId")
        stale.field.add(name="expected_revision", number=2, type=4, label=1, json_name="expectedRevision")
        response.field.add(name="stale_first_execution", number=4, label=1, type=11,
                           type_name=".tinkle.v1.ApplyBoostsStaleFirstExecution", json_name="staleFirstExecution")
        boosts.message_type.insert(0, stale)
        channels.message_type[0].field.add(name="usernames", number=13, type=11, label=1,
                                           type_name=".tinkle.v1.ChannelUsernames", json_name="usernames")
        names = channels.message_type.add(name="ChannelUsernames")
        names.field.add(name="revision", number=1, type=4, label=1, json_name="revision")
        names.field.add(name="assignments", number=2, type=11, label=3,
                        type_name=".tinkle.v1.ChannelUsername", json_name="assignments")
        alias = channels.message_type.add(name="ChannelUsername")
        alias.field.add(name="username", number=1, type=9, label=1, json_name="username")
        alias.oneof_decl.add(name="_active")
        alias.field.add(name="active", number=2, type=8, label=1, json_name="active",
                        proto3_optional=True, oneof_index=0)

    def binding(self):
        return self.generator.rust_binding(self.source, self.descriptor.SerializeToString())

    def test_only_reviewed_descriptor_is_emitted(self):
        rust = self.binding()
        self.assertIn("pub expected_revision: u64,", rust)
        self.assertIn("pub stale_first_execution: ::core::option::Option<ApplyBoostsStaleFirstExecution>", rust)
        self.assertIn("pub active: ::core::option::Option<bool>", rust)
        self.assertNotIn("FILE_DESCRIPTOR_SET", rust)

    def test_rejects_changed_tag_presence_and_unrelated_rpc(self):
        for field, attribute, value in [
            (self.descriptor.file[0].message_type[1].field[0], "number", 5),
            (self.descriptor.file[0].message_type[0].field[1], "type", 3),
            (self.descriptor.file[1].message_type[2].field[1], "proto3_optional", False),
        ]:
            previous = getattr(field, attribute)
            setattr(field, attribute, value)
            with self.assertRaisesRegex(SystemExit, "unreviewed descriptor"):
                self.binding()
            setattr(field, attribute, previous)
        self.descriptor.file[0].service.add(name="OtherService")
        with self.assertRaisesRegex(SystemExit, "unreviewed descriptor"):
            self.binding()


class SchemaCfgTests(unittest.TestCase):
    """Run the real shared build script to verify fail-closed capability combinations."""

    @classmethod
    def setUpClass(cls):
        """Compile once without Cargo or dependency resolution."""
        cls.temp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.temp.cleanup)
        cls.binary = Path(cls.temp.name) / "schema-cfg"
        subprocess.run(["rustc", str(ROOT / "scripts/schema-cfg.rs"), "-o", str(cls.binary)], check=True)

    def configure(self, **variables):
        """Do not inherit candidate flags from the test runner."""
        env = {"TINKLE_SCHEMA_CANDIDATE_" + key: value for key, value in variables.items()}
        return subprocess.run([str(self.binary)], env=env, capture_output=True, text=True)

    def test_published_and_explicit_candidate_have_same_contract(self):
        """Selecting a registry or isolated source does not change the wire contract."""
        published = self.configure()
        self.assertEqual(published.returncode, 0, published.stderr)
        self.assertIn("cargo:rustc-env=TINKLE_SCHEMA_WIRE_ID=compact-wire-reset-v2", published.stdout)
        self.assertIn("cargo:rustc-cfg=tinkle_schema_candidate", published.stdout)
        self.assertIn("cargo:rustc-cfg=tinkle_async_actions", published.stdout)
        candidate = self.configure(WIRE_ID="compact-wire-reset-v2", ASYNC_ACTIONS="1",
                                   MEDIA_CONTRACT="singular-thumbnail-compact-wire-reset-v2")
        self.assertEqual(candidate.returncode, 0, candidate.stderr)
        self.assertNotIn("cargo:rustc-cfg=tinkle_room_queries", candidate.stdout)
        self.assertIn("cargo:rustc-cfg=tinkle_async_actions", candidate.stdout)
        self.assertIn("cargo:rustc-cfg=tinkle_schema_candidate", candidate.stdout)
        self.assertIn("cargo:rustc-env=TINKLE_SCHEMA_WIRE_ID=compact-wire-reset-v2", candidate.stdout)

    def test_invalid_or_incomplete_build_flags_fail_closed(self):
        """Typos and the previous candidate capability cannot fall back to published identity."""
        for variables in (
            {"WIRE_ID": ""}, {"WIRE_ID": "unknown"}, {"ASYNC_ACTIONS": "true"},
            {"ASYNC_ACTIONS": ""}, {"ASYNC_ACTIONS": "1"},
            {"ASYNC_ACTIONS": "1", "MEDIA_CONTRACT": "singular-thumbnail-v1"},
            {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "1"},
            {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "1", "MEDIA_CONTRACT": "singular-thumbnail-v1"},
            {"MEDIA_CONTRACT": "singular-thumbnail-compact-wire-reset-v2"},
            {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "0"},
            {"WIRE_ID": "compact-wire-reset-v1", "ASYNC_ACTIONS": "1", "MEDIA_CONTRACT": "singular-thumbnail-compact-wire-reset-v1"},
        ):
            with self.subTest(variables=variables):
                self.assertNotEqual(self.configure(**variables).returncode, 0)

    def test_room_queries_are_published_or_explicitly_selected_for_candidates(self):
        self.assertIn("cargo:rustc-cfg=tinkle_room_queries", self.configure().stdout)
        self.assertNotEqual(self.configure(ROOM_QUERIES="1").returncode, 0)
        candidate = {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "1",
                     "MEDIA_CONTRACT": "singular-thumbnail-compact-wire-reset-v2"}
        selected = self.configure(**candidate, ROOM_QUERIES="1")
        self.assertEqual(selected.returncode, 0, selected.stderr)
        self.assertIn("cargo:rustc-cfg=tinkle_room_queries", selected.stdout)
        self.assertNotEqual(self.configure(**candidate, ROOM_QUERIES="true").returncode, 0)

    def test_boost_rejection_never_comes_from_the_published_or_partial_contract(self):
        flag = "cargo:rustc-cfg=tinkle_boost_rejection"
        self.assertNotIn(flag, self.configure().stdout)
        self.assertNotEqual(self.configure(BOOST_REJECTION="1").returncode, 0)
        candidate = {"WIRE_ID": "compact-wire-reset-v2", "ASYNC_ACTIONS": "1",
                     "MEDIA_CONTRACT": "singular-thumbnail-compact-wire-reset-v2"}
        self.assertNotEqual(self.configure(**candidate, BOOST_REJECTION="1").returncode, 0)
        candidate["ROOM_QUERIES"] = "1"
        self.assertNotIn(flag, self.configure(**candidate).stdout)
        self.assertIn(flag, self.configure(**candidate, BOOST_REJECTION="1").stdout)
        self.assertNotEqual(self.configure(**candidate, BOOST_REJECTION="true").returncode, 0)

    def test_invalid_flag_diagnostics_do_not_echo_values(self):
        """Test only the intended diagnostic, not environment or raw child output."""
        marker = "synthetic-private-value"
        with patch.dict(os.environ, {"UNRELATED_TEST_CREDENTIAL": marker}):
            result = self.configure(WIRE_ID=marker)
        self.assertNotEqual(result.returncode, 0)
        self.assertTrue("invalid candidate contract" in result.stderr)
        self.assertFalse(marker in result.stdout or marker in result.stderr,
                         "build diagnostics exposed an environment value")

if __name__ == "__main__":
    unittest.main()
