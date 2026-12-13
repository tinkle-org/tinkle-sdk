"""Producer contract tests: temporary source trees, no Rust or Apple tools."""

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch


REPO_ROOT = Path(__file__).resolve().parents[1]
SCRIPT = REPO_ROOT / 'bindings/apple/apple-artifact.py'
spec = importlib.util.spec_from_file_location('apple_artifact', SCRIPT)
assert spec is not None and spec.loader is not None
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)


class ProducerTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.base = Path(self.temp.name).resolve()
        self.root = self.base / 'source'
        self.root.mkdir()
        subprocess.run(['git', 'init', '-q', str(self.root)], check=True)
        for name in ('Cargo.lock', 'rust-toolchain.toml', '.cargo/config.toml',
                     'bindings/tinkle-sdk-ffi/Cargo.toml', 'bindings/tinkle-sdk-ffi/uniffi.toml',
                     'bindings/apple/build-apple.sh', 'bindings/apple/apple-artifact.py',
                     'bindings/apple/check-ffi.sh', 'bindings/apple/Tests/LinkCheck/main.swift'):
            self.write(name, 'fixture\n')
        for name in ('bindings/apple/Package.swift', 'LICENSE'):
            self.write(name, (REPO_ROOT / name).read_text())
        self.write('Cargo.toml', 'schema = "=0.5.0-20261127075556-4fab2d86d256.2"\n')
        self.write('.gitignore', 'target/\n')
        real_git = producer.git
        def fixture_git(root, *args):
            if args == ('rev-parse', 'HEAD'):
                return b'a' * 40  # No commits, including in the fixture repository.
            return real_git(root, *args)
        self.patcher = patch.object(producer, 'git', fixture_git)
        self.patcher.start()
        self.addCleanup(self.patcher.stop)

    def write(self, name, text):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
        return path

    def test_snapshot_freezes_dirty_and_untracked_inputs(self):
        self.write('bindings/tinkle-sdk-ffi/src/lib.rs', 'pub struct F { a: u64, b: u64 }')
        self.write('target/old.a', 'not source')
        before = producer.source(self.root)
        producer.snapshot(self.root, self.base / 'snapshot', self.base / 'source.json')
        self.assertTrue(before['dirty'])
        self.assertNotIn('target/old.a', before['files'])
        self.assertEqual(before, json.loads((self.base / 'source.json').read_text()))
        self.assertEqual((self.base / 'snapshot/bindings/tinkle-sdk-ffi/src/lib.rs').read_text(),
                         'pub struct F { a: u64, b: u64 }')
        self.write('bindings/tinkle-sdk-ffi/src/lib.rs', 'pub struct F { b: u64, a: u64 }')
        with self.assertRaisesRegex(ValueError, 'Stale'):
            producer.check_source(self.root, before)

    def test_body_lock_config_and_recipe_changes_invalidate(self):
        for name in ('bindings/tinkle-sdk-ffi/src/lib.rs', 'Cargo.lock',
                     '.cargo/config.toml', 'bindings/apple/build-apple.sh', 'bindings/apple/apple-artifact.py',
                     'bindings/apple/check-ffi.sh', 'bindings/apple/Tests/LinkCheck/main.swift',
                     'bindings/apple/Package.swift', 'bindings/tinkle-sdk-ffi/uniffi.toml', 'rust-toolchain.toml'):
            with self.subTest(name=name):
                self.write(name, 'old')
                before = producer.source(self.root)
                self.write(name, 'new')
                with self.assertRaisesRegex(ValueError, 'Stale'):
                    producer.check_source(self.root, before)

    def test_cli_defaults_to_repo_root(self):
        manifest = self.base / 'source.json'
        producer.write_new(manifest, {})
        with patch.object(sys, 'argv', [str(SCRIPT), 'check-source', str(manifest)]), \
                patch.object(producer, 'check_source') as check:
            producer.main()
        check.assert_called_once_with(REPO_ROOT, {})

    def test_shell_rejects_checkout_before_allocating_build_directories(self):
        script = 'bindings/apple/build-apple.sh'
        build = self.write(script, (REPO_ROOT / script).read_text())
        # Stop even valid destinations at the first allocation, before snapshot or build.
        stub = self.write('bin/mktemp', '#!/bin/sh\nexit 42\n')
        stub.chmod(0o755)
        (self.root / 'target').mkdir()
        (self.base / 'alias').symlink_to(self.root / 'bindings/apple')
        (self.base / 'source sibling').mkdir()
        (self.base / 'dangling').symlink_to('missing')
        for dest, status, message in [
            ('source/new', 1, 'outside the SDK checkout'),
            (self.root / 'target/new', 1, 'outside the SDK checkout'),
            ('alias/new', 1, 'outside the SDK checkout'),
            ('alias/../new', 1, 'outside the SDK checkout'),
            ('dangling', 1, 'Refusing to replace'),
            ('source sibling/new', 42, ''),
        ]:
            with self.subTest(dest=dest):
                result = subprocess.run(['bash', build, dest], cwd=self.base, capture_output=True, text=True,
                                        env={'PATH': f'{stub.parent}:/usr/bin:/bin'})
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertIn(message, result.stderr)

    def test_generated_swift_is_ignored_by_source_snapshot(self):
        self.write('.gitignore', (REPO_ROOT / '.gitignore').read_text())
        folder = 'bindings/apple/Sources/TinkleSDK/'
        self.write(folder + 'TinkleSDK.swift', 'generated')
        self.write(folder + 'Other.swift', 'source')
        files = producer.source(self.root)['files']
        self.assertNotIn(folder + 'TinkleSDK.swift', files)
        self.assertIn(folder + 'Other.swift', files)

    def test_old_script_path_is_not_a_required_input_substitute(self):
        old = self.root / 'bindings/swift/build-apple.sh'
        old.parent.mkdir()
        (self.root / 'bindings/apple/build-apple.sh').rename(old)
        with self.assertRaisesRegex(ValueError, 'Missing source input: bindings/apple/build-apple.sh'):
            producer.source(self.root)

    def test_root_package_manifest_is_not_a_required_input_substitute(self):
        (self.root / 'bindings/apple/Package.swift').rename(self.root / 'Package.swift')
        with self.assertRaisesRegex(ValueError, 'Missing source input: bindings/apple/Package.swift'):
            producer.source(self.root)

    def test_deleted_tracked_input_and_executable_bit_invalidate(self):
        path = self.write('scripts/helper.sh', 'exit 0')
        subprocess.run(['git', '-C', str(self.root), 'add', '.'], check=True)
        before = producer.source(self.root)
        path.chmod(0o755)
        self.assertNotEqual(before['sha256'], producer.source(self.root)['sha256'])
        path.unlink()
        self.assertNotIn('scripts/helper.sh', producer.source(self.root)['files'])
        with self.assertRaises(ValueError):
            producer.check_source(self.root, before)

    def test_unstaged_move_captures_only_the_new_path_and_dirty_bytes(self):
        old = 'crates/tinkle-ffi/src/lib.rs'
        new = 'bindings/tinkle-sdk-ffi/src/lib.rs'
        original = self.write(old, 'original')
        subprocess.run(['git', '-C', str(self.root), 'add', '--', old], check=True)
        original.write_text('dirty source')
        before = producer.source(self.root)
        (self.root / new).parent.mkdir(parents=True)
        original.rename(self.root / new)

        producer.snapshot(self.root, self.base / 'snapshot', self.base / 'source.json')

        after = json.loads((self.base / 'source.json').read_text())
        self.assertTrue(after['dirty'])
        self.assertNotIn(old, after['files'])
        self.assertEqual(after['files'][new], before['files'][old])
        self.assertNotEqual(after['sha256'], before['sha256'])
        self.assertEqual((self.base / 'snapshot' / new).read_text(), 'dirty source')
        with self.assertRaisesRegex(ValueError, 'Stale'):
            producer.check_source(self.root, before)

    def test_symlink_and_snapshot_race_rejected(self):
        link = self.root / 'linked.rs'
        link.symlink_to(self.root / 'Cargo.toml')
        with self.assertRaisesRegex(ValueError, 'symlink'):
            producer.source(self.root)
        link.unlink()
        original_copy = producer.shutil.copyfile
        def racing_copy(src, dest, **kwargs):
            result = original_copy(src, dest, **kwargs)
            if src.name == 'Cargo.lock':
                src.write_text('edited during snapshot')
            return result
        with patch.object(producer.shutil, 'copyfile', racing_copy):
            with self.assertRaisesRegex(ValueError, 'changed while snapshotting'):
                producer.snapshot(self.root, self.base / 'snapshot', self.base / 'source.json')

    def test_api_fingerprint_covers_field_order_not_only_functions(self):
        files = {name: 'a' * 64 for name in producer.API_FILES.values()}
        first = producer.api_digest(files)
        files['TinkleSDK.swift'] = 'b' * 64
        self.assertNotEqual(first, producer.api_digest(files))

    def seal_fixture(self):
        source = self.base / 'source.json'
        producer.write_new(source, producer.source(self.root))
        build = self.base / 'build.json'
        producer.write_new(build, {key: 'fixture' for key in (
            'rustc', 'cargo', 'xcode', 'iphoneos_sdk', 'iphonesimulator_sdk')})
        artifacts = self.base / 'artifacts'
        artifacts.mkdir()
        (artifacts / 'TinkleSDK.swift').write_text('struct F { let a: UInt64 }')
        for identifier in producer.SLICES:
            headers = artifacts / f'TinkleSDKFFI.xcframework/{identifier}/Headers'
            headers.mkdir(parents=True)
            (headers / 'TinkleSDKFFI.h').write_text('header')
            (headers / 'module.modulemap').write_text('module')
            (headers.parent / 'libtinkle_sdk_ffi.a').write_text('synthetic archive')
        (artifacts / 'TinkleSDKFFI.xcframework/Info.plist').write_text('synthetic plist')
        producer.seal(self.root, artifacts, source, build)
        return artifacts

    def test_seal_pin_and_refuse_reapproval_after_source_change(self):
        artifacts = self.seal_fixture()
        lock = self.base / 'apple-artifact.lock.json'
        producer.pin(self.root, artifacts, lock)
        self.assertEqual(json.loads(lock.read_text())['manifest_sha256'],
                         producer.file_digest(artifacts / producer.MANIFEST))
        with self.assertRaises(FileExistsError):
            producer.pin(self.root, artifacts, lock)
        self.write('bindings/tinkle-sdk-ffi/src/lib.rs', 'fn changed_implementation() {}')
        with self.assertRaisesRegex(ValueError, 'Stale'):
            producer.pin(self.root, artifacts, self.base / 'new-lock.json')

    def test_sdk_producer_rejects_mobile_bundle_and_crate_identities(self):
        artifacts = self.seal_fixture()
        framework = artifacts / 'TinkleSDKFFI.xcframework'
        approved_mobile_name = framework.with_name('LibTinkleFfi.xcframework')
        framework.rename(approved_mobile_name)
        with self.assertRaisesRegex(ValueError, 'Missing or unexpected Apple payload'):
            producer.inventory(artifacts)
        approved_mobile_name.rename(framework)

        path = artifacts / producer.MANIFEST
        manifest = json.loads(path.read_text())
        self.assertEqual(manifest['build']['recipe']['crate'], 'tinkle-sdk-ffi')
        manifest['build']['recipe']['crate'] = 'tinkle-ffi'
        manifest['build_sha256'] = producer.digest(manifest['build'])
        path.write_text(json.dumps(manifest))
        with self.assertRaisesRegex(ValueError, 'Invalid Apple artifact provenance'):
            producer.pin(self.root, artifacts, self.base / 'mobile-lock.json')

    def test_stage_package_matches_package_root_and_pinned_bytes(self):
        artifacts = self.seal_fixture()
        lock = self.base / 'candidate.lock.json'
        producer.pin(self.root, artifacts, lock)
        package = self.base / 'TinkleSDK'
        producer.stage_package(self.root, artifacts, lock, package)

        expected = {
            'Package.swift': self.root / 'bindings/apple/Package.swift',
            'LICENSE': self.root / 'LICENSE',
            'Sources/TinkleSDK/TinkleSDK.swift': artifacts / 'TinkleSDK.swift',
        }
        for path in (artifacts / 'TinkleSDKFFI.xcframework').rglob('*'):
            if path.is_file():
                expected[f'Artifacts/{path.relative_to(artifacts).as_posix()}'] = path
        self.assertEqual({p.relative_to(package).as_posix() for p in package.rglob('*') if p.is_file()},
                         expected.keys())
        for name, original in expected.items():
            self.assertEqual((package / name).read_bytes(), original.read_bytes(), name)
        with self.assertRaises(FileExistsError):
            producer.stage_package(self.root, artifacts, lock, package)

        (artifacts / 'TinkleSDK.swift').write_text('unmatched wrapper')
        with self.assertRaisesRegex(ValueError, 'Invalid Apple artifact provenance'):
            producer.stage_package(self.root, artifacts, lock, self.base / 'unmatched')
        self.assertFalse((self.base / 'unmatched').exists())


if __name__ == '__main__':
    unittest.main()
