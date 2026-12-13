"""Offline checks of the Android producer contract; no native tools run."""

import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
import zipfile
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / 'bindings/android/build-android.py'
spec = importlib.util.spec_from_file_location('build_android', SCRIPT)
assert spec is not None and spec.loader is not None
producer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(producer)

KOTLIN = b'''package com.tinkle.sdk
return "tinkle_sdk_ffi"
fun `tinkleSdkFfiInit`()
fun uniffiEnsureInitialized()
IntegrityCheckingUniffiLib.ensureInitialized()
uniffiCheckApiChecksums(this)
lib.uniffi_tinkle_sdk_ffi_checksum_func_tinkle_sdk_ffi_init() and 0xFFFF
Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE
android.system.SystemCleaner
UniffiJnaCleaner()
uniffi_tinkle_sdk_ffi_fn_func_tinkle_sdk_ffi_init()
'''


def aar_fixture(project, *, wrong_abi=False, wrong_source=False):
    main = project / 'src/main'
    jar = io.BytesIO()
    with zipfile.ZipFile(jar, 'w') as classes:
        marker = main / 'resources' / producer.MARKER
        classes.writestr(producer.MARKER, b'wrong' if wrong_source else marker.read_bytes())
        for name in ('TinkleClient', 'UniffiLib', 'IntegrityCheckingUniffiLib', 'Tinkle_sdk_ffiKt'):
            classes.writestr(f'com/tinkle/sdk/{name}.class', b'\xca\xfe\xba\xbe')
    path = project / 'build/outputs/aar/tinkle-sdk-release.aar'
    path.parent.mkdir(parents=True)
    with zipfile.ZipFile(path, 'w') as aar:
        aar.writestr('classes.jar', jar.getvalue())
        aar.write(main / 'AndroidManifest.xml', 'AndroidManifest.xml')
        aar.write(project / 'consumer-rules.pro', 'proguard.txt')
        for abi in producer.ABIS:
            data = (main / 'jniLibs' / abi / producer.LIBRARY).read_bytes()
            aar.writestr(f'jni/{abi}/{producer.LIBRARY}', b'stripped' if wrong_abi and abi == 'x86' else data)


def report(machine='AArch64', elf_class='ELF64', alignment='0x4000', kind='DYN', notes=None):
    if notes is None:
        notes = '    Build ID: ' + '12' * 20
    return f'''  Class:                             {elf_class}
  Type:                              {kind} (Shared object file)
  Machine:                           {machine}
  LOAD 0x000000 0x000000 0x000000 0x123 0x123 R E {alignment}
  LOAD 0x004000 0x004000 0x004000 0x123 0x123 RW  {alignment}
{notes}
'''


class AndroidProducerTests(unittest.TestCase):
    def test_dry_run_is_tool_free_and_prints_pinned_matrix(self):
        output = subprocess.check_output([sys.executable, '-B', str(SCRIPT), '--dry-run'], env={'PATH': ''})
        recipe = json.loads(output)
        self.assertEqual((recipe['toolchain'], recipe['ndk'], recipe['api_level']), ('1.99.1', '27.1.12297006', 24))
        self.assertEqual(set(recipe['abis']), {'arm64-v8a', 'armeabi-v7a', 'x86_64', 'x86'})
        self.assertEqual((recipe['uniffi'], recipe['component']), ('0.32.2', 'tinkle_sdk_ffi'))
        self.assertEqual(recipe['generator_rev'], '7bc621ee9d0d15371d792612707ba5ed4111f950')
        self.assertEqual((recipe['jna'], recipe['coroutines_android']), ('5.18.1@aar', '1.10.2'))

    def test_build_commands_map_all_abis_and_use_explicit_flags(self):
        expected = {
            'arm64-v8a': ('aarch64-linux-android', 'aarch64-linux-android24-clang', 16384),
            'armeabi-v7a': ('armv7-linux-androideabi', 'armv7a-linux-androideabi24-clang', 4096),
            'x86_64': ('x86_64-linux-android', 'x86_64-linux-android24-clang', 16384),
            'x86': ('i686-linux-android', 'i686-linux-android24-clang', 4096),
        }
        tools, stage = Path('/ndk/bin'), Path('/stage')
        for abi, (target, driver, size) in expected.items():
            with self.subTest(abi=abi):
                argv, env, artifact = producer.abi_build(abi, tools, stage)
                self.assertEqual(argv, [
                    'cargo', 'rustc', '--locked', '-p', 'tinkle-sdk-ffi', '--release', '--lib',
                    '--target', target, '--crate-type', 'cdylib', '--',
                    '-Clink-arg=-fuse-ld=lld', '-Clink-arg=-Wl,--build-id=sha1',
                    f'-Clink-arg=-Wl,-z,max-page-size={size}',
                    f'-Clink-arg=-Wl,-z,common-page-size={size}',
                ])
                triple = target.replace('-', '_')
                self.assertEqual(env[f'CARGO_TARGET_{triple.upper()}_LINKER'], str(tools / driver))
                self.assertEqual(env[f'CC_{triple}'], str(tools / driver))
                self.assertEqual(env[f'CXX_{triple}'], str(tools / (driver + '++')))
                self.assertEqual(env[f'AR_{triple}'], str(tools / 'llvm-ar'))
                self.assertEqual(artifact, stage / 'target' / abi / target / 'release/libtinkle_sdk_ffi.so')

    def test_build_without_ci_refuses_before_probing_ndk(self):
        with patch.dict(producer.os.environ, {}, clear=True), patch.object(producer, 'ndk_bin') as ndk:
            with self.assertRaisesRegex(ValueError, 'hosted Linux'):
                producer.build(Path('/ndk'), Path('/out'), None)
        ndk.assert_not_called()

    def test_ndk_revision_must_match_exactly(self):
        with tempfile.TemporaryDirectory() as tmp:
            ndk = Path(tmp)
            properties = ndk / 'source.properties'
            properties.write_text('Pkg.Revision = 27.1.122970060\n')
            with self.assertRaisesRegex(ValueError, 'Expected NDK'):
                producer.ndk_bin(ndk)
            properties.write_text('Pkg.Revision = 27.1.12297006\n')
            with self.assertRaisesRegex(ValueError, 'Missing executable NDK tool'):
                producer.ndk_bin(ndk)

    def test_elf_metadata_validates_all_loads_and_one_build_id(self):
        self.assertEqual(producer.elf_metadata('arm64-v8a', report()), {
            'build_id': '12' * 20, 'min_load_alignment': 16384,
        })
        self.assertEqual(producer.elf_metadata('x86', report('Intel 80386', 'ELF32', '0x1000'))[
            'min_load_alignment'], 4096)
        for invalid in (report(machine='ARM'), report(elf_class='ELF32'), report(kind='EXEC'),
                        report().replace('RW  0x4000', 'RW  0x1000'), report(alignment='0x5000'),
                        report().replace('  LOAD', '  NOTE'), report(notes=''), report(notes='Build ID: ab'),
                        report() + 'Build ID: ' + '34' * 20):
            with self.subTest(report=invalid), self.assertRaises(ValueError):
                producer.elf_metadata('arm64-v8a', invalid)

    def test_manifest_and_drift_with_frozen_source_and_fake_build_outputs(self):
        source_inputs = producer.source_inputs
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp).resolve()
            root = base / 'checkout'
            subprocess.run(['git', 'init', '-q', str(root)], check=True)
            for name in ('Cargo.toml', 'Cargo.lock', 'LICENSE', '.cargo/config.toml',
                         'bindings/tinkle-sdk-ffi/Cargo.toml', 'bindings/apple/Package.swift',
                         'bindings/apple/build-apple.sh', 'bindings/apple/apple-artifact.py',
                         'bindings/apple/check-ffi.sh', 'bindings/apple/Tests/LinkCheck/main.swift',
                         'rust-toolchain.toml', producer.SCRIPT, producer.CONFIG,
                         *(f'bindings/android/{name}' for name in producer.PROJECT)):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('[toolchain]\nchannel = "1.99.1"\n' if name == 'rust-toolchain.toml' else 'fixture\n')
            (root / producer.CONFIG).write_text('[bindings.kotlin]\npackage_name="com.tinkle.sdk"\n'
                                                'android=true\ncdylib_name="tinkle_sdk_ffi"\n')

            real_git = source_inputs.git

            def git(root, *args):
                return b'a' * 40 if args == ('rev-parse', 'HEAD') else real_git(root, *args)

            def capture(command, **kwargs):
                if command[0] == 'rustup':
                    if command[4] == 'metadata':
                        return json.dumps({'packages': [
                            dict(name='uniffi', version='0.31.2' if fault == 'runtime' else '0.32.2', source='registry'),
                            dict(name='tinkle-sdk-ffi', source=None,
                                 manifest_path=str(kwargs['cwd'] / 'bindings/tinkle-sdk-ffi/Cargo.toml'),
                                 targets=[dict(kind=['lib'], name='tinkle_sdk_ffi')]),
                        ]})
                    return f'{command[3]} 1.99.1 (fixture)\n'
                if command[1] == '--version':
                    return 'uniffi-bindgen 0.31.2\n' if fault == 'version' else 'uniffi-bindgen 0.32.2\n'
                artifact = command[-1]
                abi = artifact.parent.name
                _, _, machine, size = producer.ABIS[abi]
                return report(machine, 'ELF32' if size == 4096 else 'ELF64', hex(size))

            generated = []
            fault = None

            def compile_fixture(command, *, cwd, env, check):
                self.assertNotEqual(cwd, root)
                self.assertNotIn('RUSTFLAGS', env)
                self.assertNotIn('TINKLE_SCHEMA_CANDIDATE_WIRE_ID', env)
                if command[0] == 'gradle':
                    self.assertEqual(command[-1], 'assembleRelease')
                    self.assertEqual((cwd / 'src/main/kotlin' / producer.KT).read_bytes(), KOTLIN)
                    self.assertEqual(generated[-4:], list(producer.ABIS))
                    aar_fixture(cwd, wrong_abi=fault == 'native', wrong_source=fault == 'marker')
                    return
                self.assertEqual((cwd / 'Cargo.lock').read_bytes(), b'fixture\n')
                if 'install' in command:
                    self.assertIn('--locked', command)
                    self.assertIn(producer.RECIPE['generator_rev'], command)
                    return
                if command[1] == 'generate':
                    lib = command[2]
                    abi = lib.parent.name
                    self.assertEqual(lib.read_text(), producer.ABIS[abi][0])
                    self.assertEqual(command[3:-1], ['--crate', 'tinkle_sdk_ffi', '--language', 'kotlin',
                                                     '--metadata-no-deps', '--no-format', '--out-dir'])
                    binding = command[-1] / producer.KT
                    binding.parent.mkdir(parents=True)
                    data = KOTLIN.replace(b' and 0xFFFF', b'') if fault == 'checksum' else KOTLIN
                    binding.write_bytes(data + (b'// drift' if fault == 'binding' and abi == 'x86' else b''))
                    generated.append(abi)
                    return
                target_dir = Path(env['CARGO_TARGET_DIR'])
                target = command[command.index('--target') + 1]
                library = target_dir / target / 'release' / producer.LIBRARY
                library.parent.mkdir(parents=True)
                library.write_text(target)

            tools = Mock()
            tools.check_output.side_effect = capture
            tools.run.side_effect = compile_fixture
            with patch.object(source_inputs, 'git', git), patch.object(producer, 'ROOT', root), \
                    patch.dict(producer.os.environ, {'CI': 'true', 'RUSTFLAGS': 'ignored', 'JAVA_HOME': '/jdk',
                               'ANDROID_HOME': '/sdk',
                               'TINKLE_SCHEMA_CANDIDATE_WIRE_ID': 'ignored'}), \
                    patch.object(producer.platform, 'system', return_value='Linux'), \
                    patch.object(producer.platform, 'machine', return_value='x86_64'), \
                    patch.object(producer, 'ndk_bin', return_value=base / 'ndk/bin'), \
                    patch.object(producer, 'subprocess', tools):
                expected = source_inputs.source(root)
                destination = base / 'output'
                with self.assertRaisesRegex(ValueError, 'Source fingerprint does not match'):
                    producer.build(base / 'ndk', destination, '0' * 64)
                self.assertFalse(destination.exists())
                tools.check_output.assert_not_called()
                tools.run.assert_not_called()

                producer.build(base / 'ndk', destination, expected['sha256'])
                manifest = json.loads((destination / producer.MANIFEST).read_text())
                self.assertEqual(manifest['source'], expected)
                self.assertEqual(manifest['format'], 2)
                self.assertEqual(manifest['build_sha256'], source_inputs.digest(manifest['build']))
                self.assertEqual(generated, list(producer.ABIS))
                self.assertEqual(manifest['files'], {name: source_inputs.file_digest(destination / name)
                                                     for name in ('tinkle-sdk.aar', 'kotlin/com/tinkle/sdk/tinkle_sdk_ffi.kt')})
                self.assertEqual(set(manifest['abis']), set(producer.ABIS))
                for abi, artifact in manifest['abis'].items():
                    self.assertEqual(artifact['path'], f'jniLibs/{abi}/libtinkle_sdk_ffi.so')
                    path = destination / artifact['path']
                    self.assertEqual(path.read_text(), artifact['target'])
                    self.assertEqual(artifact['sha256'], source_inputs.file_digest(path))
                self.assertEqual({p.relative_to(destination).as_posix()
                                  for p in destination.rglob('*') if p.is_file()},
                                 {producer.MANIFEST, *manifest['files'], *(item['path'] for item in manifest['abis'].values())})
                with self.assertRaisesRegex(ValueError, 'Choose a new output directory'):
                    producer.build(base / 'ndk', destination, expected['sha256'])

                for fault, message in [('runtime', 'Expected locked UniFFI'), ('version', 'Unexpected bindgen'),
                                       ('checksum', 'unexpected generated Kotlin'), ('binding', 'bindings differ'),
                                       ('native', 'native library changed'),
                                       ('marker', 'Kotlin digest mismatch')]:
                    with self.subTest(fault=fault), self.assertRaisesRegex(ValueError, message):
                        producer.build(base / 'ndk', base / fault, expected['sha256'])
                    self.assertFalse((base / fault).exists())
                fault = None

                def drift(command, **kwargs):
                    compile_fixture(command, **kwargs)
                    (root / 'Cargo.lock').write_text('edited during build\n')

                tools.run.side_effect = drift
                with self.assertRaisesRegex(ValueError, 'Stale'):
                    producer.build(base / 'ndk', base / 'stale', expected['sha256'])
                self.assertFalse((base / 'stale').exists())
