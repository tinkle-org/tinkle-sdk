"""Build the four-ABI Android SDK and its Kotlin AAR on hosted Linux x86_64."""

import argparse
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import tomllib
import zipfile


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = Path(__file__).resolve().relative_to(ROOT).as_posix()
spec = importlib.util.spec_from_file_location('apple_artifact', ROOT / 'bindings/apple/apple-artifact.py')
assert spec is not None and spec.loader is not None
source_inputs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(source_inputs)

RUST = '1.99.1'
NDK = '27.1.12297006'
API = 24
COMPONENT = 'tinkle_sdk_ffi'
LIBRARY = f'lib{COMPONENT}.so'
CONFIG = 'bindings/tinkle-sdk-ffi/uniffi.toml'
KT = f'com/tinkle/sdk/{COMPONENT}.kt'
AAR = 'tinkle-sdk.aar'
MARKER = 'META-INF/tinkle-sdk/kotlin.sha256'
PROJECT = ('settings.gradle', 'build.gradle', 'src/main/AndroidManifest.xml', 'consumer-rules.pro')
MANIFEST = 'android-manifest.json'
ABIS = {
    'arm64-v8a': ('aarch64-linux-android', 'aarch64-linux-android', 'AArch64', 16384),
    'armeabi-v7a': ('armv7-linux-androideabi', 'armv7a-linux-androideabi', 'ARM', 4096),
    'x86_64': ('x86_64-linux-android', 'x86_64-linux-android', 'Advanced Micro Devices X86-64', 16384),
    'x86': ('i686-linux-android', 'i686-linux-android', 'Intel 80386', 4096),
}
RECIPE = {
    'toolchain': RUST, 'ndk': NDK, 'api_level': API, 'ndk_host': 'linux-x86_64',
    'crate': 'tinkle-sdk-ffi', 'crate_type': 'cdylib', 'profile': 'release',
    'features': 'default', 'locked': True,
    'component': COMPONENT, 'uniffi': source_inputs.RECIPE['uniffi'],
    'generator_rev': source_inputs.RECIPE['generator_rev'],
    'config': CONFIG, 'no_format': True, 'metadata_no_deps': True,
    'gradle': '9.3.1', 'agp': '8.12.0', 'jdk': 17, 'compile_sdk': 36, 'build_tools': '36.0.0',
    'kotlin': '2.1.20', 'jna': '5.18.1@aar', 'coroutines_android': '1.10.2', 'androidx_annotation': '1.6.0',
    'abis': {
        abi: {
            'target': target, 'linker': f'{driver}{API}-clang', 'min_load_alignment': alignment,
            'link_args': ['-fuse-ld=lld', '-Wl,--build-id=sha1', f'-Wl,-z,max-page-size={alignment}',
                          f'-Wl,-z,common-page-size={alignment}'],
        }
        for abi, (target, driver, _, alignment) in ABIS.items()
    },
}


def ndk_bin(ndk):
    revisions = re.findall(r'^Pkg\.Revision\s*=\s*([^\s]+)',
                           (ndk / 'source.properties').read_text(), re.M)
    if revisions != [NDK]:
        raise ValueError(f'Expected NDK {NDK} at {ndk}; found {revisions}')
    tools = ndk / 'toolchains/llvm/prebuilt' / RECIPE['ndk_host'] / 'bin'
    drivers = [item['linker'] for item in RECIPE['abis'].values()]
    for name in ['ld.lld', 'llvm-ar', 'llvm-readelf', *drivers, *(driver + '++' for driver in drivers)]:
        if not (tools / name).is_file() or not os.access(tools / name, os.X_OK):
            raise ValueError(f'Missing executable NDK tool: {tools / name}')
    return tools


def cargo_env(stage):
    # Cargo also reads ancestor config files, even with a fresh CARGO_HOME.
    for parent in (stage, *stage.parents):
        for name in ('config', 'config.toml'):
            if os.path.lexists(parent / '.cargo' / name):
                raise ValueError(f'Unexpected ancestor Cargo config: {parent / ".cargo" / name}')
    home = stage / 'home'
    home.mkdir()
    return {
        'PATH': os.environ['PATH'], 'HOME': str(home), 'TMPDIR': str(stage),
        'RUSTUP_HOME': str(Path(os.environ.get('RUSTUP_HOME', Path.home() / '.rustup')).resolve()),
        'CARGO_HOME': str(stage / 'cargo'), 'LC_ALL': 'C', 'TZ': 'UTC',
        'SOURCE_DATE_EPOCH': '0', 'CARGO_ENCODED_RUSTFLAGS': f'--remap-path-prefix={stage}=/tinkle-build',
    }


def abi_build(abi, tools, stage):
    recipe = RECIPE['abis'][abi]
    target = recipe['target']
    triple = target.replace('-', '_')
    linker = tools / recipe['linker']
    target_dir = stage / 'target' / abi
    env = {
        f'CARGO_TARGET_{triple.upper()}_LINKER': str(linker),
        f'CC_{triple}': str(linker), f'CXX_{triple}': str(linker) + '++',
        f'AR_{triple}': str(tools / 'llvm-ar'),
        f'CFLAGS_{triple}': f'-ffile-prefix-map={stage}=/tinkle-build',
        f'CXXFLAGS_{triple}': f'-ffile-prefix-map={stage}=/tinkle-build',
        'CARGO_TARGET_DIR': str(target_dir),
    }
    args = ['cargo', 'rustc', '--locked', '-p', RECIPE['crate'], '--release', '--lib',
            '--target', target, '--crate-type', RECIPE['crate_type'], '--']
    args.extend(f'-Clink-arg={arg}' for arg in recipe['link_args'])
    return args, env, target_dir / target / RECIPE['profile'] / LIBRARY


def elf_metadata(abi, report):
    _, _, machine, minimum = ABIS[abi]
    elf_class = 'ELF64' if minimum == 16384 else 'ELF32'
    for key, expected in (('Type', 'DYN'), ('Machine', machine), ('Class', elf_class)):
        suffix = r'(?:[ \t]+\(.*\))?' if key == 'Type' else ''
        if not re.search(rf'^[ \t]*{key}:[ \t]+{re.escape(expected)}{suffix}[ \t]*$', report, re.M):
            raise ValueError(f'{abi}: expected ELF {key} {expected}')
    loads = [line.split() for line in report.splitlines() if re.match(r'^\s*LOAD\s', line)]
    alignments = [int(fields[-1], 16) for fields in loads]
    if not alignments or any(n < minimum or n & (n - 1) for n in alignments):
        raise ValueError(f'{abi}: expected LOAD alignment of at least {minimum}; got {alignments}')
    build_ids = re.findall(r'Build ID:\s*([0-9a-fA-F]+)\s*$', report, re.M)
    if len(build_ids) != 1 or len(build_ids[0]) != 40:
        raise ValueError(f'{abi}: expected one SHA-1 build ID')
    return {'build_id': build_ids[0].lower(), 'min_load_alignment': min(alignments)}


def check_kotlin(data):
    required = (b'package com.tinkle.sdk\n', b'return "tinkle_sdk_ffi"', b'fun `tinkleSdkFfiInit`()',
                b'fun uniffiEnsureInitialized()', b'IntegrityCheckingUniffiLib.ensureInitialized()',
                b'uniffiCheckApiChecksums(this)', b'android.system.SystemCleaner',
                b'Build.VERSION.SDK_INT >= Build.VERSION_CODES.UPSIDE_DOWN_CAKE', b'UniffiJnaCleaner()',
                b'lib.uniffi_tinkle_sdk_ffi_checksum_func_tinkle_sdk_ffi_init() and 0xFFFF',
                b'uniffi_tinkle_sdk_ffi_fn_func_tinkle_sdk_ffi_init(')
    if not all(token in data for token in required):
        raise ValueError('unexpected generated Kotlin binding')


def generate_kotlin(snapshot, stage, out, env):
    config = tomllib.loads((snapshot / CONFIG).read_text())['bindings']['kotlin']
    if (config.get('package_name') != 'com.tinkle.sdk' or config.get('android') is not True
            or config.get('cdylib_name', COMPONENT) != COMPONENT or config.get('omit_checksums', False)):
        raise ValueError('Unexpected Android UniFFI configuration')
    tools = stage / 'tools'
    subprocess.run(['rustup', 'run', RUST, 'cargo', 'install', '--locked', '--git',
                    'https://github.com/mozilla/uniffi-rs', '--rev', RECIPE['generator_rev'],
                    '--bin', 'uniffi-bindgen', '--features', 'cli', '--root', tools, 'uniffi'],
                   cwd=snapshot, env=env, check=True)
    generator = tools / 'bin/uniffi-bindgen'
    version = subprocess.check_output([generator, '--version'], cwd=snapshot, env=env, text=True).strip()
    if version != 'uniffi-bindgen ' + RECIPE['uniffi']:
        raise ValueError(f'Unexpected bindgen: {version}')

    # Function checksums alone miss changes to record fields and enum variants.
    binding = out / 'kotlin' / KT
    for abi in ABIS:
        generated = stage / 'generated' / abi
        # Cargo metadata discovers the crate-local config. UniFFI 0.32 --config is global only.
        subprocess.run([generator, 'generate', out / 'jniLibs' / abi / LIBRARY, '--crate', COMPONENT,
                        '--language', 'kotlin', '--metadata-no-deps',
                        '--no-format', '--out-dir', generated], cwd=snapshot, env=env, check=True)
        if (not (generated / KT).is_file()
                or [p for p in generated.rglob('*') if p.is_symlink() or not p.is_dir()] != [generated / KT]):
            raise ValueError(f'{abi}: unexpected generated Kotlin inventory')
        data = (generated / KT).read_bytes()
        check_kotlin(data)
        if not binding.exists():
            binding.parent.mkdir(parents=True)
            binding.write_bytes(data)
        elif binding.read_bytes() != data:
            raise ValueError(f'{abi}: generated Kotlin bindings differ')
    return source_inputs.file_digest(binding)


def verify_aar(path, abis, kotlin_sha):
    native = {f'jni/{abi}/{LIBRARY}': abis[abi]['sha256'] for abi in ABIS}
    with zipfile.ZipFile(path) as aar:
        names = set(aar.namelist())
        if (len(names) != len(aar.infolist()) or {n for n in names if n.endswith('.so')} != native.keys()
                or {n for n in names if n.endswith(('.class', '.jar'))} != {'classes.jar'}):
            raise ValueError('Unexpected AAR native library set or duplicate entry')
        for name, sha in native.items():
            with aar.open(name) as lib:
                checksum = hashlib.sha256()
                for chunk in iter(lambda: lib.read(1 << 20), b''):
                    checksum.update(chunk)
                if checksum.hexdigest() != sha:
                    raise ValueError(f'AAR native library changed: {name}')
        if not aar.read('AndroidManifest.xml') or not aar.read('proguard.txt'):
            raise ValueError('Empty Android manifest or consumer rules')
        with zipfile.ZipFile(io.BytesIO(aar.read('classes.jar'))) as jar:
            if len(set(jar.namelist())) != len(jar.infolist()) or jar.read(MARKER) != kotlin_sha.encode():
                raise ValueError('AAR generated Kotlin digest mismatch')
            for name in ('TinkleClient', 'UniffiLib', 'IntegrityCheckingUniffiLib', 'Tinkle_sdk_ffiKt'):
                if not jar.read(f'com/tinkle/sdk/{name}.class').startswith(b'\xca\xfe\xba\xbe'):
                    raise ValueError(f'Invalid Kotlin class: {name}')


def assemble(snapshot, stage, out, env, abis, kotlin_sha):
    # Only the frozen Gradle recipe and this invocation's generated inputs enter the project.
    project = stage / 'android'
    for name in PROJECT:
        (project / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(snapshot / 'bindings/android' / name, project / name)
    main = project / 'src/main'
    for name in ('kotlin', 'jniLibs'):
        shutil.copytree(out / name, main / name)
    marker = main / 'resources' / MARKER
    marker.parent.mkdir(parents=True)
    marker.write_text(kotlin_sha)
    gradle_env = env | {key: os.environ[key] for key in ('ANDROID_HOME', 'JAVA_HOME')}
    gradle_env['GRADLE_USER_HOME'] = str(stage / 'gradle-home')
    subprocess.run(['gradle', '--no-daemon', '--no-build-cache', '-Pandroid.useAndroidX=true',
                    '-Dorg.gradle.jvmargs=-Xmx4g -Dfile.encoding=UTF-8', '-Pkotlin.compiler.execution.strategy=in-process',
                    'assembleRelease'],
                   cwd=project, env=gradle_env, check=True)
    if any(source_inputs.file_digest(root / 'kotlin' / KT) != kotlin_sha for root in (main, out)):
        raise ValueError('Generated Kotlin changed during assembly')
    for artifact in abis.values():
        if source_inputs.file_digest(out / artifact['path']) != artifact['sha256']:
            raise ValueError(f'Native library changed during assembly: {artifact["path"]}')
    shutil.copyfile(project / 'build/outputs/aar/tinkle-sdk-release.aar', out / AAR)
    verify_aar(out / AAR, abis, kotlin_sha)


def build(ndk, destination, expected_source):
    if (os.environ.get('CI'), platform.system(), platform.machine()) != ('true', 'Linux', 'x86_64'):
        raise ValueError('Build requires hosted Linux x86_64 CI; use --dry-run locally')
    destination = destination.parent.resolve() / destination.name
    if destination.is_relative_to(ROOT) or os.path.lexists(destination):
        raise ValueError('Choose a new output directory outside the SDK checkout')
    tools = ndk_bin(ndk.resolve())
    with tempfile.TemporaryDirectory(prefix='tinkle-android-', dir='/tmp') as work, \
            tempfile.TemporaryDirectory(prefix='.android-build-', dir=destination.parent) as output:
        stage, out = Path(work).resolve(), Path(output) / 'artifacts'
        snapshot, source_file = stage / 'src', stage / 'source.json'
        source_inputs.snapshot(ROOT, snapshot, source_file)
        source = json.loads(source_file.read_text())
        if not {SCRIPT, CONFIG, *(f'bindings/android/{name}' for name in PROJECT)} <= source['files'].keys():
            raise ValueError('Android recipe is missing from the source snapshot')
        if expected_source is not None and expected_source != source['sha256']:
            raise ValueError('Source fingerprint does not match --expected-source-sha256')
        if tomllib.loads((snapshot / 'rust-toolchain.toml').read_text())['toolchain']['channel'] != RUST:
            raise ValueError(f'Snapshot must declare Rust {RUST}')
        env = cargo_env(stage)
        rustup = ['rustup', 'run', RUST]
        versions = {tool: subprocess.check_output([*rustup, tool, flag], cwd=snapshot,
                                                  env=env, text=True).strip()
                    for tool, flag in (('rustc', '-Vv'), ('cargo', '-V'))}
        if not all(re.match(rf'^{tool} {re.escape(RUST)}(?:\s|$)', version)
                   for tool, version in versions.items()):
            raise ValueError(f'Expected Rust/Cargo {RUST}')
        workspace = json.loads(subprocess.check_output(
            [*rustup, 'cargo', 'metadata', '--locked', '--format-version', '1'], cwd=snapshot, env=env))
        if [p['version'] for p in workspace['packages'] if p['name'] == 'uniffi'] != [RECIPE['uniffi']]:
            raise ValueError('Expected locked UniFFI ' + RECIPE['uniffi'])
        targets = [t['name'] for p in workspace['packages'] if p['name'] == RECIPE['crate']
                   for t in p['targets'] if 'lib' in t['kind']]
        if targets != [COMPONENT]:
            raise ValueError(f'Expected library target {COMPONENT}')
        for package in workspace['packages']:
            if package['source'] is None and not Path(package['manifest_path']).resolve().is_relative_to(snapshot):
                raise ValueError(f'Path dependency outside the snapshot: {package["name"]}')

        artifacts = {}
        for abi in ABIS:
            args, overrides, library = abi_build(abi, tools, stage)
            subprocess.run([*rustup, *args], cwd=snapshot, env=env | overrides, check=True)
            path = Path('jniLibs') / abi / LIBRARY
            artifact = out / path
            artifact.parent.mkdir(parents=True)
            shutil.copyfile(library, artifact)
            report = subprocess.check_output([tools / 'llvm-readelf', '-h', '-l', '-n', '-W', artifact],
                                             env=env, text=True)
            artifacts[abi] = {'path': path.as_posix(), 'target': RECIPE['abis'][abi]['target'],
                              'sha256': source_inputs.file_digest(artifact), **elf_metadata(abi, report)}

        kotlin_sha = generate_kotlin(snapshot, stage, out, env)
        assemble(snapshot, stage, out, env, artifacts, kotlin_sha)
        files = {AAR: source_inputs.file_digest(out / AAR), f'kotlin/{KT}': kotlin_sha}
        build_info = {'recipe': RECIPE, **versions}
        source_inputs.check_source(ROOT, source)
        source_inputs.write_new(out / MANIFEST, {
            'format': 2, 'source': source, 'build': build_info, 'build_sha256': source_inputs.digest(build_info),
            'abis': artifacts, 'files': files,
        })
        if os.path.lexists(destination):
            raise FileExistsError(f'Destination appeared during build: {destination}')
        out.rename(destination)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('destination', type=Path, nargs='?')
    parser.add_argument('--ndk', type=Path, help='path to the preinstalled pinned NDK')
    parser.add_argument('--expected-source-sha256', help='require this source fingerprint before compiling')
    parser.add_argument('--dry-run', action='store_true', help='print the recipe without invoking any tools')
    args = parser.parse_args()
    if args.dry_run:
        if args.destination or args.ndk or args.expected_source_sha256 is not None:
            parser.error('--dry-run takes no build inputs')
        print(json.dumps(RECIPE, indent=2, sort_keys=True))
    else:
        if not args.destination or not args.ndk:
            parser.error('build requires DESTINATION and --ndk')
        build(args.ndk, args.destination, args.expected_source_sha256)


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, KeyError, zipfile.BadZipFile, subprocess.CalledProcessError) as error:
        sys.exit(f'Android producer: {error}')
