"""Check both generated checksum tables against a freshly built host cdylib."""

import ctypes
from pathlib import Path
import re
import runpy
import subprocess
import sys
import tempfile


def check(generator, library):
    bindings = Path(__file__).resolve().parent
    android = runpy.run_path(str(bindings / 'android/build-android.py'))
    version = android['RECIPE']['uniffi']
    if subprocess.check_output([generator, '--version'], text=True).strip() != f'uniffi-bindgen {version}':
        sys.exit(f'Expected uniffi-bindgen {version}')
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([generator, 'generate', library, '--crate', 'tinkle_sdk_ffi', '--language', 'swift',
                        '--language', 'kotlin', '--metadata-no-deps', '--no-format', '--out-dir', tmp],
                       cwd=bindings.parent, check=True)
        swift = (Path(tmp) / 'TinkleSDK.swift').read_text()
        header = (Path(tmp) / 'TinkleSDKFFI.h').read_text()
        kotlin = (Path(tmp) / android['KT']).read_text()
        android['check_kotlin'](kotlin.encode())

    lib = ctypes.CDLL(str(library))
    contract = lib.ffi_tinkle_sdk_ffi_uniffi_contract_version
    contract.restype = ctypes.c_uint32
    for binding in (swift, kotlin):
        if re.findall(r'bindings_contract_version = (\d+)', binding) != [str(contract())]:
            sys.exit('UniFFI contract version mismatch')

    symbol = r'(uniffi_tinkle_sdk_ffi_checksum_\w+)'
    expected = {}
    for name in re.findall(r'uint16_t ' + symbol + r'\(void', header):
        checksum = getattr(lib, name)
        checksum.restype = ctypes.c_uint16
        expected[name] = str(checksum())
    # The mask is essential for JNA direct-mapped returns on ARM64 (UniFFI #2935).
    swift_checks = re.findall(r'if \(' + symbol + r'\(\) != (\d+)\)', swift)
    kotlin_checks = re.findall(r'if \(\(lib\.' + symbol + r'\(\) and 0xFFFF\) != (\d+)\)', kotlin)
    if not expected or dict(swift_checks) != expected or dict(kotlin_checks) != expected:
        sys.exit('Missing or inconsistent UniFFI checksums')
    print(f'UniFFI {version}: contract {contract()}, {len(expected)} Swift and Kotlin checksums match host')


if __name__ == '__main__':
    if len(sys.argv) != 3:
        sys.exit('Usage: python3 bindings/check-host.py UNIFFI_BINDGEN HOST_CDYLIB')
    check(*(Path(arg).resolve(strict=True) for arg in sys.argv[1:]))
