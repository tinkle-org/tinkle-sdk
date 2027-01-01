#!/usr/bin/env python3
"""Run the protected loopback consumer. No issuer in any library target.

Run from the pinned workspace (or inside schema-candidate's workspace).
The example needs the existing rusqlite dev dependency for independent reads.
Its crate root and modules are byte copies of the SDK plus the additions below.
All examples are constructed and checked in the process. There is no
companion command, listening service to provision, or fixture export.
"""
import hashlib
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import tomllib


ROOT = Path(__file__).resolve().parents[1]
SDK = Path("crates/tinkle-sdk")
EXAMPLE = SDK / "examples/recipient-consumer"


def section(path, start, end, *, before=False):
    """Select whole helper definitions, never rewrite a cfg or a function body."""
    text = path.read_text()
    if text.count(start) != 1:
        raise ValueError(f"ambiguous fixture anchor in {path}: {start}")
    left = text.index(start)
    right = text.index(end, left)
    return text[left:right if before else right + len(end)]


def additions(root):
    sdk = root / SDK
    src = sdk / "src"
    tests = sdk / "tests/support/account_overflow.rs"
    worker = src / "updates/worker_tests.rs"
    fixtures = root / "scripts/fixtures"

    # Keep the ACTIVE include_str! relative to tests/support. Only take the
    # immutable store, peer, restore, observations and worker gateway helpers.
    gateway = """
use crate::{Client, TrustSource};
use syntra_net::tcp::HostHandle;
use tokio::net::TcpListener;
const WAIT: std::time::Duration = std::time::Duration::from_secs(3);
"""
    gateway += section(tests, "use crate::{", "use tokio::{sync::Notify, time::timeout};")
    gateway += "\n" + section(tests, "type Intercept =", "const JOURNAL:", before=True)
    gateway += section(tests, "struct Active(", "async fn restore(", before=True)
    gateway += section(tests, "async fn restore_intercepted(", "#[tokio::test", before=True)
    gateway += "\n" + section(worker, "use crate::CloudSyncStatus;", "use tokio::sync::{mpsc, oneshot};")
    gateway += "\n" + section(worker, "const DEADLINE:", "#[tokio::test", before=True)
    gateway += "\n" + section(src / "session_review_tests.rs", "pub(crate) async fn review(", "\n}")
    gateway += "\n" + (fixtures / "recipient-consumer.rs").read_text()

    # Reuse the private constructor verbatim, never any cfg(test) admission
    # branches. The only entry point takes no arguments and returns no client.
    issuer = section(src / "cloud/admission.rs", "    pub(super) fn protected_fixture(", "\n    }")
    admission = """
mod consumer {
    use super::{Capability, Continuity, Instant, Mode, View};
    use crate::support;
    impl Mode {
""" + issuer + """
    }
    include!(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/support/recipient-consumer.rs"));
}
pub(crate) async fn run_consumer() {
    super::updates::probe_reducer();
    super::updates::probe_raw().await;
    consumer::run().await;
}
"""
    reducer = fixtures / "recipient-reducer.rs"
    updates = section(reducer, "// Appended inside", "// Private request observations", before=True)
    # Observe private queues in place, without exposing their types or adding
    # any fixture API to the library. Only append to existing copied modules.
    observations = {}
    for module in ("threads", "rooms", "settlement/recovery", "stickers", "visual_jobs", "representations",
                   "bots", "calls", "publications", "benefits"):
        path = Path(f"updates/{module}.rs")
        if not (src / path).is_file():
            raise ValueError(f"missing selector module: {path}")
        name = path.stem
        prefix = f"pub(in crate::client::cloud::updates) fn check_{name}("
        check = section(reducer, prefix, "\n}")
        observations[EXAMPLE / path] = "\nimpl Requests {\n" + check + "\n}\n"

    # Whole, pure data constructors only. No test admission or I/O helpers.
    updates += "\nmod examples {\nuse super::{p, parse_target_key};\nuse p::update::Change;\n"
    for module, names in [
        ("reaction_tests", ("choice",)),
        ("engagement_tests", ("body", "reacted", "poll_body")),
        ("calls_tests", ("at", "direct", "group", "invite")),
        ("publications_tests", ("update", "time", "photo", "daily", "viewed")),
    ]:
        for name in names:
            updates += section(src / f"updates/{module}.rs", f"fn {name}(", "\n}") + "\n"
    updates += (fixtures / "recipient-examples.rs").read_text() + "\n}\n"
    updates += """
pub(crate) fn fixture_change(tag: u32) -> p::update::Change {
    examples::example(tag)
}
pub(super) async fn probe_raw() {
    use crate::{support, CancelToken, Client, InMemoryCursorStore, TinkleError};
    use p::ListUpdatesRequest;
"""
    updates += section(sdk / "examples/recipient-policy.rs", "    let client = Client::new(",
                       "    assert!(!client.foreground_sync_enabled());") + "\n}\n"
    for module, service, function in [
        ("benefits_tests", "boostsservice as boosts, paymentsservice as ledger", "empty_inventory_reply"),
        ("calls_tests", "callsservice as rpc", "empty_lists"),
        ("stickers_tests", "stickersservice as rpc", "empty_library"),
        ("configuration_tests/daily_tray", "socialservice as rpc", "empty_tray"),
        ("configuration_tests", "helpservice as h", "empty_foreground_reply"),
    ]:
        path = src / f"updates/{module}.rs"
        name = "tray_fixture" if module == "configuration_tests/daily_tray" else path.stem
        updates += f"\nmod {name} {{\n"
        if service:
            updates += f"use tinkle_sdk_schema::methods::{{{service}}};\n"
        updates += "use super::p;\nuse prost::Message;\n"
        if name == "calls_tests":
            updates += section(path, "fn history_request()", "\n}") + "\n"
        if name == "benefits_tests":
            updates += section(path, "const LAB:", ";") + "\n"
        if name == "stickers_tests":
            updates += section(path, "pub(super) fn view(", "\n}") + "\n"
        if name == "configuration_tests":
            updates += "use super::tray_fixture as daily_tray;\n"
        prefix = next(line for line in path.read_text().splitlines() if f" fn {function}(" in line)
        updates += section(path, prefix, "\n}") + "\n}\n"
    updates += "pub(crate) use {benefits_tests::empty_inventory_reply, configuration_tests::empty_foreground_reply};\n"
    return {
        **observations,
        SDK / "tests/support/recipient-consumer.rs": gateway,
        EXAMPLE / "main.rs": """
#[cfg(test)]
compile_error!("recipient consumer requires a normal build");
extern crate self as tinkle_sdk;
#[allow(dead_code)]
#[path = "../../tests/support/mod.rs"]
mod support;
#[tokio::main(flavor = "current_thread")]
async fn main() {
    use std::time::Duration;
    std::panic::set_hook(Box::new(|info| {
        if let Some(location) = info.location() {
            eprintln!("recipient consumer failed at {location}");
        }
        if let Some(method) = info.payload().downcast_ref::<String>()
            .and_then(|s| s.strip_prefix("unexpected RPC: /tinkle.v1."))
            .filter(|s| s.len() <= 100 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'/')) {
            eprintln!("unexpected fixture method: {method}");
        }
    }));
    tokio::time::timeout(Duration::from_secs(120), client::cloud::run_consumer()).await.unwrap();
    println!("78 empty and 78 typed selector probes; raw refusals; protected admission, worker pages, reset, restart and withdrawal passed");
}
""",
        EXAMPLE / "cloud.rs": """
pub(crate) use admission::run_consumer;
pub(crate) use updates::{empty_foreground_reply, empty_inventory_reply, fixture_change};
""",
        EXAMPLE / "cloud/admission.rs": admission,
        EXAMPLE / "updates.rs": "\n" + updates,
    }


def inventory(root, paths):
    result = {}
    boundary = root.resolve()
    for name in paths:
        name = Path(name)
        item = root / name
        if name.is_absolute() or ".." in name.parts or item.resolve() != boundary / name:
            raise ValueError(f"fixture input must be workspace-relative: {name}")
        for path in item.rglob("*") if item.is_dir() else [item]:
            if path.is_symlink():
                raise ValueError(f"fixture input is a symlink: {path}")
            if path.is_file() and "__pycache__" not in path.parts:
                result[path.relative_to(root)] = hashlib.sha256(path.read_bytes()).digest()
    return result


def prepare(root):
    members = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["members"]
    paths = ["Cargo.toml", "Cargo.lock", "rust-toolchain.toml", ".cargo", "scripts", *members]
    expected = inventory(ROOT, paths)
    if (ROOT / EXAMPLE).exists():
        raise ValueError("recipient consumer example already exists")
    for name in expected:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / name, root / name)
    if inventory(root, paths) != expected:
        raise ValueError("workspace changed during copy")
    # Cargo auto-discovers examples/<name>/main.rs. No manifest, lockfile,
    # library source, or visibility edit is needed even in the scratch tree.
    src = SDK / "src"
    for path, digest in list(expected.items()):
        if not path.is_relative_to(src):
            continue
        dest = EXAMPLE / ("main.rs" if path == src / "lib.rs" else path.relative_to(src))
        if dest in expected:
            raise ValueError(f"fixture collision: {dest}")
        (root / dest).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(root / path, root / dest)
        expected[dest] = digest
    for path, extra in additions(root).items():
        file = root / path
        if file.exists() and not path.is_relative_to(EXAMPLE):
            raise ValueError(f"fixture collision: {path}")
        original = file.read_bytes() if file.exists() else b""
        if path in expected and hashlib.sha256(original).digest() != expected[path]:
            raise ValueError(f"modified SDK module: {path}")
        with file.open("ab") as stream:
            stream.write(extra.encode())
        expected[path] = hashlib.sha256(original + extra.encode()).digest()

    def verify():
        if inventory(root, paths) != expected:
            raise ValueError("unexpected workspace or harness delta")
    verify()
    return verify


def main():
    if len(sys.argv) != 1:
        raise SystemExit("usage: recipient-consumer.py")

    def interrupted(signum, _frame):
        raise SystemExit(128 + signum)

    for sig in (signal.SIGHUP, signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    target = os.environ.get("CARGO_TARGET_DIR")
    if target:
        Path(target).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="recipient-consumer-") as tmp:
        scratch = Path(tmp).resolve()
        root = scratch / "workspace"
        verify = prepare(root)
        # Never leave the scratch executable in a shared build cache.
        with tempfile.TemporaryDirectory(prefix="recipient-target-", dir=target or scratch) as out:
            env = dict(os.environ, TMPDIR=str(scratch), CARGO_TARGET_DIR=str(Path(out).resolve()))
            command = ["cargo", "run", "--offline", "--locked", "-p", "tinkle-sdk", "--example", EXAMPLE.name]
            child = subprocess.Popen(command, cwd=root, env=env, start_new_session=True)
            try:
                if child.wait():
                    raise SystemExit("recipient consumer failed")
            finally:
                if child.poll() is None:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
            verify()


if __name__ == "__main__":
    main()
