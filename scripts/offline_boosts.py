"""Build the additive owner-receipt contract without a remote generator.

The cached, checksum-verified prost artifact supplies unchanged declarations.
Reject any descriptor difference outside the explicitly supported additions.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tarfile
import tomllib

from google.protobuf import descriptor_pb2 as pb


def pinned_source(root, package, version):
    lock = tomllib.loads((root / "Cargo.lock").read_text())
    entry, = (p for p in lock["package"] if p["name"] == package and p["version"] == version)
    home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    name = f"{package}-{version}"
    for archive in (home / "registry/cache").glob(f"buf.build-*/{name}.crate"):
        if hashlib.sha256(archive.read_bytes()).hexdigest() == entry["checksum"]:
            with tarfile.open(archive) as bundle:
                return bundle.extractfile(f"{name}/src/tinkle.v1.rs").read().decode()
    raise SystemExit("missing checksum-matched published prost archive in local Cargo cache")


def files(data):
    descriptor = pb.FileDescriptorSet.FromString(data)
    result = {}
    seen = set()
    for f in descriptor.file:
        if f.name in seen:
            raise SystemExit("duplicate candidate file")
        seen.add(f.name)
        if f.name in ("google/protobuf/empty.proto", "google/protobuf/timestamp.proto"):
            if f.package != "google.protobuf":
                raise SystemExit("unexpected well-known package")
            continue
        if f.package != "tinkle.v1":
            raise SystemExit("unexpected candidate package")
        f.ClearField("source_code_info")
        result[f.name] = f
    return result


def rust_binding(source, descriptor):
    declarations, marker, encoded = source.partition("pub const FILE_DESCRIPTOR_SET: &[u8] = &[")
    if not marker or "];" not in encoded:
        raise SystemExit("missing published descriptor")
    old = files(bytes.fromhex("".join(re.findall(r"0x([0-9a-f]{2})", encoded.split("];", 1)[0]))))
    candidate = files(descriptor)
    # Build the only permitted delta and compare all files, not just the
    # response type. Field names, presence, methods and dependencies matter.
    boosts = old["tinkle/v1/boosts.proto"]
    channels = old["tinkle/v1/channels.proto"]

    def message(file, name):
        return next(m for m in file.message_type if m.name == name)

    def field(m, number, name, kind, repeated=False, optional=False):
        camel = re.sub(r"_([a-z])", lambda x: x[1].upper(), name)
        f = m.field.add(name=name, number=number, label=3 if repeated else 1, json_name=camel)
        if kind.startswith("."):
            f.type = pb.FieldDescriptorProto.TYPE_MESSAGE
            f.type_name = kind
        else:
            f.type = pb.FieldDescriptorProto.Type.Value("TYPE_" + kind.upper())
        if optional:
            m.oneof_decl.add(name="_" + name)
            f.proto3_optional = True
            f.oneof_index = 0
        return f

    def insert(file, index, name):
        file.message_type.insert(index, pb.DescriptorProto(name=name))
        return file.message_type[index]

    response = message(boosts, "ApplyBoostsResponse")
    stale = insert(boosts, list(boosts.message_type).index(response), "ApplyBoostsStaleFirstExecution")
    field(stale, 1, "request_id", "string")
    field(stale, 2, "expected_revision", "uint64")
    rejection = field(response, 4, "stale_first_execution", ".tinkle.v1.ApplyBoostsStaleFirstExecution")
    full = message(channels, "ChannelFull")
    usernames = field(full, 13, "usernames", ".tinkle.v1.ChannelUsernames")
    index = list(channels.message_type).index(full) + 1
    names = insert(channels, index, "ChannelUsernames")
    field(names, 1, "revision", "uint64")
    field(names, 2, "assignments", ".tinkle.v1.ChannelUsername", repeated=True)
    alias = insert(channels, index + 1, "ChannelUsername")
    field(alias, 1, "username", "string")
    field(alias, 2, "active", "bool", optional=True)
    if candidate != old:
        raise SystemExit("unreviewed descriptor change outside the owner-receipt and channel readback additions")

    def member(f):
        scalar = {f.TYPE_UINT64: ("uint64", "u64"), f.TYPE_BOOL: ("bool", "bool"),
                  f.TYPE_STRING: ("string", "::prost::alloc::string::String")}
        kind, ty = scalar.get(f.type, ("message", f.type_name.removeprefix(".tinkle.v1.")))
        if f.label == f.LABEL_REPEATED:
            kind, ty = kind + ", repeated", f"::prost::alloc::vec::Vec<{ty}>"
        elif kind == "message" or f.proto3_optional:
            kind, ty = kind + ", optional", f"::core::option::Option<{ty}>"
        return f'    #[prost({kind}, tag="{f.number}")]\n    pub {f.name}: {ty},\n'

    for name, addition in [("ApplyBoostsResponse", rejection), ("ChannelFull", usernames)]:
        start = declarations.index("pub struct " + name + " {")
        end = declarations.index("\n}", start) + 1
        declarations = declarations[:end] + member(addition) + declarations[end:]
    # The original descriptor constant is supplied by the isolated crate
    # wrapper, using exactly the binary consumed by the Go plugin.
    declarations = declarations.rsplit("/// Encoded file descriptor set", 1)[0]
    for m in (stale, names, alias):
        declarations += f"#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]\npub struct {m.name} {{\n"
        declarations += "".join(member(f) for f in m.field) + "}\n"
    return declarations


def generate(root, output, descriptor, crate, package, version, env):
    source = pinned_source(root, package, version)
    rust = rust_binding(source, descriptor.read_bytes())
    generated = crate / "src/tinkle/v1/tinkle.v1.rs"
    generated.parent.mkdir(parents=True)
    generated.write_text(rust)
    go = output / "go-fixture"
    if go.exists():
        shutil.rmtree(go)
    go.mkdir()
    binary = output / "boost-fixture"
    binary.unlink(missing_ok=True)
    plugin = shutil.which("protoc-gen-go")
    if not plugin:
        raise SystemExit("offline Go generation requires a local protoc-gen-go")
    local = dict(env, GOPROXY="off", GOSUMDB="off", GOWORK="off", GOTOOLCHAIN="local",
                 GOENV="off", GOFLAGS="", GOCACHE=str(output / "go-cache"))
    template = {"version": "v2", "plugins": [{"local": plugin, "out": ".", "strategy": "all",
                                            "opt": ["paths=source_relative"]}]}
    subprocess.run(["buf", "generate", str(descriptor), "--template", json.dumps(template),
                    "--output", str(go)], env=local, check=True)
    (go / "go.mod").write_text("module github.com/tinklehq/tinkle-proto\n\ngo 1.23\n\n"
                               "require google.golang.org/protobuf v1.36.12\n")
    (go / "go.sum").write_text(
        "google.golang.org/protobuf v1.36.12 h1:pJOKDDOyeXErUroCihFAd5LQuwXBSpVnKGrj5o/fwxc=\n"
        "google.golang.org/protobuf v1.36.12/go.mod h1:HTf+CrKn2C3g5S8VImy6tdcUvCska2kB7j23XfzDpco=\n")
    shutil.copy2(root / "scripts/fixtures/boost_receipt.go", go / "main.go")
    subprocess.run(["go", "build", "-mod=readonly", "-trimpath", "-o", str(binary), "."],
                   cwd=go, env=local, check=True)
    return {"plugin": "local:verified-prost-delta", "go_plugin": subprocess.check_output(
        [plugin, "--version"], env=local, text=True).strip(),
        "rust_binding_sha256": hashlib.sha256(rust.encode()).hexdigest(),
        "go_binding_sha256": hashlib.sha256((go / "tinkle/v1/boosts.pb.go").read_bytes()).hexdigest()}
