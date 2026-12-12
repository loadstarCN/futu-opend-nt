"""Release gate regressions. These tests use only tiny local synthetic archives."""

import base64
import hashlib
import io
import tarfile
import zipfile
from pathlib import Path

import pytest

from scripts import check_dist as dist

INFO = f"{dist.PREFIX}.dist-info"
RECORD = f"{INFO}/RECORD"
EXT = f"{dist.PACKAGE}/_rust.cp312-win_amd64.pyd"
TAG = "cp312-cp312-win_amd64"
CODE = f"{dist.PACKAGE}/__init__.py"
STUB = f"{dist.PACKAGE}/_rust.pyi"
RUST = "crates/futu/src/lib.rs"
PROTO = "crates/futu/proto/Trd.proto"


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    files = {
        CODE: f'__version__ = "{dist.VERSION}"\n'.encode(),
        STUB: b"class PyFutuClient: ...\n",
        f"{dist.PACKAGE}/py.typed": b"",
        "README.md": b"description\n", "LICENSE": b"License\n",
        RUST: b"mod client;\n", PROTO: b"message Reply {}\n", "crates/futu/build.rs": b"fn main() {}\n",
    }
    for name in ("Cargo.toml", "Cargo.lock", "crates/futu/Cargo.toml", "pyproject.toml"):
        files[name] = (dist.ROOT / name).read_bytes()
    for name, data in files.items():
        path = tmp_path / name
        path.parent.mkdir(exist_ok=True, parents=True)
        path.write_bytes(data)
    monkeypatch.setattr(dist, "ROOT", tmp_path)
    return files


def metadata():
    project = dist.PROJECT
    headers = [
        f"Name: {project['name']}", f"Version: {dist.VERSION}",
        f"Requires-Python: {project['requires-python']}",
        *[f"Classifier: {c}" for c in project["classifiers"]],
        *[f"Requires-Dist: {dep}" for dep in project["dependencies"]],
    ]
    for name, extra in project["optional-dependencies"].items():
        headers.append(f"Provides-Extra: {name}")
        headers.extend(f"Requires-Dist: {dep} ; extra == '{name}'" for dep in extra)
    return "\n".join([*headers, "", "description", ""]).encode()


def write_wheel(checkout, *, changes=None, after_record=None) -> Path:
    path = dist.ROOT / f"{dist.PREFIX}-{TAG}.whl"
    dll = bytearray(128)
    dll[:2], dll[60], dll[80:86] = b"MZ", 80, b"PE\0\0\x64\x86"
    files = {n: data for n, data in checkout.items() if n.startswith(dist.PACKAGE + "/")}
    files.update({
        EXT: bytes(dll),
        f"{INFO}/METADATA": metadata(),
        f"{INFO}/WHEEL": f"Root-Is-Purelib: false\nTag: {TAG}\n".encode(),
        f"{INFO}/entry_points.txt": b"[console_scripts]\nfutu-opend-nt=futu_opend_nt.cli:main\n",
        f"{INFO}/licenses/LICENSE": checkout["LICENSE"],
    })
    files.update(changes or {})
    rows = []
    for name, payload in files.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).decode().rstrip("=")
        rows.append(f"{name},sha256={digest},{len(payload)}")
    files[RECORD] = "\n".join([*rows, RECORD + ",,", ""]).encode()
    files.update(after_record or {})
    with zipfile.ZipFile(path, "w") as archive:
        for name, payload in files.items():
            archive.writestr(name, payload)
    return path


def test_clean_build_accepts_only_the_requested_target_and_tag(checkout):
    dist.check_versions("v" + dist.VERSION)
    wheel = write_wheel(checkout, changes={CODE: checkout[CODE].replace(b"\n", b"\r\n")})
    dist.check_wheel(wheel, "cp312", "windows-x64")
    with pytest.raises(ValueError, match="platform"):
        dist.check_wheel(wheel, "cp312", "linux-aarch64")
    with pytest.raises(ValueError, match="Tag"):
        dist.check_versions("v0.0.1")
    with pytest.raises(ValueError, match="Unexpected wheel"):
        dist.check_wheel(wheel, "cp313")
    (dist.ROOT / "Cargo.lock").write_bytes(b"package = []\n")
    with pytest.raises(ValueError, match="Cargo.lock"):
        dist.check_versions(None)


@pytest.mark.parametrize("version,expected", [
    ("1.0.0", "1.0.0"), ("1.0.0rc12", "1.0.0-rc.12"),
    ("1.0.0-rc.9", None), ("1.0.0rc", None), ("1.0.0rc1+local", None),
])
def test_release_versions_cannot_publish_under_an_ambiguous_tag(version, expected):
    if expected is None:
        with pytest.raises(ValueError):
            dist.cargo_version(version)
    else:
        assert dist.cargo_version(version) == expected


@pytest.mark.parametrize("name,data,match", [
    (CODE, b"stale", "Stale file"), (STUB, b"stale", "Stale file"),
    ("../stale", b"x", "Unsafe"),
    ("futu_opend_nt/private.pem", b"x", "Unexpected"), ("FUTU_OPEND_NT/__INIT__.py", b"x", "Duplicate"),
    (EXT, b"not a native library", "Native extension"),
    (f"{INFO}/WHEEL", b"Root-Is-Purelib: false\nTag: cp312-cp312-manylinux2014_aarch64\n", "tags"),
    (f"{INFO}/licenses/LICENSE", b"altered", "License"),
    (f"{INFO}/METADATA", metadata().replace(b"tzdata", b"tzdata2"), "Dependency"),
    (f"{INFO}/METADATA", metadata() + b"other", "Stale package description"),
])
def test_rejects_well_hashed_but_incorrect_files(checkout, name, data, match):
    with pytest.raises(ValueError, match=match):
        dist.check_wheel(write_wheel(checkout, changes={name: data}), "cp312", "windows-x64")


@pytest.mark.parametrize("name", [r"futu_opend_nt\bin.py", "C:/futu.py", "/futu.py", "pkg/./code"])
def test_nonportable_archive_paths_are_rejected_before_comparing_files(name):
    # Windows ZipFile rewrites backslashes during archive creation.
    with pytest.raises(ValueError, match="Unsafe"):
        dist._add_path(set(), name)


@pytest.mark.parametrize("change", [{EXT: b"replaced"}, {"added": b""}, {RECORD: b""}, {RECORD: b"invalid\n"}])
def test_detects_tampering_after_record_generation(checkout, change):
    with pytest.raises(ValueError, match="RECORD|Unrecorded"):
        dist.check_wheel(write_wheel(checkout, after_record=change), "cp312")


@pytest.mark.parametrize("platform,magic,offset,machine", [
    ("linux-aarch64", b"\x7fELF\x02\x01", 18, b"\xb7\x00"),
    ("linux-x86_64", b"\x7fELF\x02\x01", 18, b"\x3e\x00"),
    ("macos-aarch64", b"\xcf\xfa\xed\xfe", 4, b"\x0c\x00\x00\x01"),
    ("macos-x86_64", b"\xcf\xfa\xed\xfe", 4, b"\x07\x00\x00\x01"),
])
def test_machine_id_is_checked_separately_from_wheel_name(platform, magic, offset, machine):
    data = magic.ljust(offset, b"\0") + machine
    dist._check_native(data, platform)
    for target in set(dist.PLATFORMS) - {platform}:
        with pytest.raises(ValueError, match="Native extension"):
            dist._check_native(data, target)


@pytest.mark.parametrize("bad", [None, RUST, PROTO, CODE, "Cargo.lock", "pyproject.toml", "link", "omitted", "secret"])
def test_source_must_match_manifests_python_rust_and_protocol_files(checkout, bad):
    checkout["PKG-INFO"] = metadata()
    if bad == "omitted":
        del checkout[STUB]
    elif bad == "secret":
        checkout["private.key"] = b"must not be shipped"
    elif bad and bad != "link":
        checkout[bad] = b"wrong = 1\n"
    with tarfile.open(dist.ROOT / f"{dist.PREFIX}.tar.gz", "w:gz") as archive:
        for name, data in checkout.items():
            item = tarfile.TarInfo(f"{dist.PREFIX}/{name}")
            if bad == "link" and name == CODE:
                item.type = tarfile.SYMTYPE
                item.linkname = "another"
                archive.addfile(item)
            else:
                item.size = len(data)
                archive.addfile(item, io.BytesIO(data))
    if bad:
        with pytest.raises(ValueError):
            dist.check_source(dist.ROOT)
    else:
        dist.check_source(dist.ROOT)
