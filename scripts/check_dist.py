"""Verify a maturin build against the checkout before uploading artifacts."""

import argparse
import ast
import base64
import csv
import hashlib
import io
import re
import stat
import tarfile
import tomllib
import zipfile
from collections.abc import Callable
from configparser import ConfigParser
from email.parser import BytesHeaderParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
VERSION = PROJECT["version"]
PACKAGE = "futu_opend_nt"
PREFIX = f"{PACKAGE}-{VERSION}"
PYTHONS = [c.rsplit(" ", 1)[1] for c in PROJECT["classifiers"] if c.startswith("Programming Language :: Python :: 3.")]
PLATFORMS = {
    "windows-x64": r"win_amd64",
    "macos-aarch64": r"macosx_\d+_\d+_arm64",
    "macos-x86_64": r"macosx_\d+_\d+_x86_64",
    "linux-x86_64": r"manylinux(?:\d{4}|_\d+_\d+)_x86_64",
    "linux-aarch64": r"manylinux(?:\d{4}|_\d+_\d+)_aarch64",
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def cargo_version(version: str) -> str:
    """Map a public PEP 440 version to the project's SemVer convention."""
    match = re.fullmatch(r"(\d+\.\d+\.\d+)(?:rc([1-9]\d*))?", version)
    if match is None:
        raise ValueError(f"Expected a final or release candidate version, found {version}")
    return f"{match[1]}-rc.{match[2]}" if match[2] else match[1]


def check_versions(tag: str | None) -> None:
    if tag is not None:
        require(tag == f"v{VERSION}", f"Tag {tag} does not match v{VERSION}")
    cargo = tomllib.loads((ROOT / "crates/futu/Cargo.toml").read_text(encoding="utf-8"))["package"]
    require(cargo["name"] == PROJECT["name"] == "futu-opend-nt", "Distribution name mismatch")
    require(cargo["version"] == cargo_version(VERSION), "Cargo version mismatch")
    lock = tomllib.loads((ROOT / "Cargo.lock").read_text(encoding="utf-8"))
    locked = [p["version"] for p in lock["package"] if p["name"] == cargo["name"]]
    require(locked == [cargo["version"]], "Cargo.lock version mismatch")
    module = ast.parse((ROOT / PACKAGE / "__init__.py").read_text(encoding="utf-8"))
    versions = [
        ast.literal_eval(node.value)
        for node in module.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__version__" for target in node.targets)
    ]
    require(versions == [VERSION], "Python __version__ mismatch")


def _text(data: bytes) -> bytes:
    return data.replace(b"\r\n", b"\n")


def _requirement(value: str) -> str:
    """Normalize the spelling and whitespace maturin uses for our simple requirements."""
    name = re.match(r"[\w.-]+", value)
    if name is None:
        raise ValueError(f"Missing dependency name in {value!r}")
    canonical = re.sub(r"[-_.]+", "-", name[0]).lower()
    return canonical + value[name.end():].replace(" ", "").replace('"', "'")


def check_metadata(data: bytes) -> None:
    metadata = BytesHeaderParser().parsebytes(data)
    for field, key in [("Name", "name"), ("Version", "version"), ("Requires-Python", "requires-python")]:
        require(metadata.get_all(field) == [PROJECT[key]], f"Wrong metadata field {field}")
    require(set(PROJECT["classifiers"]) <= set(metadata.get_all("Classifier", [])), "Missing classifiers")
    expected = list(PROJECT["dependencies"])
    for extra, dependencies in PROJECT["optional-dependencies"].items():
        expected.extend(f"{dependency} ; extra == '{extra}'" for dependency in dependencies)
    actual = metadata.get_all("Requires-Dist", [])
    require(sorted(map(_requirement, expected)) == sorted(map(_requirement, actual)), "Dependency mismatch")
    require(set(metadata.get_all("Provides-Extra", [])) == set(PROJECT["optional-dependencies"]), "Extras mismatch")
    readme = (ROOT / PROJECT["readme"]).read_bytes()
    require(_text(data).partition(b"\n\n")[2].strip() == _text(readme).strip(), "Stale package description")


def _add_path(paths: set[str], name: str) -> None:
    require(
        "\\" not in name and ":" not in name and all(part not in ("", ".", "..") for part in name.split("/")),
        f"Unsafe artifact path {name!r}",
    )
    key = name.casefold()
    require(key not in paths, f"Duplicate artifact path {name!r}")
    paths.add(key)


def _check_contents(
    files: set[str], read: Callable[[str], bytes], expected: set[str],
) -> None:
    missing = expected - files
    require(not missing, f"Missing files: {sorted(missing)}")
    for name in sorted(expected):
        actual, local = read(name), (ROOT / name).read_bytes()
        if name.endswith((".toml", ".lock")):
            same = tomllib.loads(actual.decode()) == tomllib.loads(local.decode())
        else:
            same = _text(actual) == _text(local)
        require(same, f"Stale file {name}")


def _paths(folder: str, suffixes: tuple[str, ...]) -> set[str]:
    return {
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / folder).rglob("*")
        if path.is_file() and path.name.endswith(suffixes)
    }


def _verify_record(files: set[str], read: Callable[[str], bytes], record: str) -> None:
    require(record in files, "Missing wheel RECORD")
    remaining = files.copy()
    for row in csv.reader(io.StringIO(read(record).decode("utf-8"), newline=""), strict=True):
        require(len(row) == 3, "Malformed RECORD entry")
        name, digest, length = row
        require(name in remaining, f"Duplicate or unknown RECORD entry {name}")
        remaining.remove(name)
        if name == record:
            require(not digest and not length, "Unexpected RECORD self-hash")
        else:
            payload = read(name)
            encoded = base64.urlsafe_b64encode(hashlib.sha256(payload).digest()).rstrip(b"=").decode()
            require(digest == f"sha256={encoded}" and length == str(len(payload)), f"Wrong RECORD entry for {name}")
    require(not remaining, f"Unrecorded files: {sorted(remaining)}")


def _platforms(tags: list[str], abi: str) -> set[str]:
    result = set()
    for tag in tags:
        prefix = f"{abi}-{abi}-"
        require(tag.startswith(prefix), f"Unexpected wheel tag {tag}")
        result.update(tag.removeprefix(prefix).split("."))
    return result


def _check_native(data: bytes, platform: str) -> None:
    """Verify the binary independently of the labels added by the cross-build."""
    if platform == "windows-x64":
        offset = int.from_bytes(data[60:64], "little")
        valid = data.startswith(b"MZ") and data[offset:offset + 6] == b"PE\0\0\x64\x86"
    elif platform.startswith("linux-"):
        machine = 183 if platform.endswith("aarch64") else 62
        valid = data.startswith(b"\x7fELF\x02\x01") and int.from_bytes(data[18:20], "little") == machine
    else:
        cpu = 0x0100000C if platform.endswith("aarch64") else 0x01000007
        valid = data.startswith(b"\xcf\xfa\xed\xfe") and int.from_bytes(data[4:8], "little") == cpu
    require(valid, f"Native extension does not target {platform}")


def check_wheel(path: Path, abi: str, platform: str | None = None) -> None:
    require(path.name.startswith(f"{PREFIX}-{abi}-{abi}-") and path.suffix == ".whl", f"Unexpected wheel {path.name}")
    expected_tags = _platforms([path.stem.removeprefix(f"{PREFIX}-")], abi)
    if platform is not None:
        require(all(re.fullmatch(PLATFORMS[platform], t) for t in expected_tags), f"Wrong platform for {platform}")
    info = f"{PREFIX}.dist-info"
    with zipfile.ZipFile(path) as wheel:
        paths: set[str] = set()
        files = set()
        for item in wheel.infolist():
            _add_path(paths, item.filename.removesuffix("/"))
            require(not stat.S_ISLNK(item.external_attr >> 16), f"Symlink in wheel {item.filename}")
            if not item.is_dir():
                files.add(item.filename)
        _verify_record(files, wheel.read, f"{info}/RECORD")
        python = _paths(PACKAGE, (".py", ".pyi", ".typed"))
        _check_contents(files, wheel.read, python)
        check_metadata(wheel.read(f"{info}/METADATA"))
        header = BytesHeaderParser().parsebytes(wheel.read(f"{info}/WHEEL"))
        require(header["Root-Is-Purelib"] == "false", "Native wheel marked as pure Python")
        require(_platforms(header.get_all("Tag", []), abi) == expected_tags, "Wheel tags disagree with filename")
        entry_points = ConfigParser(interpolation=None)
        entry_points.read_string(wheel.read(f"{info}/entry_points.txt").decode())
        require(dict(entry_points["console_scripts"]) == PROJECT["scripts"], "Unexpected console scripts")
        extensions = [n for n in files if n.startswith(f"{PACKAGE}/_rust.") and n.endswith((".pyd", ".so"))]
        require(len(extensions) == 1, f"Unexpected Rust extensions {extensions}")
        extension = extensions[0]
        require(f".{abi}-" in extension or f".cpython-{abi[2:]}-" in extension, "Extension ABI mismatch")
        require(extension.endswith(".pyd") == all(t.startswith("win") for t in expected_tags), "Wrong extension platform")
        if platform is not None:
            _check_native(wheel.read(extension), platform)
        license_name = PROJECT["license"]["file"]
        require(
            _text(wheel.read(f"{info}/licenses/{license_name}")) == _text((ROOT / license_name).read_bytes()),
            "License differs from checkout",
        )
        for name in files - python - {extension}:
            require(name.startswith(f"{info}/") and name.endswith((
                "/METADATA", "/WHEEL", "/RECORD", "/entry_points.txt", "/LICENSE", ".cyclonedx.json",
            )), f"Unexpected wheel file {name}")


def check_source(dist: Path) -> None:
    archives = list(dist.glob("*.tar.gz"))
    require(len(archives) == 1 and archives[0].name == f"{PREFIX}.tar.gz", f"Unexpected archives {archives}")
    with tarfile.open(archives[0], "r:gz") as source:
        paths: set[str] = set()
        files: set[str] = set()
        for member in source.getmembers():
            _add_path(paths, member.name)
            require(member.isfile() or member.isdir(), f"Invalid archive entry {member.name}")
            require(member.name == PREFIX or member.name.startswith(f"{PREFIX}/"), f"Wrong source root {member.name}")
            if member.isfile():
                files.add(member.name.removeprefix(f"{PREFIX}/"))

        def read(name: str) -> bytes:
            entry = source.extractfile(f"{PREFIX}/{name}")
            if entry is None:
                raise ValueError(f"Missing {name}")
            with entry:
                return entry.read()

        expected = _paths(PACKAGE, (".py", ".pyi", ".typed"))
        expected.update(_paths("crates/futu/src", (".rs",)))
        expected.update(_paths("crates/futu/proto", (".proto",)))
        expected.update({
            "pyproject.toml", "Cargo.toml", "Cargo.lock", "crates/futu/Cargo.toml", "crates/futu/build.rs",
            PROJECT["readme"], PROJECT["license"]["file"],
        })
        _check_contents(files, read, expected)
        extra = files - expected - {"PKG-INFO", "crates/futu/proto/.gitkeep"}
        require(not extra, f"Unexpected source files {sorted(extra)}")
        check_metadata(read("PKG-INFO"))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dist", type=Path)
    parser.add_argument("--tag")
    parser.add_argument("--source", action="store_true", help="Check the source archive instead of wheels")
    parser.add_argument("--python", choices=PYTHONS, help="Check only this interpreter in a single-wheel build")
    parser.add_argument("--platform", choices=PLATFORMS, help="Expected release target for every wheel")
    args = parser.parse_args()
    check_versions(args.tag)
    if args.source:
        check_source(args.dist)
    else:
        versions = [args.python] if args.python else PYTHONS
        wheels = list(args.dist.glob("*.whl"))
        require(len(wheels) == len(versions), f"Expected one wheel each for {versions}, found {len(wheels)}")
        for version in versions:
            abi = "cp" + version.replace(".", "")
            candidates = [p for p in wheels if p.name.startswith(f"{PREFIX}-{abi}-{abi}-")]
            require(len(candidates) == 1, f"Expected one {abi} wheel, found {len(candidates)}")
            check_wheel(candidates[0], abi, args.platform)
    print(f"Verified {PREFIX} {'source archive' if args.source else 'wheels'}")


if __name__ == "__main__":
    main()
