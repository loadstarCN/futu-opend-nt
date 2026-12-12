"""Verify a maturin build against the checkout before uploading artifacts."""

import argparse
import ast
import tarfile
import tomllib
import zipfile
from email.parser import BytesHeaderParser
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]
VERSION = PROJECT["version"]
PACKAGE = "futu_opend_nt"
PREFIX = f"{PACKAGE}-{VERSION}"
PYTHONS = [c.rsplit(" ", 1)[1] for c in PROJECT["classifiers"] if c.startswith("Programming Language :: Python :: 3.")]


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def check_versions(tag: str | None) -> None:
    if tag is not None:
        require(tag == f"v{VERSION}", f"Tag {tag} does not match v{VERSION}")
    cargo = tomllib.loads((ROOT / "crates/futu/Cargo.toml").read_text(encoding="utf-8"))["package"]
    require(cargo["name"] == PROJECT["name"] == "futu-opend-nt", "Distribution name mismatch")
    require(cargo["version"] == VERSION, "Cargo version mismatch")
    module = ast.parse((ROOT / PACKAGE / "__init__.py").read_text(encoding="utf-8"))
    versions = [
        ast.literal_eval(node.value)
        for node in module.body
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "__version__" for target in node.targets)
    ]
    require(versions == [VERSION], "Python __version__ mismatch")


def check_metadata(data: bytes) -> None:
    metadata = BytesHeaderParser().parsebytes(data)
    require(metadata["Name"] == PROJECT["name"], "Wrong package name")
    require(metadata["Version"] == VERSION, "Wrong artifact version")
    require(metadata["Requires-Python"] == PROJECT["requires-python"], "Python minimum mismatch")
    require(set(PROJECT["classifiers"]) <= set(metadata.get_all("Classifier", [])), "Missing classifiers")
    readme = (ROOT / PROJECT["readme"]).read_bytes().replace(b"\r\n", b"\n").strip()
    require(data.replace(b"\r\n", b"\n").strip().endswith(readme), "Stale package description")


def check_files(names: set[str]) -> None:
    for path in (ROOT / PACKAGE).rglob("*"):
        if path.suffix in {".py", ".pyi", ".typed"}:
            name = path.relative_to(ROOT).as_posix()
            require(name in names, f"Missing {name}")
    for name in names:
        require(not name.lower().endswith((".pem", ".key", ".pyc", ".pdb", ".log")), f"Unexpected file {name}")


def check_wheel(path: Path, abi: str) -> None:
    require(path.name.startswith(f"{PREFIX}-{abi}-{abi}-"), f"Unexpected wheel {path.name}")
    info = f"{PREFIX}.dist-info"
    with zipfile.ZipFile(path) as wheel:
        require(wheel.testzip() is None, f"Damaged wheel {path}")
        files = set(wheel.namelist())
        check_files(files)
        check_metadata(wheel.read(f"{info}/METADATA"))
        tags = BytesHeaderParser().parsebytes(wheel.read(f"{info}/WHEEL")).get_all("Tag", [])
        require(any(t.startswith(f"{abi}-{abi}-") for t in tags), f"Wrong wheel tags {tags}")
        entry_points = wheel.read(f"{info}/entry_points.txt").decode().replace(" ", "")
        require("futu-opend-nt=futu_opend_nt.cli:main" in entry_points.splitlines(), "Missing doctor entry point")
        extensions = [n for n in files if n.startswith(f"{PACKAGE}/_rust.") and n.endswith((".pyd", ".so"))]
        require(len(extensions) == 1, f"Unexpected Rust extensions {extensions}")
        require(f".{abi}-" in extensions[0] or f".cpython-{abi[2:]}-" in extensions[0], "Extension ABI mismatch")


def check_source(dist: Path) -> None:
    archives = list(dist.glob("*.tar.gz"))
    require(len(archives) == 1 and archives[0].name == f"{PREFIX}.tar.gz", f"Unexpected archives {archives}")
    with tarfile.open(archives[0], "r:gz") as source:
        files = {m.name.removeprefix(f"{PREFIX}/") for m in source.getmembers() if m.isfile()}
        check_files(files)
        for name in ("pyproject.toml", "Cargo.toml", "Cargo.lock", "crates/futu/Cargo.toml", "crates/futu/build.rs"):
            require(name in files, f"Missing {name}")
        lockfile = source.extractfile(f"{PREFIX}/Cargo.lock")
        if lockfile is None:
            raise ValueError("Missing Cargo.lock")
        with (ROOT / "Cargo.lock").open("rb") as expected:
            require(tomllib.load(lockfile) == tomllib.load(expected), "Source package changed the Rust lockfile")
        for folder, pattern in (("crates/futu/src", "*.rs"), ("crates/futu/proto", "*.proto")):
            for path in (ROOT / folder).rglob(pattern):
                name = path.relative_to(ROOT).as_posix()
                require(name in files, f"Missing {name}")
        require(not any(n.endswith((".whl", ".so", ".pyd", ".exe")) for n in files), "Binary in source package")
        metadata = source.extractfile(f"{PREFIX}/PKG-INFO")
        if metadata is None:
            raise ValueError("Missing PKG-INFO")
        check_metadata(metadata.read())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dist", type=Path)
    parser.add_argument("--tag")
    parser.add_argument("--source", action="store_true", help="Check the source archive instead of wheels")
    parser.add_argument("--python", choices=PYTHONS, help="Check only this interpreter in a single-wheel build")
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
            check_wheel(candidates[0], abi)
    print(f"Verified {PREFIX} {'source archive' if args.source else 'wheels'}")


if __name__ == "__main__":
    main()
