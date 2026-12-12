"""Exercise an installed wheel with the offline suite outside the checkout."""

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROJECT = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))["project"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-only", action="store_true", help="Only verify transport on hosts without Nautilus wheels")
    args = parser.parse_args()
    env = os.environ.copy()
    for key in ("PYTHONPATH", "PYTHONHOME", "PYTEST_ADDOPTS"):
        env.pop(key, None)
    with tempfile.TemporaryDirectory(prefix="futu-wheel-") as name:
        temp = Path(name)
        shutil.copy2(ROOT / "pyproject.toml", temp)
        shutil.copytree(
            ROOT / "examples", temp / "examples", ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
        )
        (temp / "examples/__init__.py").touch()
        for folder in ("python", "integration"):
            shutil.copytree(
                ROOT / "tests" / folder, temp / "tests" / folder,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
            )
        # Give the copied tests priority over unrelated site-packages named tests.
        (temp / "tests/__init__.py").touch()
        (temp / "tests/python/__init__.py").touch()

        def run(*command: str) -> None:
            subprocess.run(command, env=env, cwd=temp, check=True)

        run(
            sys.executable, "-I", "-c",
            """
import importlib.metadata as metadata
import platform
import sys
from pathlib import Path
import futu_opend_nt as adapter
from futu_opend_nt import _rust

dist = metadata.distribution("futu-opend-nt")
root = Path(adapter.__file__).resolve().parent
if dist.version != adapter.__version__ or dist.version != sys.argv[1]:
    raise SystemExit("Installed version does not match the candidate")
if root == Path(sys.argv[2]).resolve() or root != Path(dist.locate_file("futu_opend_nt")).resolve():
    raise SystemExit("Expected a non-editable wheel outside the source tree")
if Path(_rust.__file__).resolve().parent != root:
    raise SystemExit("Rust extension came from a different installation")
print("Tested wheel", adapter.__version__, platform.platform(), sys.version, _rust.__file__)
if sys.argv[3] == "full":
    for name in adapter.__all__:
        getattr(adapter, name)
    print("NautilusTrader", metadata.version("nautilus_trader"))
""",
            PROJECT["version"], str(ROOT / "futu_opend_nt"), "native" if args.native_only else "full",
        )
        if not args.native_only:
            cli = Path(sys.executable).parent / ("futu-opend-nt.exe" if os.name == "nt" else "futu-opend-nt")
            run(str(cli), "doctor", "--help")
        targets = [
            "tests/python/test_e2e_fake_opend.py",
            "tests/python/test_encrypted_opend.py",
            "tests/python/test_extension_api.py",
        ] if args.native_only else ["tests/python"]
        run(sys.executable, "-I", "-m", "pytest", *targets, "-q", "-rs", "--tb=short", "-W", "error::RuntimeWarning")


if __name__ == "__main__":
    main()
