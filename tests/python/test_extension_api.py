"""Keep the installed Python declarations aligned with PyO3's public call interface."""

import ast
import inspect
import subprocess
import sys
from pathlib import Path

import pytest

rust = pytest.importorskip("futu_opend_nt._rust")


def test_importing_transport_preserves_lazy_framework_loading():
    subprocess.run(
        [sys.executable, "-c", """
import sys
import futu_opend_nt
from futu_opend_nt import _rust
assert 'FutuDataClientConfig' in dir(futu_opend_nt)
assert not any(k == 'nautilus_trader' or k.startswith('nautilus_trader.') for k in sys.modules)
"""],
        check=True, timeout=30,
    )


def _stub_signature(method: ast.FunctionDef) -> list[tuple]:
    args = method.args
    assert not args.vararg and not args.kwarg
    positional = [*args.posonlyargs, *args.args]
    assert positional[0].arg == "self"
    defaults = [None] * (len(positional) - len(args.defaults)) + args.defaults
    result = []
    for i, (arg, default) in enumerate(zip(positional, defaults, strict=True)):
        if i:
            kind = (
                inspect.Parameter.POSITIONAL_ONLY
                if i < len(args.posonlyargs)
                else inspect.Parameter.POSITIONAL_OR_KEYWORD
            )
            result.append(
                (arg.arg, kind, ast.literal_eval(default) if default is not None else inspect.Parameter.empty)
            )
    for arg, default in zip(args.kwonlyargs, args.kw_defaults, strict=True):
        result.append(
            (
                arg.arg,
                inspect.Parameter.KEYWORD_ONLY,
                ast.literal_eval(default) if default is not None else inspect.Parameter.empty,
            )
        )
    return result


def test_client_stubs_match_the_installed_extension():
    # Read the file next to the loaded extension even when running outside the checkout.
    path = Path(rust.__file__).with_name("_rust.pyi")
    tree = ast.parse(path.read_text(encoding="utf-8"))
    client = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "PyFutuClient")
    stubs = {m.name: m for m in client.body if isinstance(m, ast.FunctionDef) and not m.name.startswith("_")}
    public = {
        name
        for name in dir(rust.PyFutuClient)
        if not name.startswith("_") and callable(getattr(rust.PyFutuClient, name))
    }
    assert stubs.keys() == public
    for name, stub in stubs.items():
        params = list(inspect.signature(getattr(rust.PyFutuClient, name)).parameters.values())
        actual = [(p.name, p.kind, p.default) for p in params[1:]]
        assert _stub_signature(stub) == actual, name
