"""Check account, command and venue identity before touching the trade transport."""

import pytest

from futu_opend_nt.config import FutuExecClientConfig
from tests.python.test_execution import Harness


@pytest.fixture
def h():
    harness = Harness(unlock_pwd_md5="a" * 32)
    try:
        yield harness
    finally:
        harness.run(harness.client._disconnect())
        harness.run(harness.loop.shutdown_default_executor())
        harness.loop.close()


@pytest.mark.parametrize("env", [True, False, 1.0, "1", -1, 2, None])
def test_trading_environment_requires_an_explicit_integer(env):
    with pytest.raises(ValueError, match="trd_env"):
        FutuExecClientConfig(trd_env=env)


@pytest.mark.parametrize("key,value", [
    ("acc_id", None), ("acc_id", False), ("acc_id", -1), ("acc_id", 2**64),
    ("trd_market", True), ("trd_market", 0), ("trd_market", 2**31),
])
def test_invalid_account_or_market_is_never_an_automatic_selection(key, value):
    with pytest.raises(ValueError, match=key):
        FutuExecClientConfig(**{key: value})


def test_paper_session_never_unlocks_even_if_a_password_is_configured(h):
    h.run(h.client._unlock_if_configured())
    h.rust.unlock_trade.assert_not_called()


def test_explicit_live_unlock_does_not_expose_credential_in_logs_or_errors(h):
    secret = "a" * 32
    h.client._trd_env = 1
    assert secret not in str(h.client._config)
    assert secret not in repr(h.client._config)
    h.run(h.client._unlock_if_configured())
    h.rust.unlock_trade.assert_called_once_with(True, secret, 1)
    h.rust.unlock_trade.side_effect = RuntimeError("invalid password " + secret)
    with pytest.raises(RuntimeError, match="unlock") as error:
        h.run(h.client._unlock_if_configured())
    assert secret not in str(error.value)


@pytest.mark.parametrize("credential", ["", "not-a-digest", "x" * 32])
def test_optional_live_unlock_only_sends_a_valid_digest(credential):
    h = Harness(unlock_pwd_md5=credential)
    try:
        h.client._trd_env = 1
        if credential:
            with pytest.raises(ValueError, match="unlock_pwd_md5"):
                h.run(h.client._unlock_if_configured())
        else:
            h.run(h.client._unlock_if_configured())
        h.rust.unlock_trade.assert_not_called()
    finally:
        h.run(h.loop.shutdown_default_executor())
        h.loop.close()
