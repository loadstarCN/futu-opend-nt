"""Tests for Futu adapter configuration."""

import pytest

from futu_opend_nt.config import FutuDataClientConfig, FutuExecClientConfig


def test_070_data_config_positional_arguments_keep_their_meaning():
    defaults = FutuDataClientConfig()
    # This is the public constructor order in the 0.7.0 wheels, including
    # inherited NautilusTrader fields. New options must not shift it.
    config = FutuDataClientConfig(
        False, defaults.instrument_provider, defaults.routing,
        "localhost", 23456, "upgrade-test", 100, None, 2.5, 2, False, 7.5, 4, True,
    )
    assert config == FutuDataClientConfig(
        host="localhost", port=23456, client_id="upgrade-test", request_timeout=2.5,
        rehab_type=2, reconnect=False, reconnect_interval=7.5, order_book_depth=4, allow_synthetic_quotes=True,
    )
    assert config.us_session == "NONE" and not config.publish_bar_updates


@pytest.mark.parametrize("kind", [FutuDataClientConfig, FutuExecClientConfig])
@pytest.mark.parametrize("field,value", [
    ("host", "  "), ("host", None), ("host", "abc\0def"), ("port", True), ("port", 0),
    ("port", 65536), ("port", "11111"), ("client_id", ""), ("client_ver", 2**31),
    ("client_ver", True), ("client_ver", -1), ("rsa_key_path", ""), ("rsa_key_path", 0),
    ("request_timeout", 2**64), ("request_timeout", 0), ("request_timeout", float("inf")),
    ("reconnect", "false"), ("reconnect_interval", 0), ("reconnect_interval", float("nan")),
    ("reconnect_interval", -1), ("reconnect_interval", True),
])
def test_invalid_transport_is_rejected_by_both_factories_before_connect(kind, field, value):
    with pytest.raises(ValueError, match=field):
        kind(**{field: value})


@pytest.mark.parametrize("field,value", [
    ("order_book_depth", 0), ("order_book_depth", 11), ("order_book_depth", True),
    ("handle_revised_bars", 1), ("publish_bar_updates", "false"), ("allow_synthetic_quotes", "false"),
])
def test_invalid_market_data_policy(field, value):
    with pytest.raises(ValueError, match=field):
        FutuDataClientConfig(**{field: value})


@pytest.mark.parametrize("field,value", [
    ("account_type", "unknown"), ("account_type", 0), ("security_firm", True), ("security_firm", -1),
    ("security_firm", 2**31), ("account_refresh_interval", -1), ("account_refresh_interval", float("nan")),
    ("account_refresh_interval", True), ("unlock_pwd_md5", 1), ("set_specific_venue", "false"),
])
def test_invalid_execution_policy(field, value):
    with pytest.raises(ValueError, match=field):
        FutuExecClientConfig(**{field: value})


@pytest.mark.parametrize("kind", [FutuDataClientConfig, FutuExecClientConfig])
def test_round_trip_transport_fields(kind):
    config = kind(port=65535, request_timeout=1.5, reconnect_interval=0.1)
    assert kind.parse(config.json()) == config



class TestFutuDataClientConfig:
    """Tests for FutuDataClientConfig."""

    def test_default_config(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig()
        assert config.host == "127.0.0.1"
        assert config.port == 11111
        assert config.client_id == "futu_opend_nt"
        assert config.client_ver == 100
        assert config.rsa_key_path is None

    def test_custom_config(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig(
            host="192.168.1.100",
            port=22222,
            client_id="my_client",
            client_ver=200,
        )
        assert config.host == "192.168.1.100"
        assert config.port == 22222
        assert config.client_id == "my_client"
        assert config.client_ver == 200

    def test_default_rehab_type(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig()
        assert config.rehab_type == 1

    def test_custom_rehab_type(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig(rehab_type=2)
        assert config.rehab_type == 2

    def test_no_rehab(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig(rehab_type=0)
        assert config.rehab_type == 0

    def test_default_reconnect(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig()
        assert config.reconnect is True
        assert config.reconnect_interval == 5.0

    def test_custom_reconnect(self):
        from futu_opend_nt.config import FutuDataClientConfig

        config = FutuDataClientConfig(reconnect=False, reconnect_interval=10.0)
        assert config.reconnect is False
        assert config.reconnect_interval == 10.0


class TestFutuExecClientConfig:
    """Tests for FutuExecClientConfig."""

    def test_default_config(self):
        from futu_opend_nt.config import FutuExecClientConfig

        config = FutuExecClientConfig()
        assert config.trd_env == 0
        assert config.acc_id == 0
        assert config.trd_market == 1
        assert config.unlock_pwd_md5 == ""

    def test_real_trading_config(self):
        from futu_opend_nt.config import FutuExecClientConfig

        config = FutuExecClientConfig(
            trd_env=1,
            acc_id=123456,
            trd_market=1,
            unlock_pwd_md5="abc123",
        )
        assert config.trd_env == 1
        assert config.acc_id == 123456
        assert config.unlock_pwd_md5 == "abc123"

    def test_default_reconnect(self):
        from futu_opend_nt.config import FutuExecClientConfig

        config = FutuExecClientConfig()
        assert config.reconnect is True
        assert config.reconnect_interval == 5.0

    def test_custom_reconnect(self):
        from futu_opend_nt.config import FutuExecClientConfig

        config = FutuExecClientConfig(reconnect=False, reconnect_interval=2.0)
        assert config.reconnect is False
        assert config.reconnect_interval == 2.0
