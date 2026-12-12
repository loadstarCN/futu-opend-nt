//! Shared OpenD quote field mapping for queries, live pushes and contract lookups.

use pyo3::prelude::*;
use pyo3::types::PyDict;

use crate::generated::qot_common::{BasicQot, KLine, OptionStaticExData, Ticker};
use crate::generated::qot_get_security_snapshot::OptionSnapshotExData;

/// Preserve the broker's integer and high-precision fields independently.
pub(super) fn ticker_to_dict(py: Python<'_>, t: &Ticker) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("time", &t.time)?;
    dict.set_item("timestamp", t.timestamp)?;
    dict.set_item("price", t.price)?;
    dict.set_item("volume", t.volume)?;
    dict.set_item("hp_volume", t.hp_volume)?;
    dict.set_item("dir", t.dir)?;
    dict.set_item("sequence", t.sequence)?;
    dict.set_item("turnover", t.turnover)?;
    dict.set_item("type", t.r#type)?;
    dict.set_item("type_sign", t.type_sign)?;
    dict.set_item("push_data_type", t.push_data_type)?;
    Ok(dict.into_any().unbind())
}

pub(super) fn kline_to_dict(py: Python<'_>, kl: &KLine) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("time", &kl.time)?;
    dict.set_item("is_blank", kl.is_blank)?;
    dict.set_item("open_price", kl.open_price)?;
    dict.set_item("high_price", kl.high_price)?;
    dict.set_item("low_price", kl.low_price)?;
    dict.set_item("close_price", kl.close_price)?;
    dict.set_item("last_close_price", kl.last_close_price)?;
    dict.set_item("volume", kl.volume)?;
    dict.set_item("hp_volume", kl.hp_volume)?;
    dict.set_item("turnover", kl.turnover)?;
    dict.set_item("change_rate", kl.change_rate)?;
    dict.set_item("timestamp", kl.timestamp)?;
    Ok(dict.into_any().unbind())
}

// The two proto messages carry the same option fields under different tag
// numbers. Keep native units here (IV and premium in percentage points).
macro_rules! option_fields {
    ($dict:ident, $opt:ident) => {
        $dict.set_item("option_strike_price", $opt.strike_price)?;
        $dict.set_item("option_contract_size", $opt.contract_size)?;
        $dict.set_item("option_contract_size_float", $opt.contract_size_float)?;
        $dict.set_item("option_open_interest", $opt.open_interest)?;
        $dict.set_item("option_implied_volatility", $opt.implied_volatility)?;
        $dict.set_item("option_premium", $opt.premium)?;
        $dict.set_item("option_delta", $opt.delta)?;
        $dict.set_item("option_gamma", $opt.gamma)?;
        $dict.set_item("option_vega", $opt.vega)?;
        $dict.set_item("option_theta", $opt.theta)?;
        $dict.set_item("option_rho", $opt.rho)?;
        $dict.set_item("option_net_open_interest", $opt.net_open_interest)?;
        $dict.set_item("option_expiry_date_distance", $opt.expiry_date_distance)?;
        $dict.set_item("option_contract_nominal_value", $opt.contract_nominal_value)?;
        $dict.set_item("option_owner_lot_multiplier", $opt.owner_lot_multiplier)?;
        $dict.set_item("option_area_type", $opt.option_area_type)?;
        $dict.set_item("option_contract_multiplier", $opt.contract_multiplier)?;
        $dict.set_item("index_option_type", $opt.index_option_type)?;
    };
}

pub(super) fn basic_to_dict<'py>(py: Python<'py>, qot: &BasicQot) -> PyResult<Bound<'py, PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("market", qot.security.market)?;
    dict.set_item("code", &qot.security.code)?;
    dict.set_item("name", &qot.name)?;
    dict.set_item("is_suspended", qot.is_suspended)?;
    dict.set_item("sec_status", qot.sec_status)?;
    dict.set_item("cur_price", qot.cur_price)?;
    dict.set_item("price_spread", qot.price_spread)?;
    dict.set_item("volume", qot.volume)?;
    dict.set_item("hp_volume", qot.hp_volume)?;
    dict.set_item("high_price", qot.high_price)?;
    dict.set_item("open_price", qot.open_price)?;
    dict.set_item("low_price", qot.low_price)?;
    dict.set_item("last_close_price", qot.last_close_price)?;
    dict.set_item("turnover", qot.turnover)?;
    dict.set_item("turnover_rate", qot.turnover_rate)?;
    dict.set_item("amplitude", qot.amplitude)?;
    dict.set_item("update_time", &qot.update_time)?;
    dict.set_item("update_timestamp", qot.update_timestamp)?;
    if let Some(opt) = &qot.option_ex_data {
        option_fields!(dict, opt);
    }
    Ok(dict)
}

pub(super) fn add_snapshot_option(
    dict: &Bound<'_, PyDict>,
    opt: &OptionSnapshotExData,
) -> PyResult<()> {
    option_fields!(dict, opt);
    dict.set_item("option_owner_market", opt.owner.market)?;
    dict.set_item("option_owner_code", &opt.owner.code)?;
    dict.set_item("option_type", opt.r#type)?;
    dict.set_item("strike_time", &opt.strike_time)?;
    dict.set_item("strike_timestamp", opt.strike_timestamp)?;
    Ok(())
}

pub(super) fn add_static_option(
    dict: &Bound<'_, PyDict>,
    opt: &OptionStaticExData,
) -> PyResult<()> {
    dict.set_item("option_type", opt.r#type)?;
    dict.set_item("option_owner_market", opt.owner.market)?;
    dict.set_item("option_owner_code", &opt.owner.code)?;
    dict.set_item("strike_price", opt.strike_price)?;
    dict.set_item("strike_time", &opt.strike_time)?;
    if let Some(ts) = opt.strike_timestamp {
        dict.set_item("strike_timestamp", ts)?;
    }
    dict.set_item("is_suspended", opt.suspend)?;
    dict.set_item("index_option_type", opt.index_option_type)?;
    dict.set_item("expiration_cycle", opt.expiration_cycle)?;
    dict.set_item("option_standard_type", opt.option_standard_type)?;
    dict.set_item("option_settlement_mode", opt.option_settlement_mode)?;
    Ok(())
}
