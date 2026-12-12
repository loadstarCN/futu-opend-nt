use prost::Message;
use crate::client::FutuClient;
use super::account::TradeError;

const PROTO_TRD_PLACE_ORDER: u32 = 2202;
const PROTO_TRD_MODIFY_ORDER: u32 = 2205;

/// Combo orders only return the opaque server ID. Preserve numeric IDs for
/// callers using the original single-security API.
pub enum OrderId {
    Numeric(u64),
    Extended(String),
}

impl From<u64> for OrderId {
    fn from(value: u64) -> Self {
        Self::Numeric(value)
    }
}

/// Place a new order.
#[allow(clippy::too_many_arguments)]
pub async fn place_order(
    client: &FutuClient,
    trd_env: i32,
    acc_id: u64,
    trd_market: i32,
    trd_side: i32,
    order_type: i32,
    code: String,
    qty: f64,
    price: Option<f64>,
    adjust_limit: Option<f64>,
    sec_market: Option<i32>,
    remark: Option<String>,
    time_in_force: Option<i32>,
    fill_outside_rth: Option<bool>,
    aux_price: Option<f64>,
    trail_type: Option<i32>,
    trail_value: Option<f64>,
    trail_spread: Option<f64>,
) -> Result<crate::generated::trd_place_order::Response, TradeError> {
    place_order_in_session(
        client, trd_env, acc_id, trd_market, trd_side, order_type, code, qty,
        price, adjust_limit, sec_market, remark, time_in_force, fill_outside_rth,
        aux_price, trail_type, trail_value, trail_spread, None,
    ).await
}

fn check_order_session(
    order: &crate::generated::trd_place_order::C2s,
    version: Option<i32>,
    build: Option<i32>,
) -> Result<(), TradeError> {
    use crate::generated::common::Session;
    use crate::generated::trd_common::{OrderType, TimeInForce, TrdEnv, TrdMarket, TrdSecMarket};
    let Some(raw) = order.session else { return Ok(()) };
    let session = match Session::try_from(raw) {
        Ok(Session::None) | Err(_) => return Err(TradeError::InvalidOrder("unknown US order session")),
        Ok(value) => value,
    };
    if order.fill_outside_rth.is_some() {
        return Err(TradeError::InvalidOrder("session and fill_outside_rth are mutually exclusive"));
    }
    if order.header.trd_market != TrdMarket::Us as i32
        || order.sec_market.is_some_and(|market| market != TrdSecMarket::Us as i32)
        || order.order_type != OrderType::Normal as i32
        || !order.price.is_some_and(|price| price.is_finite() && price > 0.0)
    {
        return Err(TradeError::InvalidOrder("session requires a US limit order"));
    }
    match TrdEnv::try_from(order.header.trd_env) {
        Ok(TrdEnv::Real) => (),
        Ok(TrdEnv::Simulate) if session == Session::Rth => (),
        _ => return Err(TradeError::InvalidOrder("extended hours require a US real account")),
    }
    let tif = TimeInForce::try_from(order.time_in_force.unwrap_or(TimeInForce::Day as i32));
    if !matches!(tif, Ok(TimeInForce::Day | TimeInForce::Gtc))
        || (session == Session::Overnight && tif != Ok(TimeInForce::Day))
    {
        return Err(TradeError::InvalidOrder("unsupported time in force for US order session"));
    }
    // Session.ALL arrived in 9.4.5408. InitConnect omits the build number.
    // Never allow an older server to silently discard this constraint.
    if version.is_none_or(|v| v < 904 || (v == 904 && build.is_none_or(|n| n < 5408))) {
        return Err(TradeError::InvalidOrder("explicit US order session requires OpenD 9.4.5408 or newer"));
    }
    Ok(())
}

/// Place a single order with an optional, explicit US trading session.
#[allow(clippy::too_many_arguments)]
pub async fn place_order_in_session(
    client: &FutuClient,
    trd_env: i32,
    acc_id: u64,
    trd_market: i32,
    trd_side: i32,
    order_type: i32,
    code: String,
    qty: f64,
    price: Option<f64>,
    adjust_limit: Option<f64>,
    sec_market: Option<i32>,
    remark: Option<String>,
    time_in_force: Option<i32>,
    fill_outside_rth: Option<bool>,
    aux_price: Option<f64>,
    trail_type: Option<i32>,
    trail_value: Option<f64>,
    trail_spread: Option<f64>,
    session: Option<i32>,
) -> Result<crate::generated::trd_place_order::Response, TradeError> {
    let version = client.init_response().map(|info| info.server_ver);
    let build = if session.is_some() && version == Some(904) {
        client.get_server_build_no().await.ok()
    } else {
        None
    };
    let header = crate::generated::trd_common::TrdHeader {
        trd_env,
        acc_id,
        trd_market,
    };

    let conn_id = client.connection().conn_id().await;
    let serial_no = client.connection().next_serial();
    let c2s = crate::generated::trd_place_order::C2s {
        packet_id: crate::generated::common::PacketId {
            conn_id,
            serial_no,
        },
        header,
        trd_side,
        order_type,
        code,
        qty,
        price,
        adjust_price: None,
        adjust_side_and_limit: adjust_limit,
        sec_market,
        remark,
        time_in_force,
        fill_outside_rth,
        aux_price,
        trail_type,
        trail_value,
        trail_spread,
        session,
    };
    check_order_session(&c2s, version, build)?;

    let request = crate::generated::trd_place_order::Request { c2s };
    let body = request.encode_to_vec();

    let resp = client.request(PROTO_TRD_PLACE_ORDER, &body).await
        .map_err(TradeError::Connection)?;

    let response = crate::generated::trd_place_order::Response::decode(resp.body.as_slice())
        .map_err(|e| TradeError::Decode(e.to_string()))?;

    if response.ret_type != 0 {
        return Err(TradeError::Server {
            ret_type: response.ret_type,
            msg: response.ret_msg.unwrap_or_default(),
        });
    }

    let ack = super::checked_payload(response.s2c.as_ref(), header, |data| &data.header)?;
    if ack.order_id.unwrap_or_default() == 0 {
        return Err(TradeError::Decode("missing numeric venue order ID".into()));
    }
    Ok(response)
}

/// Modify an existing order.
#[allow(clippy::too_many_arguments)]
pub async fn modify_order(
    client: &FutuClient,
    trd_env: i32,
    acc_id: u64,
    trd_market: i32,
    order_id: impl Into<OrderId>,
    modify_order_op: i32,
    qty: Option<f64>,
    price: Option<f64>,
    adjust_limit: Option<f64>,
    aux_price: Option<f64>,
    trail_type: Option<i32>,
    trail_value: Option<f64>,
    trail_spread: Option<f64>,
) -> Result<crate::generated::trd_modify_order::Response, TradeError> {
    let (order_id, order_id_ex) = match order_id.into() {
        OrderId::Numeric(0) => return Err(TradeError::InvalidOrder("missing numeric venue order ID")),
        OrderId::Numeric(id) => (id, None),
        OrderId::Extended(id) => {
            use crate::generated::trd_common::{ModifyOrderOp, TrdEnv, TrdMarket};
            if trd_env != TrdEnv::Simulate as i32 || trd_market != TrdMarket::Us as i32 {
                return Err(TradeError::InvalidOrder("extended order IDs require US simulation"));
            }
            if acc_id == 0 || id.is_empty() || id == "0" || id.chars().any(char::is_whitespace) {
                return Err(TradeError::InvalidOrder("missing account or extended order ID"));
            }
            if !matches!(ModifyOrderOp::try_from(modify_order_op), Ok(ModifyOrderOp::Normal | ModifyOrderOp::Cancel))
                || qty.is_some_and(|q| !q.is_finite() || q <= 0.0 || q.fract() != 0.0)
                || price.is_some_and(|p| !p.is_finite())
                || aux_price.is_some() || trail_type.is_some() || trail_value.is_some() || trail_spread.is_some()
            {
                return Err(TradeError::InvalidOrder("invalid combo modification"));
            }
            // Field 3 is still required by proto2, even when using field 16.
            (0, Some(id))
        }
    };
    let header = crate::generated::trd_common::TrdHeader {
        trd_env,
        acc_id,
        trd_market,
    };

    let conn_id = client.connection().conn_id().await;
    let serial_no = client.connection().next_serial();
    let c2s = crate::generated::trd_modify_order::C2s {
        packet_id: crate::generated::common::PacketId {
            conn_id,
            serial_no,
        },
        header,
        order_id,
        order_id_ex,
        modify_order_op,
        qty,
        price,
        adjust_price: None,
        adjust_side_and_limit: adjust_limit,
        aux_price,
        trail_type,
        trail_value,
        trail_spread,
        ..Default::default()
    };

    let request = crate::generated::trd_modify_order::Request { c2s };
    let body = request.encode_to_vec();

    let resp = client.request(PROTO_TRD_MODIFY_ORDER, &body).await
        .map_err(TradeError::Connection)?;

    let response = crate::generated::trd_modify_order::Response::decode(resp.body.as_slice())
        .map_err(|e| TradeError::Decode(e.to_string()))?;

    if response.ret_type != 0 {
        return Err(TradeError::Server {
            ret_type: response.ret_type,
            msg: response.ret_msg.unwrap_or_default(),
        });
    }

    let ack = super::checked_payload(response.s2c.as_ref(), header, |data| &data.header)?;
    let matches = match &request.c2s.order_id_ex {
        Some(id) => ack.order_id_ex.as_ref() == Some(id),
        None => ack.order_id == order_id,
    };
    if !matches {
        return Err(TradeError::Decode("modification response order ID mismatch".into()));
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::check_order_session;
    use prost::Message;

    const PROTO_TRD_PLACE_ORDER: u32 = 2202;
    const PROTO_TRD_MODIFY_ORDER: u32 = 2205;

    #[test]
    fn test_proto_id_constants() {
        assert_eq!(PROTO_TRD_PLACE_ORDER, 2202);
        assert_eq!(PROTO_TRD_MODIFY_ORDER, 2205);
    }

    #[test]
    fn explicit_order_session_requires_a_confirmed_build_and_compatible_account() {
        let mut order = crate::generated::trd_place_order::C2s {
            header: crate::generated::trd_common::TrdHeader {
                trd_env: 0,
                acc_id: 123,
                trd_market: 2,
            },
            order_type: 1,
            price: Some(20.0),
            session: Some(1),
            ..Default::default()
        };
        for version in [None, Some(0), Some(904)] {
            assert!(check_order_session(&order, version, None).is_err());
        }
        assert!(check_order_session(&order, Some(904), Some(5407)).is_err());
        assert!(check_order_session(&order, Some(904), Some(5408)).is_ok());
        assert!(check_order_session(&order, Some(906), None).is_ok());
        order.session = Some(3);
        assert!(check_order_session(&order, Some(906), None).is_err());
        order.header.trd_env = 1;
        assert!(check_order_session(&order, Some(906), None).is_ok());
        order.fill_outside_rth = Some(false);
        assert!(check_order_session(&order, Some(906), None).is_err());
        order.session = None;
        assert!(check_order_session(&order, None, None).is_ok());
    }

    #[test]
    fn test_place_order_request_encode_decode() {
        let c2s = crate::generated::trd_place_order::C2s {
            packet_id: crate::generated::common::PacketId {
                conn_id: 100,
                serial_no: 1,
            },
            header: crate::generated::trd_common::TrdHeader {
                trd_env: 0,
                acc_id: 12345,
                trd_market: 1,
            },
            trd_side: 1,
            order_type: 1,
            code: "00700".to_string(),
            qty: 100.0,
            price: Some(350.0),
            sec_market: Some(1),
            remark: Some("test order".to_string()),
            time_in_force: Some(0),
            fill_outside_rth: Some(false),
            aux_price: Some(345.0),
            trail_type: Some(1),
            trail_value: Some(5.0),
            trail_spread: Some(0.5),
            ..Default::default()
        };
        let request = crate::generated::trd_place_order::Request { c2s };
        let encoded = request.encode_to_vec();
        let decoded = crate::generated::trd_place_order::Request::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.c2s.code, "00700");
        assert_eq!(decoded.c2s.qty, 100.0);
        assert_eq!(decoded.c2s.price, Some(350.0));
        assert_eq!(decoded.c2s.sec_market, Some(1));
        assert_eq!(decoded.c2s.header.acc_id, 12345);
        assert_eq!(decoded.c2s.remark, Some("test order".to_string()));
    }

    #[test]
    fn test_place_order_optional_fields() {
        let c2s = crate::generated::trd_place_order::C2s {
            packet_id: crate::generated::common::PacketId {
                conn_id: 1,
                serial_no: 1,
            },
            header: crate::generated::trd_common::TrdHeader {
                trd_env: 0,
                acc_id: 1,
                trd_market: 1,
            },
            trd_side: 1,
            order_type: 2,
            code: "AAPL".to_string(),
            qty: 10.0,
            price: None,
            adjust_price: None,
            adjust_side_and_limit: None,
            sec_market: None,
            remark: None,
            time_in_force: None,
            fill_outside_rth: None,
            aux_price: None,
            trail_type: None,
            trail_value: None,
            trail_spread: None,
            ..Default::default()
        };
        let request = crate::generated::trd_place_order::Request { c2s };
        let encoded = request.encode_to_vec();
        let decoded = crate::generated::trd_place_order::Request::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.c2s.code, "AAPL");
        assert_eq!(decoded.c2s.order_type, 2);
        assert!(decoded.c2s.price.is_none());
        assert!(decoded.c2s.sec_market.is_none());
        assert!(decoded.c2s.remark.is_none());
    }

    #[test]
    fn test_modify_order_request_encode_decode() {
        let c2s = crate::generated::trd_modify_order::C2s {
            packet_id: crate::generated::common::PacketId {
                conn_id: 200,
                serial_no: 5,
            },
            header: crate::generated::trd_common::TrdHeader {
                trd_env: 1,
                acc_id: 99999,
                trd_market: 2,
            },
            order_id: 123456789,
            modify_order_op: 1,
            qty: Some(50.0),
            price: Some(175.5),
            ..Default::default()
        };
        let request = crate::generated::trd_modify_order::Request { c2s };
        let encoded = request.encode_to_vec();
        let decoded = crate::generated::trd_modify_order::Request::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.c2s.order_id, 123456789);
        assert_eq!(decoded.c2s.modify_order_op, 1);
        assert_eq!(decoded.c2s.qty, Some(50.0));
        assert_eq!(decoded.c2s.price, Some(175.5));
        assert_eq!(decoded.c2s.header.trd_env, 1);
    }

    #[test]
    fn test_place_order_response_success() {
        let response = crate::generated::trd_place_order::Response {
            ret_type: 0,
            ret_msg: None,
            err_code: None,
            s2c: Some(crate::generated::trd_place_order::S2c {
                header: crate::generated::trd_common::TrdHeader {
                    trd_env: 0,
                    acc_id: 12345,
                    trd_market: 1,
                },
                order_id: Some(987654321),
                order_id_ex: Some("ORD-987654321".to_string()),
            }),
        };
        let encoded = response.encode_to_vec();
        let decoded = crate::generated::trd_place_order::Response::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.ret_type, 0);
        let s2c = decoded.s2c.unwrap();
        assert_eq!(s2c.order_id, Some(987654321));
        assert_eq!(s2c.order_id_ex, Some("ORD-987654321".to_string()));
    }

    #[test]
    fn test_place_order_response_error() {
        let response = crate::generated::trd_place_order::Response {
            ret_type: -1,
            ret_msg: Some("insufficient funds".to_string()),
            err_code: Some(2001),
            s2c: None,
        };
        let encoded = response.encode_to_vec();
        let decoded = crate::generated::trd_place_order::Response::decode(encoded.as_slice()).unwrap();
        assert_eq!(decoded.ret_type, -1);
        assert_eq!(decoded.ret_msg.unwrap(), "insufficient funds");
        assert!(decoded.s2c.is_none());
    }
}
