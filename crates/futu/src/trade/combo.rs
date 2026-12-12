//! Native OpenD option combos. A single request carries all legs and one net limit.

use prost::Message;

use super::TradeError;
use crate::client::FutuClient;
use crate::generated::common::PacketId;
use crate::generated::qot_common::{ComboLeg, QotMarket, Security};
use crate::generated::trd_common::{OrderType, TimeInForce, TrdEnv, TrdHeader, TrdMarket, TrdSide};
use crate::generated::trd_place_combo_order::{C2s, Request, Response};

const PROTO_TRD_PLACE_COMBO_ORDER: u32 = 2227;

/// (QotMarket, raw security code, TrdSide, absolute quantity ratio).
pub type ComboLegInput = (i32, String, i32, u32);

fn request(
    packet_id: PacketId,
    header: TrdHeader,
    legs: Vec<ComboLegInput>,
    qty: f64,
    price: f64,
    remark: Option<String>,
) -> Result<Request, TradeError> {
    use TradeError::InvalidOrder;

    if header.trd_env != TrdEnv::Simulate as i32 || header.trd_market != TrdMarket::Us as i32 {
        return Err(InvalidOrder("combos require US simulation"));
    }
    if header.acc_id == 0 || !(2..=4).contains(&legs.len()) {
        return Err(InvalidOrder("expected an account and 2 to 4 combo legs"));
    }
    if !qty.is_finite() || qty <= 0.0 || qty.fract() != 0.0 || !price.is_finite() {
        return Err(InvalidOrder(
            "expected whole positive quantity and finite net price",
        ));
    }
    if remark.as_ref().is_some_and(|s| s.len() > 64) {
        return Err(InvalidOrder("remark exceeds 64 bytes"));
    }
    let mut combo_legs: Vec<ComboLeg> = Vec::with_capacity(legs.len());
    for (market, code, side, ratio) in legs {
        if market != QotMarket::UsSecurity as i32
            || code.is_empty()
            || code.chars().any(char::is_whitespace)
            || !matches!(TrdSide::try_from(side), Ok(TrdSide::Buy | TrdSide::Sell))
            || ratio == 0
            || qty * f64::from(ratio) > 9_007_199_254_740_991.0
        {
            return Err(InvalidOrder("invalid US combo leg, side or ratio"));
        }
        if combo_legs.iter().any(|leg| leg.security.code == code) {
            return Err(InvalidOrder("duplicate combo leg"));
        }
        combo_legs.push(ComboLeg {
            security: Security { market, code },
            side: Some(side),
            qty_ratio: Some(f64::from(ratio)),
            ..Default::default()
        });
    }

    Ok(Request {
        c2s: C2s {
            packet_id,
            header,
            combo_legs,
            qty,
            price: Some(price),
            order_type: OrderType::Normal as i32,
            time_in_force: Some(TimeInForce::Day as i32),
            remark,
            ..Default::default()
        },
    })
}

/// Submit a DAY limit order to a US simulated account. Never retry a write.
pub async fn place_combo_order(
    client: &FutuClient,
    header: TrdHeader,
    legs: Vec<ComboLegInput>,
    qty: f64,
    price: f64,
    remark: Option<String>,
) -> Result<Response, TradeError> {
    let packet_id = PacketId {
        conn_id: client.connection().conn_id().await,
        serial_no: client.connection().next_serial(),
    };
    let request = request(packet_id, header, legs, qty, price, remark)?;
    if !super::supports_release(client, 1007, 6708).await {
        return Err(TradeError::InvalidOrder("option combos require OpenD 10.7.6708 or newer"));
    }
    let body = request.encode_to_vec();
    let reply = client.request(PROTO_TRD_PLACE_COMBO_ORDER, &body).await?;
    let response =
        Response::decode(reply.body.as_slice()).map_err(|e| TradeError::Decode(e.to_string()))?;
    if response.ret_type != 0 {
        return Err(TradeError::Server {
            ret_type: response.ret_type,
            msg: response.ret_msg.unwrap_or_default(),
        });
    }
    let ack = super::checked_payload(response.s2c.as_ref(), header, |data| &data.header)?;
    let id = ack.order_id_ex.as_deref().unwrap_or_default();
    if id.is_empty() || id == "0" || id.chars().any(char::is_whitespace) {
        return Err(TradeError::Decode("missing or invalid combo order ID".into()));
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account() -> TrdHeader {
        TrdHeader {
            trd_env: 0,
            acc_id: 42,
            trd_market: 2,
        }
    }

    fn legs() -> Vec<ComboLegInput> {
        vec![
            (11, "AAPL270115C195000".into(), 1, 1),
            (11, "AAPL270115C200000".into(), 2, 2),
            (11, "AAPL270115C205000".into(), 1, 1),
        ]
    }

    #[test]
    fn butterfly_is_one_day_limit_with_unsigned_ratios() {
        let packet = PacketId {
            conn_id: 7,
            serial_no: 123,
        };
        let req = request(packet, account(), legs(), 3.0, -0.25, Some("CID".into())).unwrap();
        let wire = Request::decode(req.encode_to_vec().as_slice()).unwrap().c2s;
        assert_eq!(wire.packet_id.serial_no, 123);
        assert_eq!(wire.header, account());
        assert_eq!(wire.combo_legs.len(), 3);
        assert_eq!(wire.combo_legs[1].side, Some(2));
        assert_eq!(wire.combo_legs[1].qty_ratio, Some(2.0));
        assert_eq!(wire.qty, 3.0);
        assert_eq!(wire.price, Some(-0.25));
        assert_eq!(wire.order_type, 1);
        assert_eq!(wire.time_in_force, Some(0));
        assert_eq!(wire.remark.as_deref(), Some("CID"));
    }

    #[test]
    fn rejects_unsupported_requests_before_sending() {
        let check = |h, l, q, p| request(PacketId::default(), h, l, q, p, None).is_err();
        assert!(check(
            TrdHeader {
                trd_env: 1,
                ..account()
            },
            legs(),
            1.0,
            1.0
        ));
        assert!(check(
            TrdHeader {
                trd_market: 1,
                ..account()
            },
            legs(),
            1.0,
            1.0
        ));
        assert!(check(account(), vec![], 1.0, 1.0));
        assert!(check(account(), legs(), 1.5, 1.0));
        assert!(check(account(), legs(), 1.0, f64::NAN));
        let mut invalid = legs();
        invalid[1].3 = 0;
        assert!(check(account(), invalid, 1.0, 1.0));
        let mut duplicate = legs();
        duplicate.push(legs()[0].clone());
        assert!(check(account(), duplicate, 1.0, 1.0));
    }
}
