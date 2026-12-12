pub mod account;
pub mod combo;
pub mod order;
pub mod push;
pub mod query;

pub use account::TradeError;

use crate::generated::trd_common::TrdHeader;

/// InitConnect omits the build number. Resolve it only on the boundary
/// release, on the same socket which will carry the order.
async fn supports_release(client: &crate::client::FutuClient, version: i32, build: i32) -> bool {
    let Some(info) = client.init_response() else { return false };
    info.server_ver > version || (info.server_ver == version
        && client.get_server_build_no().await.is_ok_and(|current| current >= build))
}

/// An empty or misrouted success must never look like an empty account or
/// a confirmed command. Keep raw account identifiers out of error messages.
fn checked_payload<T>(
    payload: Option<&T>,
    expected: TrdHeader,
    header: impl FnOnce(&T) -> &TrdHeader,
) -> Result<&T, TradeError> {
    let data = payload.ok_or_else(|| TradeError::Decode("missing trade response payload".into()))?;
    let actual = header(data);
    if actual.acc_id != expected.acc_id || actual.trd_env != expected.trd_env {
        return Err(TradeError::Decode("response account or environment mismatch".into()));
    }
    if actual.trd_market != expected.trd_market {
        return Err(TradeError::Decode("response trading market mismatch".into()));
    }
    Ok(data)
}
