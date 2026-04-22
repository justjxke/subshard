use anyhow::Result;
use redis::AsyncCommands;
use serde::Deserialize;

pub const TOTAL_SUBSHARDS: u64 = 21;
pub const TOTAL_SHARDS: u32 = 2;

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GatewayPayload {
    pub op: u8,
    #[serde(default)]
    pub t: Option<String>,
    #[serde(default)]
    pub d: Option<EventData>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct EventData {
    #[serde(default)]
    pub channel_id: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
}

pub fn parse_gateway_text(text: &str) -> Result<GatewayPayload> {
    Ok(serde_json::from_str(text)?)
}

pub fn target_subshard_from_ids(channel_id: Option<&str>, id: Option<&str>) -> u64 {
    channel_id
        .or(id)
        .and_then(|s| s.parse::<u64>().ok())
        .map(|id_u64| id_u64 % TOTAL_SUBSHARDS)
        .unwrap_or(0)
}

pub fn target_subshard(payload: &GatewayPayload) -> Option<u64> {
    if payload.op != 0 {
        return None;
    }

    let data = payload.d.as_ref()?;
    Some(target_subshard_from_ids(
        data.channel_id.as_deref(),
        data.id.as_deref(),
    ))
}

pub fn stream_key(subshard: u64) -> String {
    format!("subshard:{subshard}")
}

pub async fn append_event(
    redis_conn: &mut redis::aio::MultiplexedConnection,
    stream_key: &str,
    text: &str,
) -> Result<()> {
    redis_conn
        .xadd_maxlen::<_, _, _, _, ()>(
            stream_key,
            redis::streams::StreamMaxlen::Approx(1_000_000),
            "*",
            &[("event", text)],
        )
        .await?;

    Ok(())
}

pub async fn append_events_batch(
    redis_conn: &mut redis::aio::MultiplexedConnection,
    events: &[(String, String)],
) -> Result<()> {
    let mut pipe = redis::pipe();
    for (stream_key, text) in events {
        pipe.xadd_maxlen(
            stream_key,
            redis::streams::StreamMaxlen::Approx(1_000_000),
            "*",
            &[("event", text.as_str())],
        )
        .ignore();
    }

    pipe.query_async::<()>(redis_conn).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routes_using_channel_id_first() {
        let payload = GatewayPayload {
            op: 0,
            t: Some("MESSAGE_CREATE".to_string()),
            d: Some(EventData {
                channel_id: Some("13".to_string()),
                id: Some("9".to_string()),
            }),
        };

        assert_eq!(target_subshard(&payload), Some(13));
    }

    #[test]
    fn falls_back_to_id_when_channel_id_is_missing() {
        let payload = GatewayPayload {
            op: 0,
            t: Some("MESSAGE_CREATE".to_string()),
            d: Some(EventData {
                channel_id: None,
                id: Some("14".to_string()),
            }),
        };

        assert_eq!(target_subshard(&payload), Some(14));
    }

    #[test]
    fn returns_zero_for_missing_or_invalid_ids() {
        assert_eq!(target_subshard_from_ids(None, None), 0);
        assert_eq!(target_subshard_from_ids(Some("abc"), None), 0);
        assert_eq!(target_subshard_from_ids(None, Some("abc")), 0);
    }

    #[test]
    fn ignores_non_dispatch_opcodes() {
        let payload = GatewayPayload {
            op: 1,
            t: Some("MESSAGE_CREATE".to_string()),
            d: Some(EventData {
                channel_id: Some("13".to_string()),
                id: Some("9".to_string()),
            }),
        };

        assert_eq!(target_subshard(&payload), None);
    }

    #[test]
    fn parses_json_payloads() {
        let payload = parse_gateway_text(
            r#"{"op":0,"t":"MESSAGE_CREATE","d":{"channel_id":"13","id":"13"}}"#,
        )
        .expect("payload should parse");

        assert_eq!(payload.op, 0);
        assert_eq!(payload.t.as_deref(), Some("MESSAGE_CREATE"));
        assert_eq!(target_subshard(&payload), Some(13));
    }
}
