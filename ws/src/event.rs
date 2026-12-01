use serde::Deserialize;
use serde::de::IgnoredAny;
use twilight_model::id::{Id, marker::GenericMarker};

/// Only the payload of a dispatch frame. Routing metadata (`t`/`op`) comes
/// from the cheap header scan in `run_shard`, so serde never re-reads it.
/// `default` keeps frames without `d` parseable; a malformed `d` fails the
/// whole parse and shard.rs drops the frame — fail closed.
#[derive(Deserialize, Debug)]
pub struct EventEnvelope {
    #[serde(rename = "d", default)]
    pub data: Option<MessageData>,
}

#[derive(Deserialize, Debug)]
pub struct MessageData {
    #[serde(default)]
    pub guild_id: Option<Id<GenericMarker>>,
    #[serde(default)]
    pub channel_id: Option<Id<GenericMarker>>,
    /// Channel/thread events carry `d.parent_id` (the parent channel/category)
    /// — the key the Channels filter matches on. A thread created in the
    /// honeypot channel has parent_id == the honeypot channel id.
    #[serde(default)]
    pub parent_id: Option<Id<GenericMarker>>,
    /// GUILD_CREATE carries the guild id (initial-creation suppression);
    /// channel/thread update and delete events carry their own id, which is
    /// what the Channels filter matches once the object exists.
    #[serde(default)]
    pub id: Option<Id<GenericMarker>>,
    /// READY carries `d.guilds` — the guilds Discord replays GUILD_CREATE for.
    #[serde(default)]
    pub guilds: Option<Vec<GuildRef>>,
    pub author: Option<Author>,
    pub interaction_metadata: Option<IgnoredAny>,
}

/// A guild reference from READY's `d.guilds` (only `id` is needed).
#[derive(Deserialize, Debug)]
pub struct GuildRef {
    #[serde(default)]
    pub id: Option<Id<GenericMarker>>,
}

#[derive(Deserialize, Debug)]
pub struct Author {
    pub bot: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::EventEnvelope;

    #[test]
    fn envelope_parses_data_and_rejects_malformed_d() {
        let e: EventEnvelope = sonic_rs::from_str(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"123","channel_id":"456"}}"#,
        )
        .unwrap();
        let d = e.data.expect("data present");
        assert_eq!(d.guild_id.map(|x| x.get()), Some(123));
        assert_eq!(d.channel_id.map(|x| x.get()), Some(456));
        assert_eq!(d.parent_id, None);

        let e: EventEnvelope = sonic_rs::from_str(
            r#"{"t":"CHANNEL_CREATE","op":0,"d":{"guild_id":"1","parent_id":"2"}}"#,
        )
        .unwrap();
        let d = e.data.expect("data present");
        assert_eq!(d.guild_id.map(|x| x.get()), Some(1));
        assert_eq!(d.parent_id.map(|x| x.get()), Some(2));
        assert_eq!(d.channel_id, None);

        let e: EventEnvelope = sonic_rs::from_str(
            r#"{"t":"THREAD_DELETE","op":0,"d":{"guild_id":"9","parent_id":"10"}}"#,
        )
        .unwrap();
        assert_eq!(e.data.unwrap().parent_id.map(|x| x.get()), Some(10));

        // Malformed `d` fails the envelope parse; the frame is dropped.
        assert!(
            sonic_rs::from_str::<EventEnvelope>(
                r#"{"t":"X","op":0,"d":{"guild_id":"not-a-number"}}"#
            )
            .is_err()
        );

        let e: EventEnvelope = sonic_rs::from_str(
            r#"{"t":"MESSAGE_CREATE","op":0,"d":{"guild_id":"1","channel_id":"2","author":{"bot":true}}}"#,
        )
        .unwrap();
        let d = e.data.unwrap();
        assert_eq!(d.author.as_ref().and_then(|a| a.bot), Some(true));

        // The unified message path parses `d` exactly once; the envelope
        // parser is the single fail-closed gate for every MESSAGE_* kind.
        for name in [
            "MESSAGE_CREATE",
            "MESSAGE_UPDATE",
            "MESSAGE_DELETE",
            "MESSAGE_DELETE_BULK",
        ] {
            let missing = format!(r#"{{"t":"{name}","op":0}}"#);
            let e: EventEnvelope = sonic_rs::from_str(&missing).unwrap();
            assert!(e.data.is_none(), "{name}: missing d parses as no data");

            let null_d = format!(r#"{{"t":"{name}","op":0,"d":null}}"#);
            let e: EventEnvelope = sonic_rs::from_str(&null_d).unwrap();
            assert!(e.data.is_none(), "{name}: d:null parses as no data");

            let unparseable = format!(r#"{{"t":"{name}","op":0,"d":{{"guild_id":"nope"}}}}"#);
            assert!(
                sonic_rs::from_str::<EventEnvelope>(&unparseable).is_err(),
                "{name}: unparseable d fails the envelope parse"
            );

            let valid =
                format!(r#"{{"t":"{name}","op":0,"d":{{"guild_id":"1","channel_id":"2"}}}}"#);
            let e: EventEnvelope = sonic_rs::from_str(&valid).unwrap();
            let d = e.data.expect("{name}: valid d must parse");
            assert_eq!(d.guild_id.map(|x| x.get()), Some(1), "{name}");
            assert_eq!(d.channel_id.map(|x| x.get()), Some(2), "{name}");
        }

        let bot = r#"{"t":"MESSAGE_CREATE","op":0,"d":{"author":{"bot":true}}}"#;
        let e: EventEnvelope = sonic_rs::from_str(bot).unwrap();
        assert_eq!(e.data.unwrap().author.unwrap().bot, Some(true));
    }
}
