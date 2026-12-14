use serde::de::DeserializeOwned;
use tokio_stream::StreamExt;
use tonic::Streaming;

use crate::{
    Error,
    kv::KvEvent,
    node::proto::{Action, SubscribeReply},
};

/// A stream of changes under a prefix, from [`Client::watch`](crate::Client::watch).
///
/// Events are emitted as the serving node applies committed entries, in
/// commit order. A subscriber that falls too far behind is disconnected
/// ([`Error::StreamClosed`]) rather than silently missing events.
pub struct Subscriber {
    stream: Streaming<SubscribeReply>,
}

impl Subscriber {
    pub(crate) fn new(stream: Streaming<SubscribeReply>) -> Self {
        Self { stream }
    }

    /// The next insert or delete.
    pub async fn next_event(&mut self) -> Result<KvEvent, Error> {
        let message = self.stream.next().await.ok_or(Error::StreamClosed)??;
        match Action::try_from(message.action) {
            Ok(Action::Insert) => Ok(KvEvent::Insert {
                key: message.key,
                value: message.value.unwrap_or_default(),
            }),
            Ok(Action::Delete) => Ok(KvEvent::Delete { key: message.key }),
            Err(_) => Err(Error::Rpc(Box::new(tonic::Status::internal(format!(
                "unknown action {}",
                message.action
            ))))),
        }
    }

    /// The next insert, with its value deserialized as `T`. Deletes are
    /// skipped; use [`next_event`](Subscriber::next_event) to see them.
    pub async fn recv<T: DeserializeOwned>(&mut self) -> Result<(String, T), Error> {
        loop {
            if let KvEvent::Insert { key, value } = self.next_event().await? {
                let value = bincode::deserialize(&value).map_err(Error::DeserializeFailed)?;
                return Ok((key, value));
            }
        }
    }
}
