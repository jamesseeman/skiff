use crate::raft::{self, NodeId, StorageError};

/// Errors returned by the skiff node and client.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// The node could not register itself with any peer in the cluster.
    #[error("failed to join the cluster through any peer")]
    ClusterJoinFailed,

    /// An address could not be parsed.
    #[error("invalid node address {0:?}")]
    InvalidAddress(String),

    /// The data directory could not be created.
    #[error("failed to create data directory")]
    DataDirectoryCreateFailed(#[source] std::io::Error),

    /// Raft storage failed.
    #[error(transparent)]
    Storage(#[from] StorageError),

    /// The Raft core rejected an operation or found inconsistent state.
    #[error(transparent)]
    Raft(#[from] raft::Error),

    /// The gRPC server could not bind, or a connection failed.
    #[error("transport error")]
    Transport(#[from] tonic::transport::Error),

    /// The client could not connect to any node in its address list.
    #[error("client failed to connect to any node")]
    ClientConnectFailed,

    /// A gRPC call returned an error status.
    #[error("RPC failed: {0}")]
    Rpc(#[from] Box<tonic::Status>),

    /// Stored bytes could not be deserialized into the requested type.
    #[error("failed to deserialize value")]
    DeserializeFailed(#[source] bincode::Error),

    /// A value could not be serialized.
    #[error("failed to serialize value")]
    SerializeFailed(#[source] bincode::Error),

    /// The subscription stream was closed by the server.
    #[error("subscription stream closed")]
    StreamClosed,

    /// No leader was elected within the requested timeout.
    #[error("timed out waiting for a leader")]
    LeaderElectionTimeout,

    /// [`Skiff::start`](crate::Skiff::start) was called twice.
    #[error("node already started")]
    AlreadyStarted,

    /// The node is not the leader and does not know who is.
    #[error("no known leader")]
    NoLeader,

    /// The node shut down before the operation completed.
    #[error("node shut down")]
    Shutdown,

    /// The node lost leadership while the operation was in flight. It may or
    /// may not have taken effect.
    #[error("leadership changed; outcome unknown")]
    LeadershipLost,

    /// The operation did not complete in time. It may or may not have taken
    /// effect.
    #[error("timed out")]
    Timeout,

    /// The node is not a member of the cluster.
    #[error("node {0} not found")]
    PeerNotFound(NodeId),
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        Error::Rpc(Box::new(status))
    }
}
