use std::net::{Ipv4Addr, SocketAddrV4};

use serde::{Serialize, de::DeserializeOwned};
use tonic::{Request, transport::Channel};

use crate::{
    Subscriber,
    error::Error,
    node::proto::{
        DeleteRequest, Empty, GetRequest, InsertRequest, ListKeysRequest, ServerRequest,
        SubscribeRequest, skiff_client::SkiffClient,
    },
    raft::NodeId,
};

/// A client for a skiff cluster.
///
/// Holds one gRPC connection to one node. Any node can serve any request:
/// followers forward reads and writes to the leader. Reads are linearizable.
///
/// Values are serialized with bincode, so readers and writers must agree on
/// each key's type.
///
/// # Example
///
/// ```no_run
/// use skiff_rs::Client;
///
/// # #[tokio::main]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let mut client = Client::new(vec!["127.0.0.1".parse()?]);
/// client.connect().await?;
///
/// client.insert("key", "value").await?;
/// let val: Option<String> = client.get("key").await?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct Client {
    conn: Option<SkiffClient<Channel>>,
    cluster: Vec<Ipv4Addr>,
    port: u16,
}

impl Client {
    /// A client that tries each address in `cluster`, in order, when
    /// connecting.
    pub fn new(cluster: Vec<Ipv4Addr>) -> Self {
        Self {
            conn: None,
            cluster,
            port: 9400,
        }
    }

    /// Port to connect to. Defaults to `9400`.
    pub fn with_port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Connect to the first reachable node. Called automatically by the
    /// other methods.
    pub async fn connect(&mut self) -> Result<(), Error> {
        if self.conn.is_some() {
            return Ok(());
        }
        for peer in &self.cluster {
            let address = format!("http://{}", SocketAddrV4::new(*peer, self.port));
            if let Ok(conn) = SkiffClient::connect(address).await {
                self.conn = Some(conn);
                return Ok(());
            }
        }
        Err(Error::ClientConnectFailed)
    }

    async fn conn(&mut self) -> Result<&mut SkiffClient<Channel>, Error> {
        self.connect().await?;
        self.conn.as_mut().ok_or(Error::ClientConnectFailed)
    }

    /// The value at `key`, deserialized as `T`, or `None` if absent.
    pub async fn get<T: DeserializeOwned>(&mut self, key: &str) -> Result<Option<T>, Error> {
        let reply = self
            .conn()
            .await?
            .get(Request::new(GetRequest { key: key.into() }))
            .await?
            .into_inner();
        reply
            .value
            .map(|v| bincode::deserialize(&v).map_err(Error::DeserializeFailed))
            .transpose()
    }

    /// Set `key` to `value`. Returns once the write is committed and applied
    /// on the leader. An error other than a connection failure may mean the
    /// write happened anyway (for instance [`Error::LeadershipLost`]
    /// surfacing as an aborted RPC).
    pub async fn insert<T: Serialize>(&mut self, key: &str, value: T) -> Result<(), Error> {
        let value = bincode::serialize(&value).map_err(Error::SerializeFailed)?;
        self.conn()
            .await?
            .insert(Request::new(InsertRequest {
                key: key.into(),
                value,
            }))
            .await?;
        Ok(())
    }

    /// Delete `key`. Succeeds whether or not it existed.
    pub async fn remove(&mut self, key: &str) -> Result<(), Error> {
        self.conn()
            .await?
            .delete(Request::new(DeleteRequest { key: key.into() }))
            .await?;
        Ok(())
    }

    /// Every key prefix in use, in first-use order: `["users", "posts"]` for
    /// a store holding `"users/alice"` and `"posts/hello"`.
    pub async fn get_prefixes(&mut self) -> Result<Vec<String>, Error> {
        Ok(self
            .conn()
            .await?
            .get_prefixes(Request::new(Empty {}))
            .await?
            .into_inner()
            .prefixes)
    }

    /// Keys under `prefix`. `""` or `"/"` lists every key.
    pub async fn list_keys(&mut self, prefix: &str) -> Result<Vec<String>, Error> {
        Ok(self
            .conn()
            .await?
            .list_keys(Request::new(ListKeysRequest {
                prefix: prefix.into(),
            }))
            .await?
            .into_inner()
            .keys)
    }

    /// Add a node as a learner; the leader promotes it to voter once it has
    /// caught up. `address` is the `host:port` the node serves on. Nodes
    /// built with [`Builder::join_cluster`](crate::Builder::join_cluster) do
    /// this themselves.
    pub async fn add_node(&mut self, id: NodeId, address: &str) -> Result<(), Error> {
        self.conn()
            .await?
            .add_server(Request::new(ServerRequest {
                id,
                address: address.into(),
            }))
            .await?;
        Ok(())
    }

    /// Remove a node from the cluster. Returns once the removal is committed.
    pub async fn remove_node(&mut self, id: NodeId) -> Result<(), Error> {
        self.conn()
            .await?
            .remove_server(Request::new(ServerRequest {
                id,
                address: String::new(),
            }))
            .await?;
        Ok(())
    }

    /// Stream inserts and deletes under `prefix`, as applied by the node
    /// this client is connected to.
    pub async fn watch(&mut self, prefix: &str) -> Result<Subscriber, Error> {
        let stream = self
            .conn()
            .await?
            .subscribe(Request::new(SubscribeRequest {
                prefix: prefix.into(),
            }))
            .await?
            .into_inner();
        Ok(Subscriber::new(stream))
    }
}
