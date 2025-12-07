use std::{
  collections::HashMap, net::{IpAddr, SocketAddr}, ops::Deref, sync::Arc
};

use tokio::sync::RwLock;

#[derive(Default)]
pub struct State {
  servers: RwLock<HashMap<Box<[u8]>, Server>>,
  known_ips: RwLock<HashMap<IpAddr, KnownIp>>,
}

impl State {
  pub async fn clone_servers(&self) -> HashMap<Box<[u8]>, Server> {
    self.servers.read().await.clone()
  }
  pub async fn update_servers(&self, servers: HashMap<Box<[u8]>, Server>) {
    *self.servers.write().await = servers;
  }

  pub async fn get_server_status(&self, server_address_bytes: &[u8]) -> Option<Arc<str>> {
    self
      .servers
      .read()
      .await
      .get(server_address_bytes)
      .map(|server| server.status_response.clone())
  }

  pub async fn get_server_address(&self, server_address_bytes: &[u8]) -> Option<SocketAddr> {
    self
      .servers
      .read()
      .await
      .get(server_address_bytes)
      .map(|server| server.address.clone())
  }
}

#[derive(Clone)]
pub struct Server {
  pub status_response: Arc<str>,
  pub address: SocketAddr,
}

pub struct KnownIp {
  pub join_failures: u64,
}
