pub mod connection;
pub mod state;
pub mod fetch_status;
mod protocol;

use std::{collections::HashMap, net::SocketAddr, process, sync::Arc};

use serde_json::json;
use tracing::{debug, info, level_filters::LevelFilter};
use tracing_loki::url::Url;
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::{
  connection::handle_connection,
  state::{Server, State},
};

#[tokio::main]
async fn main() {
  // let (layer, task) = tracing_loki::builder()
  //   .label("host", "puppygirl")
  //   .unwrap()
  //   .extra_field("pid", format!("{}", process::id()))
  //   .unwrap()
  //   .build_url(Url::parse("http://100.70.181.9:3100").unwrap())
  //   .unwrap();
  // tokio::spawn(task);
  // tracing_subscriber::registry().with(layer).init();
  tracing_subscriber::fmt()
    .with_max_level(LevelFilter::TRACE)
    .init();

  let listener = tokio::net::TcpListener::bind("0.0.0.0:25565")
    .await
    .expect("failed to bind server socket");

  info!("starting server");

  let state = Arc::new(State::default());

  state.update_servers({
    let mut map = HashMap::new();

    map.insert(
      "puppygirl".to_owned().into_bytes().into_boxed_slice(),
      Server {
        status_response: serde_json::to_string(&json!({
          "version": {
            "name": "1.21.10",
            "protocol": 773
          },
          "players": {
            "max": 20,
            "online": 1,
            "sample": [
              {
                "name": "Sanae6",
                "id": "4566e69f-c907-48ee-8d71-d7ba5aa00d20"
              }
            ]
          },
          "description": {
            "text": "Hello, world!"
          },
          "enforcesSecureChat": false
        }))
        .unwrap().into(),
        address: "100.70.181.9:25580".parse().unwrap(),
      },
    );
    map
  }).await;

  loop {
    if let Ok((stream, addr)) = listener.accept().await {
      let state = state.clone();
      tokio::spawn(async move {
        debug!("new connection from {addr}");
        if let Err(error) = handle_connection(stream, addr, state).await {
          tracing::error!("got error: {error}");
        }
      });
    }
  }
}
