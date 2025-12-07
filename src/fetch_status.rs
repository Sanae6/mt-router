use std::{collections::HashMap, time::Duration};

use futures::FutureExt;
use snafu::{ResultExt, Whatever};
use tokio::{
  io::{AsyncReadExt, BufReader, BufWriter},
  net::TcpStream,
  task::JoinSet,
};

use crate::state::{Server, State};

pub async fn fetch_server_statuses(state: State) {
  let mut interval = tokio::time::interval(Duration::from_secs(30));
  interval.tick().await;

  loop {
    let current = state.clone_servers().await;

    // let mut tasks = JoinSet::new();
    // for (address, server) in &current {
    //   tasks.spawn(async move {
    //     let result = fetch_status(&address, &server);
        
    //     (address, )
    //   });
    // }

    interval.tick().await;
  }
}

async fn fetch_status(address: &[u8], server: &Server) -> Result<(), Whatever> {
  // let (reader, writer) = TcpStream::connect(server.address)
  //   .await
  //   .whatever_context("failed to connect")?
  //   .into_split();
  // let (reader, writer) = (BufReader::new(reader), BufWriter::new(writer));
  
  // let len = {
  //   let mut len = 
  // };
  Ok(())
}
