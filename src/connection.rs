use std::{net::SocketAddr, sync::Arc, time::Duration};

use futures::TryFutureExt;
use serde_json::json;
use snafu::{ResultExt, Whatever, whatever};
use tokio::{
  io::{self, AsyncReadExt, AsyncWriteExt, BufReader, BufWriter},
  net::{
    TcpStream,
    tcp::{OwnedReadHalf, OwnedWriteHalf},
  },
};
use tracing::{debug, error, info, info_span, instrument, trace};
use uuid::Uuid;

use crate::{
  protocol::{measure_varshort, read_varshort, write_varshort},
  state::State,
};

/*
length: 2 bytes
packet id: 1 byte
version number: 2 bytes
server address: 2 + 255
server port: 2
intent: 1
 */

#[instrument(skip(stream, state))]
pub async fn handle_connection(
  stream: TcpStream,
  addr: SocketAddr,
  state: Arc<State>,
) -> Result<(), snafu::Whatever> {
  let (reader, mut writer) = stream.into_split();
  let mut reader = BufReader::with_capacity(265, reader);

  let size = read_varshort(&mut reader).await?;

  let id = reader
    .read_u8()
    .await
    .whatever_context("failed to read packet id")?;

  match (size, id) {
    (0x80, 0xfa) => {
      // legacy packet
      const LEGACY_RESPONSE: &[u8] = &{
        const STRING: &[u8] = b"\xa71\0127\0Too Old\0Play on a newer version of Minecraft\00\00";

        let mut full_packet = [0u8; 3 + STRING.len() * 2];
        full_packet[0] = 0xff;
        let len = (STRING.len() as u16).to_be_bytes();
        full_packet[1] = len[0];
        full_packet[2] = len[1];
        let mut i = 0;
        while i < STRING.len() {
          full_packet[3 + i * 2 + 0] = 0; // i love utf-16_be
          full_packet[3 + i * 2 + 1] = STRING[i];
          i += 1;
        }
        full_packet
      };
      debug!("Sending {LEGACY_RESPONSE:X?}");

      writer.write_all(LEGACY_RESPONSE).await.unwrap();
      writer.flush().await.unwrap();

      // it *seems* that the client won't receive it if we drop early :/
      // if we can find a way to remove this, i'll be happy
      tokio::time::sleep(Duration::from_millis(100)).await;

      return Ok(());
    }
    (_size, 0) => {
      let version = read_varshort(&mut reader)
        .await
        .whatever_context("failed to read version")?;
      let address_length = read_varshort(&mut reader)
        .await
        .whatever_context("failed to read server address length")?;
      if address_length > 255 {
        whatever!("server address length is too large");
      }
      let mut server_address = [0; 255];
      reader
        .read_exact(&mut server_address[..address_length as usize])
        .await
        .whatever_context("failed to read server address")?;
      let server_address = &server_address[..address_length as usize];
      let port = reader
        .read_u16()
        .await
        .whatever_context("failed to read server port")?;
      let intent = reader
        .read_u8()
        .await
        .whatever_context("failed to read intent")?;

      info!("{version} {address_length} {server_address:?} {port} {intent}");
      match intent {
        1 => handle_status(reader, writer, state, server_address).await,
        2 => handle_login(reader, writer, state, version, server_address, port).await,
        3 => whatever!("no transfers"),
        _ => whatever!("invalid intent {intent}"),
      }
      // io::copy_bidirectional(&mut stream, stream);
    }
    (size, id) => {
      error!("invalid packet {size:X} {id:X}");
      return Ok(());
    }
  }
}

#[instrument(skip_all, fields(state = "status"))]
async fn handle_status(
  mut reader: BufReader<OwnedReadHalf>,
  writer: OwnedWriteHalf,
  state: Arc<State>,
  server_address: &[u8],
) -> Result<(), Whatever> {
  let mut writer = BufWriter::new(writer);
  debug!("handling status");

  loop {
    let _len = read_varshort(&mut reader)
      .await
      .whatever_context("failed to read packet length")?;
    let id = reader
      .read_u8()
      .await
      .whatever_context("failed to read packet id")?;
    trace!("read packet {id:X}");
    match id {
      0 => {
        if let Some(status) = state.get_server_status(server_address).await {
          let len_len = measure_varshort(status.len() as _);
          trace!("sending status of len {}", status.len());
          write_varshort(&mut writer, (1 + len_len + status.len()) as u16)
            .await
            .whatever_context("failed to write status length")?;
          writer
            .write_u8(0)
            .await
            .whatever_context("failed to write status packet id")?;
          write_varshort(&mut writer, status.len() as u16)
            .await
            .whatever_context("failed to write status length")?;
          writer
            .write_all(status.as_bytes())
            .await
            .whatever_context("failed to write status text")?;
          writer
            .flush()
            .await
            .whatever_context("failed to flush status packet")?;
          info!("sent status");
        } else {
          error!("invalid server address");
          return Ok(());
        }
      }
      1 => {
        writer
          .write_u8(9)
          .await
          .whatever_context("failed to write pong len")?;
        writer
          .write_u8(1)
          .await
          .whatever_context("failed to write pong id")?;
        let timestamp = reader.read_u64().await.whatever_context("failed to read")?;
        writer
          .write_u64(timestamp)
          .await
          .whatever_context("failed to write timestamp")?;
        writer.flush().await.whatever_context("failed to flush")?;

        return Ok(());
      }
      id => {
        whatever!("invalid status packet id {id}")
      }
    }
  }
}

#[instrument(skip_all, fields(state = "login", address = str::from_utf8(server_address).unwrap_or("")))]
async fn handle_login(
  mut reader: BufReader<OwnedReadHalf>,
  mut writer: OwnedWriteHalf,
  state: Arc<State>,
  version: u16,
  server_address: &[u8],
  port: u16,
) -> Result<(), Whatever> {
  let mut writer = BufWriter::new(writer);
  let Some(actual_address) = state.get_server_address(server_address).await else {
    whatever!(
      "tried to connect with invalid server address {:?}",
      str::from_utf8(server_address)
    );
  };

  let Ok((player_name, uuid)) = read_login(&mut reader).await else {
    whatever!("")
  };

  let mut connection = match TcpStream::connect(actual_address).await {
    Ok(connection) => connection,
    Err(error) => {
      kick(writer, format!("failed to connect to server: {error}"))
        .await
        .whatever_context("failed to send kick")?;

      whatever!("failed to connect to backend server {}", actual_address);
    }
  };

  info!("player {player_name}");

  write_handshake(&mut connection, version, server_address, port)
    .await
    .whatever_context("failed to send handshake packet")?;
  write_login_start(&mut connection, &player_name, uuid)
    .await
    .whatever_context("failed to send login packet")?;

    writer.flush().await.whatever_context("failed to flush before reuniting")?;
  connection.write_all(reader.buffer()).await.unwrap();
  let mut reader = reader.into_inner();
  let mut stream = reader.reunite(writer.into_inner()).unwrap();
  info!("starting proxying...");
  let (a, b) = io::copy_bidirectional(&mut stream, &mut connection).await.whatever_context("the j")?;
  info!("done! {a}, {b}");
  // reader.read_u8()
  Ok(())
}

#[instrument("setup", skip_all)]
async fn connection_setup() {}

async fn proxy_packets(mut reader: BufReader<OwnedReadHalf>, mut writer: OwnedWriteHalf) {}

async fn kick(mut writer: BufWriter<OwnedWriteHalf>, reason: String) -> Result<(), Whatever> {
  let reason = serde_json::to_string(&json!({
    "text": (reason.to_string())
  }))
  .unwrap();
  let reason_len = measure_varshort(reason.len() as u16) as u16;
  write_varshort(&mut writer, 1 + reason_len + reason.len() as u16)
    .await
    .whatever_context("failed to write kick length")?;
  writer
    .write_u8(0)
    .await
    .whatever_context("failed to write kick packet id")?;
  write_varshort(&mut writer, reason.len() as u16)
    .await
    .whatever_context("failed to write kick reason length")?;
  writer
    .write_all(reason.as_bytes())
    .await
    .whatever_context("failed to write kick reason")?;

  Ok(())
}

async fn write_handshake<W: AsyncWriteExt + Unpin>(
  writer: &mut W,
  version: u16,
  server_address: &[u8],
  port: u16,
) -> Result<(), Whatever> {
  let len = 1
    + measure_varshort(version) as u16
    + measure_varshort(server_address.len() as u16) as u16
    + server_address.len() as u16
    + 2
    + 1;

  write_varshort(writer, len)
    .await
    .whatever_context("failed to write handshake packet len")?;
  writer
    .write_u8(0)
    .await
    .whatever_context("failed to write handshake packet id")?;
  write_varshort(writer, version)
    .await
    .whatever_context("failed to write handshake server address len")?;
  write_varshort(writer, server_address.len() as u16)
    .await
    .whatever_context("failed to write handshake server address len")?;
  writer
    .write_all(server_address)
    .await
    .whatever_context("failed to write handshake server address")?;
  writer
    .write_u16(port)
    .await
    .whatever_context("failed to write handshake port")?;
  writer
    .write_u8(2)
    .await
    .whatever_context("failed to write handshake port")?;

  Ok(())
}

async fn write_login_start<W: AsyncWriteExt + Unpin>(
  writer: &mut W,
  player_name: &str,
  uuid: Uuid,
) -> Result<(), Whatever> {
  let len = 1 + measure_varshort(player_name.len() as u16) as u16 + player_name.len() as u16 + 16;

  write_varshort(writer, len)
    .await
    .whatever_context("failed to write handshake packet len")?;
  writer
    .write_u8(0)
    .await
    .whatever_context("failed to write handshake packet id")?;
  write_varshort(writer, player_name.len() as u16)
    .await
    .whatever_context("failed to write handshake server address len")?;
  writer
    .write_all(player_name.as_bytes())
    .await
    .whatever_context("failed to write handshake server address")?;
  writer
    .write_all(uuid.as_bytes())
    .await
    .whatever_context("failed to write handshake server address")?;

  Ok(())
}

async fn read_login<R: AsyncReadExt + Unpin>(
  reader: &mut R,
) -> Result<(heapless::String<16>, Uuid), Whatever> {
  let _len = read_varshort(reader)
    .await
    .whatever_context("failed to read login packet len")?;
  let packet_id = reader
    .read_u8()
    .await
    .whatever_context("failed to read login packet id")?;
  if packet_id != 0 {
    whatever!("received non login start packet {packet_id:X}")
  }
  let player_name_len = reader
    .read_u8()
    .await
    .whatever_context("failed to read player name length")?;
  if !(1..=16).contains(&player_name_len) {
    whatever!("bad player name length, length is {player_name_len}");
  }
  let mut player_name = [0u8; 16];
  reader
    .read_exact(&mut player_name[..player_name_len as usize])
    .await
    .whatever_context("failed to read player name length")?;
  // let player_name = str::from_utf8(&player_name[..]).whatever_context("name is not utf-8")?;
  let mut player_name = heapless::Vec::from_array(player_name);
  player_name.truncate(player_name_len as usize);
  let string =
    heapless::String::<16>::from_utf8(player_name).whatever_context("player name is not utf-8")?;
  let mut uuid = [0; 16];
  reader
    .read_exact(&mut uuid)
    .await
    .whatever_context("failed to read player uuid")?;

  Ok((string, Uuid::from_bytes(uuid)))
}
