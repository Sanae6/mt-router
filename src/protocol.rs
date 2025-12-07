use snafu::{whatever, ResultExt, Whatever};
use tokio::{io::{AsyncReadExt, AsyncWriteExt, BufReader, BufWriter}, net::tcp::{OwnedReadHalf, OwnedWriteHalf}};
use tracing::{error, trace};

pub fn measure_varshort(value: u16) -> usize {
  if value > 127 {
    2
  } else {
    1
  }
}

pub async fn write_varshort<W: AsyncWriteExt + Unpin>(
  writer: &mut W,
  value: u16,
) -> Result<(), Whatever> {
  if value > 16384 {
    error!("the varint too large");
    whatever!("varint too large...")
  }

  let has_second = value > 127;
  
  writer
    .write_u8((value as u8 & 0x7f) | has_second.then_some(0x80).unwrap_or(0))
    .await
    .whatever_context("failed to write first varbyte")?;
  if has_second {
    writer
      .write_u8((value >> 7) as u8)
      .await
      .whatever_context("failed to write second varbyte")?;
  }

  Ok(())
}

pub async fn read_varshort<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<u16, Whatever> {
  let first = reader
    .read_u8()
    .await
    .whatever_context("failed to read first length byte")? as u16;
  if first & 0x80 != 0 {
    let second = reader
      .read_u8()
      .await
      .whatever_context("failed to read second length byte")? as u16;

    if second & 0x80 != 0 {
      whatever!("second length byte tried to request a third length byte");
    }
    trace!("reading varint {first:02X} {second:02X}");

    Ok((second << 7) | (first & 0x7f))
  } else {
    Ok(first)
  }
}
