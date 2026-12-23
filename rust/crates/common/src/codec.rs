use std::io::Read;

use bytes::Bytes;
use prost::Message;

use crate::{gate, pb, protojson};

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct HttpError {
    pub status: u16,
    pub message: &'static str,
}

const fn bad_request(message: &'static str) -> HttpError {
    HttpError {
        status: 400,
        message,
    }
}

const fn too_large(message: &'static str) -> HttpError {
    HttpError {
        status: 413,
        message,
    }
}

const INVALID_FRAME: HttpError = bad_request("invalid zstd frame");
const DECODED_TOO_LARGE: HttpError = too_large("decoded body exceeds size limit");

pub fn decode_batch(
    body: Bytes,
    content_type: &str,
    content_encoding: &str,
    max_body: usize,
    max_decoded: usize,
) -> Result<(pb::EventBatch, Bytes), HttpError> {
    if body.len() > max_body {
        return Err(too_large("request body exceeds size limit"));
    }
    let raw = match content_encoding.trim().to_ascii_lowercase().as_str() {
        "zstd" => Bytes::from(decode_zstd(&body, max_decoded)?),
        "" if body.len() > max_decoded => return Err(DECODED_TOO_LARGE),
        "" => body,
        _ => return Err(bad_request("unsupported content encoding")),
    };
    let media = content_type
        .split(';')
        .next()
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    let batch = match media.as_str() {
        "application/x-protobuf" => pb::EventBatch::decode(raw.clone()).ok(),
        "application/json" => protojson::decode(&raw).ok(),
        _ => return Err(bad_request("unsupported content type")),
    };
    match batch {
        Some(batch) if gate::valid_batch(&batch) => Ok((batch, raw)),
        _ => Err(bad_request("invalid event batch")),
    }
}

pub struct FrameHeader {
    pub content_size: Option<u64>,
    pub window_size: u64,
    size: usize,
    checksum: bool,
}

pub fn frame_header(body: &[u8]) -> Option<FrameHeader> {
    if body.get(..4)? != [0x28, 0xb5, 0x2f, 0xfd] {
        return None;
    }
    let descriptor = *body.get(4)?;
    if descriptor & 0x08 != 0 {
        return None;
    }
    let single_segment = descriptor & 0x20 != 0;
    let mut offset = 5;
    let mut window_size = 0;
    if !single_segment {
        let window = *body.get(offset)?;
        offset += 1;
        let base = 1u64 << (10 + (window >> 3));
        window_size = base + base / 8 * u64::from(window & 7);
    }
    offset += [0, 1, 2, 4][usize::from(descriptor & 3)];
    let width = match descriptor >> 6 {
        0 if single_segment => 1,
        0 => 0,
        1 => 2,
        2 => 4,
        _ => 8,
    };
    let field = body.get(offset..offset + width)?;
    let content_size = (width > 0).then(|| {
        let value = field
            .iter()
            .rev()
            .fold(0u64, |acc, byte| acc << 8 | u64::from(*byte));
        if width == 2 { value + 256 } else { value }
    });
    if single_segment {
        window_size = content_size.unwrap_or_default();
    }
    Some(FrameHeader {
        content_size,
        window_size,
        size: offset + width,
        checksum: descriptor & 0x04 != 0,
    })
}

fn single_frame(body: &[u8], header: &FrameHeader) -> bool {
    let mut remaining = &body[header.size..];
    while let Some((block, rest)) = remaining.split_first_chunk::<3>() {
        let block = u32::from_le_bytes([block[0], block[1], block[2], 0]);
        let size = match (block >> 1) & 3 {
            1 => 1,
            3 => return false,
            _ => (block >> 3) as usize,
        };
        let Some(rest) = rest.get(size..) else {
            return false;
        };
        remaining = rest;
        if block & 1 != 0 {
            return remaining.len() == if header.checksum { 4 } else { 0 };
        }
    }
    false
}

const MIN_WINDOW_LOG: u32 = 10;

fn decode_zstd(body: &[u8], max_size: usize) -> Result<Vec<u8>, HttpError> {
    let header = frame_header(body).ok_or(INVALID_FRAME)?;
    if !single_frame(body, &header) {
        return Err(INVALID_FRAME);
    }
    if header
        .content_size
        .is_some_and(|size| size > max_size as u64)
        || header.window_size > (max_size as u64).max(1 << MIN_WINDOW_LOG)
    {
        return Err(DECODED_TOO_LARGE);
    }
    if let Some(size) = header.content_size {
        return zstd::bulk::Decompressor::new()
            .and_then(|mut decoder| {
                decoder.window_log_max(31)?;
                decoder.decompress(body, size as usize)
            })
            .map_err(|_| INVALID_FRAME);
    }
    let mut decoder = zstd::stream::read::Decoder::with_buffer(body).map_err(|_| INVALID_FRAME)?;
    decoder.window_log_max(31).map_err(|_| INVALID_FRAME)?;
    let mut output = Vec::new();
    decoder
        .take(max_size as u64 + 1)
        .read_to_end(&mut output)
        .map_err(|_| INVALID_FRAME)?;
    if output.len() > max_size {
        return Err(DECODED_TOO_LARGE);
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    fn status(body: &[u8]) -> u16 {
        decode_batch(
            Bytes::copy_from_slice(body),
            "application/x-protobuf",
            "zstd",
            16 * MIB,
            64 * MIB,
        )
        .unwrap_err()
        .status
    }

    #[test]
    fn zstd_bomb_without_content_size_is_rejected() {
        let mut wire = vec![0x28, 0xb5, 0x2f, 0xfd, 0x00, 0x38];
        for _ in 0..800 {
            wire.extend([0x02, 0x00, 0x10, 0x00]);
        }
        let last = wire.len() - 4;
        wire[last] |= 1;
        assert_eq!(status(&wire), 413);
    }

    #[test]
    fn zstd_requires_one_complete_frame() {
        let payload = include_bytes!("../../../../contracts/testdata/gate_cases/valid-solar.bin");
        let mut encoder = zstd::bulk::Compressor::new(1).unwrap();
        encoder.include_checksum(true).unwrap();
        let frame = encoder.compress(payload).unwrap();
        let (_, raw) = decode_batch(
            frame.clone().into(),
            "application/x-protobuf",
            " ZSTD ",
            frame.len(),
            payload.len(),
        )
        .unwrap();
        assert_eq!(&raw[..], payload);
        let mut checksum = frame.clone();
        *checksum.last_mut().unwrap() ^= 1;
        assert_eq!(status(&frame[..frame.len() - 1]), 400);
        assert_eq!(status(&checksum), 400);
        assert_eq!(status(&[&frame[..], &[0]].concat()), 400);
        assert_eq!(status(&[&frame[..], &frame[..]].concat()), 400);
    }

    fn json(body: &str) -> Result<pb::EventBatch, HttpError> {
        decode_batch(
            body.as_bytes().to_vec().into(),
            " APPLICATION/JSON ; charset=utf-8",
            "",
            1024,
            1024,
        )
        .map(|(batch, _)| batch)
    }

    #[test]
    fn json_rejects_duplicates_and_malformed_base64() {
        for body in [
            r#"{"batchId":"one","batchId":"two","events":[{}]}"#,
            r#"{"batchId":"one","batch_id":"two","events":[{}]}"#,
            r#"{"batchId":"one","events":[{"eventId":"a","eventId":"b"}]}"#,
            r#"{"batchId":"one","events":[{"attrs":{"a":"one","a":"two"}}]}"#,
            r#"{"batchId":"one","events":[{"payload":"AQ="}]}"#,
            r#"{"batchId":"one","events":[{"payload":"AQ==\r\n\r\n"}]}"#,
        ] {
            assert_eq!(json(body).unwrap_err().status, 400, "{body}");
        }
    }

    #[test]
    fn json_preserves_exact_int64_and_attribute_names() {
        for timestamp in [r#""9223372036854775807e0""#, "9223372036854775807.0"] {
            let batch = json(&format!(
                r#"{{"batchId":"one","events":[{{"eventTimeUnixMs":{timestamp},"attrs":{{"eventId":"a","event_id":"b"}}}}]}}"#
            ))
            .unwrap();
            let event = &batch.events[0];
            assert_eq!(event.event_time_unix_ms, i64::MAX);
            assert_eq!(
                (
                    event.attrs["eventId"].as_str(),
                    event.attrs["event_id"].as_str()
                ),
                ("a", "b")
            );
        }
    }
}
