//! Exact RESP2 wire-size arithmetic for Redis event-stream entries (SFS-1043).
//!
//! `events:idx` stores the exact encoded size of each batch so that replay can
//! plan a page before issuing `XRANGE`. The formulas here must agree byte for
//! byte with [`encode_resp_stream_entry`](crate::redis_engine::wire_bytes::encode_resp_stream_entry), which the tests enforce.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

/// Maximum raw payload bytes admitted in one published batch.
pub const MAX_PUBLISH_BATCH_BYTES: usize = 4 * 1024 * 1024;
/// Maximum events admitted in one published batch.
pub const MAX_EVENTS_PER_PUBLISHED_BATCH: usize = 4_096;
/// Maximum UTF-8 bytes of a stored `client_id`.
pub const MAX_CLIENT_ID_BYTES: usize = 128;
/// Replay page cap on batches.
pub const REPLAY_MAX_BATCHES_PER_PAGE: usize = 64;
/// Replay page cap on events.
pub const REPLAY_MAX_EVENTS_PER_PAGE: usize = 4_096;
/// Replay page cap on planned RESP wire bytes (8 MiB).
pub const REPLAY_MAX_BYTES_PER_PAGE: usize = 8 * 1024 * 1024;
/// Maximum entries requested per `XRANGE ... COUNT` call.
pub const MAX_XRANGE_COUNT: usize = 512;

/// Fixed RESP framing of one stream entry, excluding its value bulks: the
/// `*2` entry header (4 bytes), the `*14` field array header (5 bytes), and
/// the seven field-name bulks `bv`, `bid`, `et`, `ep`, `cid`, `cts`, `len`
/// (`8 + 9 + 8 + 8 + 9 + 9 + 9 = 60` bytes).
const STREAM_ENTRY_FRAMING_BYTES: usize = 69;

/// Number of decimal digits in `n`, with `0` counted as one digit.
#[must_use]
pub const fn decimal_digits_u64(n: u64) -> usize {
    let mut digits = 1;
    let mut rest = n;
    while rest >= 10 {
        rest /= 10;
        digits += 1;
    }
    digits
}

/// Number of characters in the decimal form of `n`, including the minus sign.
#[must_use]
pub const fn decimal_digits_i64(n: i64) -> usize {
    if n < 0 {
        1 + decimal_digits_u64(n.unsigned_abs())
    } else {
        decimal_digits_u64(n as u64)
    }
}

/// RESP2 bulk string size for a payload of `payload_len` bytes:
/// `$`, the length digits, `\r\n`, the payload, and `\r\n`.
#[must_use]
pub const fn resp_bulk_len(payload_len: usize) -> usize {
    payload_len + decimal_digits_u64(payload_len as u64) + 5
}

/// RESP2 array header size for `item_count` items: `*`, the digits, and `\r\n`.
#[must_use]
pub const fn resp_array_header_len(item_count: usize) -> usize {
    1 + decimal_digits_u64(item_count as u64) + 2
}

/// Exact RESP2 bytes of one stream entry as returned by `XRANGE`.
///
/// `id` is `<batch_version>-<seq_in_batch>`. The `bv`, `bid`, `et`, `ep`, `cid`,
/// `cts`, and `len` fields carry the batch version, batch id, event tag, raw
/// payload, client id, client timestamp, and payload length.
#[must_use]
pub fn stream_entry_wire_bytes(
    batch_version: i64,
    seq_in_batch: usize,
    bid: &str,
    event_tag: u16,
    payload_len: usize,
    client_id_len: usize,
    client_timestamp_ms: i64,
) -> usize {
    let bv_len = decimal_digits_i64(batch_version);
    let seq_digits = decimal_digits_u64(seq_in_batch as u64);
    let id_len = bv_len + 1 + seq_digits;
    let et_len = decimal_digits_u64(u64::from(event_tag));
    let cts_len = decimal_digits_i64(client_timestamp_ms);
    let len_field_digits = decimal_digits_u64(payload_len as u64);
    STREAM_ENTRY_FRAMING_BYTES
        + resp_bulk_len(id_len)
        + resp_bulk_len(bv_len)
        + resp_bulk_len(bid.len())
        + resp_bulk_len(et_len)
        + resp_bulk_len(payload_len)
        + resp_bulk_len(client_id_len)
        + resp_bulk_len(cts_len)
        + resp_bulk_len(len_field_digits)
}

fn push_bulk(out: &mut Vec<u8>, value: &[u8]) {
    out.extend_from_slice(format!("${}\r\n", value.len()).as_bytes());
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

fn push_field(out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
    push_bulk(out, name);
    push_bulk(out, value);
}

/// Encodes one stream entry as the RESP2 bytes it occupies on the wire.
///
/// This is a verification helper: tests assert that its length equals
/// [`stream_entry_wire_bytes`] for the same inputs. It performs no validation.
#[must_use]
pub fn encode_resp_stream_entry(
    batch_version: i64,
    seq_in_batch: usize,
    bid: &str,
    event_tag: u16,
    payload: &[u8],
    client_id: &str,
    client_timestamp_ms: i64,
) -> Vec<u8> {
    let id = format!("{batch_version}-{seq_in_batch}");
    let bv = batch_version.to_string();
    let et = event_tag.to_string();
    let cts = client_timestamp_ms.to_string();
    let len = payload.len().to_string();
    let mut out = Vec::new();
    out.extend_from_slice(b"*2\r\n");
    push_bulk(&mut out, id.as_bytes());
    out.extend_from_slice(b"*14\r\n");
    push_field(&mut out, b"bv", bv.as_bytes());
    push_field(&mut out, b"bid", bid.as_bytes());
    push_field(&mut out, b"et", et.as_bytes());
    push_field(&mut out, b"ep", payload);
    push_field(&mut out, b"cid", client_id.as_bytes());
    push_field(&mut out, b"cts", cts.as_bytes());
    push_field(&mut out, b"len", len.as_bytes());
    out
}

/// Compact `events:idx` value: `<event_count>:<wire_bytes>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchIndexEntry {
    /// Events in the batch.
    pub event_count: u32,
    /// Exact RESP2 bytes of the batch's stream entries.
    pub wire_bytes: u32,
}

fn parse_unsigned_decimal(text: &str) -> Option<u32> {
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

impl BatchIndexEntry {
    /// Encodes as `<event_count>:<wire_bytes>`.
    #[must_use]
    pub fn encode(&self) -> String {
        format!("{}:{}", self.event_count, self.wire_bytes)
    }

    /// Parses a stored index value. Rejects extra fields, signs, and empty parts.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let (event_count, wire_bytes) = value.split_once(':')?;
        Some(Self {
            event_count: parse_unsigned_decimal(event_count)?,
            wire_bytes: parse_unsigned_decimal(wire_bytes)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimal_digits_cover_boundaries() {
        assert_eq!(decimal_digits_u64(0), 1);
        assert_eq!(decimal_digits_u64(9), 1);
        assert_eq!(decimal_digits_u64(10), 2);
        assert_eq!(decimal_digits_u64(99), 2);
        assert_eq!(decimal_digits_u64(100), 3);
        assert_eq!(decimal_digits_u64(u64::MAX), 20);
        assert_eq!(decimal_digits_i64(0), 1);
        assert_eq!(decimal_digits_i64(-1), 2);
        assert_eq!(decimal_digits_i64(i64::MAX), 19);
        assert_eq!(decimal_digits_i64(i64::MIN), 20);
    }

    #[test]
    fn resp_framing_matches_encoded_bytes() {
        for payload_len in [0_usize, 4, 9, 10, 99, 100, 4096] {
            let encoded = format!("${payload_len}\r\n{}\r\n", "x".repeat(payload_len));
            assert_eq!(resp_bulk_len(payload_len), encoded.len());
        }
        for item_count in [0_usize, 2, 9, 10, 14, 100] {
            let encoded = format!("*{item_count}\r\n");
            assert_eq!(resp_array_header_len(item_count), encoded.len());
        }
    }

    #[test]
    fn encoded_entry_matches_literal_resp_bytes() {
        let bytes = encode_resp_stream_entry(1, 1, "1:1", 1, b"", "", 0);
        let expected = b"*2\r\n$3\r\n1-1\r\n*14\r\n$2\r\nbv\r\n$1\r\n1\r\n$3\r\nbid\r\n$3\r\n1:1\r\n$2\r\net\r\n$1\r\n1\r\n$2\r\nep\r\n$0\r\n\r\n$3\r\ncid\r\n$0\r\n\r\n$3\r\ncts\r\n$1\r\n0\r\n$3\r\nlen\r\n$1\r\n0\r\n";
        assert_eq!(bytes.as_slice(), expected.as_slice());
        assert_eq!(bytes.len(), 127);
        assert_eq!(stream_entry_wire_bytes(1, 1, "1:1", 1, 0, 0, 0), 127);
    }

    #[test]
    fn stream_entry_formula_equals_encoded_length() {
        let big_payload = vec![0xAB_u8; 1_000_000];
        let max_client_id = "z".repeat(MAX_CLIENT_ID_BYTES);
        let cases = [
            (1, 1, "7:1", 1, Vec::new(), "", 0),
            (
                10,
                9,
                "7:9",
                9,
                b"payload".to_vec(),
                "client-a",
                1_700_000_000_123,
            ),
            (99, 10, "3:12", 10, vec![1, 2, 3], "", -1),
            (
                i64::MAX,
                4096,
                "12345:99999",
                u16::MAX,
                big_payload,
                "c\u{e9}ient",
                i64::MIN,
            ),
            (100, 512, "1:1", 0, vec![0; 4096], max_client_id.as_str(), 5),
        ];
        for (bv, seq, bid, tag, payload, client_id, cts) in cases {
            let encoded = encode_resp_stream_entry(bv, seq, bid, tag, &payload, client_id, cts);
            let predicted =
                stream_entry_wire_bytes(bv, seq, bid, tag, payload.len(), client_id.len(), cts);
            assert_eq!(
                encoded.len(),
                predicted,
                "bv={bv} seq={seq} payload={}",
                payload.len()
            );
        }
    }

    #[test]
    fn wire_bytes_grow_with_payload_and_digits() {
        let small = stream_entry_wire_bytes(1, 1, "1:1", 1, 1, 0, 0);
        let larger_payload = stream_entry_wire_bytes(1, 1, "1:1", 1, 1000, 0, 0);
        let more_digits_seq = stream_entry_wire_bytes(1, 1000, "1:1", 1, 1, 0, 0);
        assert!(larger_payload > small);
        assert!(more_digits_seq > small);
    }

    #[test]
    fn batch_index_round_trips_and_rejects_malformed_values() {
        let entry = BatchIndexEntry {
            event_count: 3,
            wire_bytes: 1024,
        };
        assert_eq!(entry.encode(), "3:1024");
        assert_eq!(BatchIndexEntry::parse("3:1024"), Some(entry));
        assert_eq!(
            BatchIndexEntry::parse("0:0"),
            Some(BatchIndexEntry {
                event_count: 0,
                wire_bytes: 0
            })
        );
        assert_eq!(BatchIndexEntry::parse("3"), None);
        assert_eq!(BatchIndexEntry::parse("3:1:2"), None);
        assert_eq!(BatchIndexEntry::parse(":1"), None);
        assert_eq!(BatchIndexEntry::parse("+3:1"), None);
        assert_eq!(BatchIndexEntry::parse("-3:1"), None);
        assert_eq!(BatchIndexEntry::parse("4294967296:1"), None);
    }

    #[test]
    fn protocol_limits_are_stable() {
        assert_eq!(MAX_PUBLISH_BATCH_BYTES, 4_194_304);
        assert_eq!(MAX_EVENTS_PER_PUBLISHED_BATCH, 4_096);
        assert_eq!(MAX_CLIENT_ID_BYTES, 128);
        assert_eq!(REPLAY_MAX_BATCHES_PER_PAGE, 64);
        assert_eq!(REPLAY_MAX_EVENTS_PER_PAGE, 4_096);
        assert_eq!(REPLAY_MAX_BYTES_PER_PAGE, 8_388_608);
        assert_eq!(MAX_XRANGE_COUNT, 512);
    }
}
