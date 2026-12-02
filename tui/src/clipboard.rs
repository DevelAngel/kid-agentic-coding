//! Copying text to the system clipboard over OSC 52, the terminal's
//! clipboard escape sequence — the only clipboard path that reaches a
//! system clipboard from inside the alternate screen without a
//! platform crate.
//!
//! The payload is base64-encoded (the encoder below is hand-rolled: the
//! workspace takes no base64 dependency) and written as one or more
//! `\x1b]52;c;…\x07` sequences through the terminal, chunked to the
//! xterm limit of 1024 base64 characters per sequence, with the
//! continuation part-number on every chunk after the first.
//
// Unused until the transcript wires the clipboard in.
#![expect(dead_code, reason = "unused until the transcript wires this in")]

use std::io;
use std::io::Write;

/// The max base64 characters carried by one OSC 52 sequence.
const OSC52_CHUNK: usize = 1024;
/// The clipboard target: the system clipboard.
const OSC52_TARGET: &str = "c";
/// The string terminator of each OSC 52 sequence.
const OSC52_TERMINATOR: char = '\u{7}';
/// The base64 alphabet, standard (RFC 4648) with padding.
const B64_ALPHABET: [u8; 64] = *b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Copies text to the system clipboard through a sink.
pub trait ClipboardWriter {
    /// Copies `text` to the clipboard, writing the OSC 52 sequence
    /// through the sink.
    fn write_clipboard(&mut self, text: &str) -> io::Result<()>;
}

/// An OSC 52 clipboard writer over any `Write` sink.
pub struct Osc52Writer<W> {
    inner: W,
}

impl<W> Osc52Writer<W> {
    /// Wraps a `Write` sink as an OSC 52 clipboard writer.
    pub fn new(inner: W) -> Self {
        Self { inner }
    }
}

impl<W: Write> ClipboardWriter for Osc52Writer<W> {
    fn write_clipboard(&mut self, text: &str) -> io::Result<()> {
        let sequence = osc52_sequence(text.as_bytes());
        self.inner.write_all(sequence.as_bytes())?;
        self.inner.flush()
    }
}

/// The OSC 52 sequence, or sequences for a payload that exceeds one
/// chunk, that copies `payload` to the system clipboard.
///
/// The first chunk omits the part-number; each continuation chunk
/// carries its part-number, starting at 1. An empty payload emits a
/// single empty chunk — the sequence that conventionally clears the
/// clipboard.
#[must_use]
pub fn osc52_sequence(payload: &[u8]) -> String {
    let base64 = b64_encode(payload);
    let mut out = String::new();
    let mut chunks = base64.as_bytes().chunks(OSC52_CHUNK);
    // An empty payload yields no chunks, but the sequence must still be
    // emitted — with an empty payload — so a copy of "" clears the
    // clipboard rather than writing nothing.
    let first = chunks.next().unwrap_or_default();
    push_chunk(&mut out, None, first);
    for (part, chunk) in chunks.enumerate() {
        push_chunk(&mut out, Some(part.saturating_add(1)), chunk);
    }
    out
}

fn push_chunk(out: &mut String, part: Option<usize>, chunk: &[u8]) {
    out.push('\u{1b}');
    out.push_str("]52;");
    out.push_str(OSC52_TARGET);
    out.push(';');
    if let Some(part) = part {
        out.push_str(&part.to_string());
        out.push(';');
    }
    // The base64 alphabet is ASCII, so the chunk is valid UTF-8.
    out.push_str(std::str::from_utf8(chunk).expect("base64 output is ASCII"));
    out.push(OSC52_TERMINATOR);
}

/// Encodes `input` as base64, standard alphabet with padding.
#[must_use]
pub fn b64_encode(input: &[u8]) -> String {
    let mut out = String::with_capacity((input.len().div_ceil(3)).saturating_mul(4));
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(u32_to_char((n >> 18) & 63));
        out.push(u32_to_char((n >> 12) & 63));
        match chunk.len() {
            3 => {
                out.push(u32_to_char((n >> 6) & 63));
                out.push(u32_to_char(n & 63));
            }
            2 => {
                out.push(u32_to_char((n >> 6) & 63));
                out.push('=');
            }
            _ => {
                out.push('=');
                out.push('=');
            }
        }
    }
    out
}

fn u32_to_char(index: u32) -> char {
    B64_ALPHABET
        .get(index as usize)
        .copied()
        .map(|byte| byte as char)
        .expect("a 6-bit index always fits the 64-letter alphabet")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_encodes_the_rfc_4648_test_vectors() {
        assert_eq!(b64_encode(b""), "");
        assert_eq!(b64_encode(b"f"), "Zg==");
        assert_eq!(b64_encode(b"fo"), "Zm8=");
        assert_eq!(b64_encode(b"foo"), "Zm9v");
        assert_eq!(b64_encode(b"foob"), "Zm9vYg==");
        assert_eq!(b64_encode(b"fooba"), "Zm9vYmE=");
        assert_eq!(b64_encode(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn base64_encodes_binary_payloads() {
        // NUL and high bytes, across a 3-byte group boundary.
        assert_eq!(b64_encode(&[0x00, 0x01, 0x02]), "AAEC");
        assert_eq!(b64_encode(&[0xff, 0xfe, 0xfd, 0xfc]), "//79/A==");
    }

    #[test]
    fn a_single_chunk_omits_the_part_number() {
        let sequence = osc52_sequence(b"hello");
        assert_eq!(sequence, "\u{1b}]52;c;aGVsbG8=\u{7}");
    }

    #[test]
    fn an_empty_payload_copies_an_empty_string() {
        assert_eq!(osc52_sequence(b""), "\u{1b}]52;c;\u{7}");
    }

    #[test]
    fn a_long_payload_chunks_at_the_xterm_limit() {
        // 2500 bytes of 'a': 3336 base64 characters, four chunks
        // (1024 + 1024 + 1024 + 264).
        let payload = vec![b'a'; 2500];
        let sequence = osc52_sequence(&payload);
        let base64 = b64_encode(&payload);
        assert_eq!(base64.len(), 3336);

        let mut expected = String::new();
        let chunks: Vec<&[u8]> = base64.as_bytes().chunks(OSC52_CHUNK).collect();
        // First chunk: no part number.
        expected.push_str("\u{1b}]52;c;");
        expected.push_str(std::str::from_utf8(chunks[0]).expect("base64 is ASCII"));
        expected.push('\u{7}');
        // Continuation chunks: part numbers 1, 2 and 3.
        for (part, chunk) in chunks[1..].iter().enumerate() {
            expected.push_str("\u{1b}]52;c;");
            expected.push_str(&part.saturating_add(1).to_string());
            expected.push(';');
            expected.push_str(std::str::from_utf8(chunk).expect("base64 is ASCII"));
            expected.push('\u{7}');
        }
        assert_eq!(sequence, expected);
        assert_eq!(sequence.matches('\u{1b}').count(), 4);
    }

    #[test]
    fn a_payload_exactly_at_the_limit_stays_one_chunk() {
        // 768 bytes encode to exactly 1024 base64 characters.
        let payload = vec![b'x'; 768];
        let sequence = osc52_sequence(&payload);
        assert_eq!(sequence.matches('\u{1b}').count(), 1);
        assert!(!sequence.contains(";1;"), "no continuation part");
    }

    #[test]
    fn the_writer_emits_the_sequence_to_the_sink() {
        let mut sink: Vec<u8> = Vec::new();
        let mut writer = Osc52Writer::new(&mut sink);

        assert!(writer.write_clipboard("hi").is_ok());
        assert_eq!(sink, osc52_sequence(b"hi").into_bytes());
    }

    #[test]
    fn a_denied_sink_fails_without_panicking() {
        struct Denier;
        impl Write for Denier {
            fn write(&mut self, _buf: &[u8]) -> io::Result<usize> {
                Err(io::Error::other("clipboard denied"))
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer = Osc52Writer::new(Denier);
        let error = writer.write_clipboard("hi").expect_err("the sink fails");
        assert_eq!(error.kind(), io::ErrorKind::Other);
    }
}
