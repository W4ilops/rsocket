//! Terminal rendering of untrusted bytes. This affects only what is printed locally;
//! the bytes relayed on the wire are never altered.

/// Converts received bytes into text that is safe to write to a terminal.
///
/// Valid UTF-8 is shown as-is except for control characters, which are escaped
/// (`\x1b`, `\u{9b}`), so a peer cannot move the cursor, clear the screen or rewrite
/// earlier lines. Newline and tab are kept. Bytes that are not valid UTF-8 are shown
/// as `\xNN`. A multi-byte character split across two reads is held back until the
/// rest arrives, so TCP read boundaries do not change the rendering.
pub struct Renderer {
    raw: bool,
    pending: Vec<u8>,
}

impl Renderer {
    /// `raw` disables escaping: bytes are written unchanged.
    pub fn new(raw: bool) -> Self {
        Self {
            raw,
            pending: Vec::new(),
        }
    }

    /// Appends the rendering of `chunk` to `out`.
    pub fn render(&mut self, chunk: &[u8], out: &mut Vec<u8>) {
        if self.raw {
            out.extend_from_slice(chunk);
            return;
        }
        if self.pending.is_empty() {
            self.pending = render_complete(chunk, out).to_vec();
        } else {
            let mut joined = std::mem::take(&mut self.pending);
            joined.extend_from_slice(chunk);
            self.pending = render_complete(&joined, out).to_vec();
        }
    }

    /// Renders bytes still held back from an incomplete character at end of stream.
    pub fn finish(&mut self, out: &mut Vec<u8>) {
        for &b in &self.pending {
            escape_byte(b, out);
        }
        self.pending.clear();
    }
}

/// Renders `bytes` and returns the trailing bytes of an incomplete UTF-8 sequence
/// (at most 3), which may be completed by the next read.
fn render_complete<'a>(mut bytes: &'a [u8], out: &mut Vec<u8>) -> &'a [u8] {
    loop {
        match std::str::from_utf8(bytes) {
            Ok(text) => {
                render_text(text, out);
                return &[];
            }
            Err(e) => {
                let (valid, rest) = bytes.split_at(e.valid_up_to());
                // valid_up_to() marks a prefix that is guaranteed to be UTF-8.
                render_text(std::str::from_utf8(valid).unwrap_or_default(), out);
                match e.error_len() {
                    None => return rest,
                    Some(len) => {
                        for &b in &rest[..len] {
                            escape_byte(b, out);
                        }
                        bytes = &rest[len..];
                    }
                }
            }
        }
    }
}

fn render_text(text: &str, out: &mut Vec<u8>) {
    use std::io::Write;
    for c in text.chars() {
        if c.is_control() && c != '\n' && c != '\t' {
            if c.is_ascii() {
                escape_byte(c as u8, out);
            } else {
                // Writing to a Vec cannot fail.
                let _ = write!(out, "\\u{{{:x}}}", u32::from(c));
            }
        } else {
            let mut buf = [0; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
        }
    }
}

fn escape_byte(b: u8, out: &mut Vec<u8>) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.extend_from_slice(&[
        b'\\',
        b'x',
        HEX[usize::from(b >> 4)],
        HEX[usize::from(b & 0xf)],
    ]);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render_all(chunks: &[&[u8]]) -> String {
        let mut r = Renderer::new(false);
        let mut out = Vec::new();
        for c in chunks {
            r.render(c, &mut out);
        }
        r.finish(&mut out);
        String::from_utf8(out).expect("rendering is always UTF-8")
    }

    #[test]
    fn plain_text_is_unchanged() {
        assert_eq!(render_all(&[b"alice:hello, world"]), "alice:hello, world");
        assert_eq!(render_all(&["héllo ✓ 日本".as_bytes()]), "héllo ✓ 日本");
        assert_eq!(render_all(&[b"a\tb\nc"]), "a\tb\nc");
    }

    #[test]
    fn control_characters_are_escaped() {
        assert_eq!(render_all(&[b"\x1b[2Jx"]), "\\x1b[2Jx");
        assert_eq!(render_all(&[b"a\rb"]), "a\\x0db");
        assert_eq!(render_all(&[b"\x00\x07\x7f"]), "\\x00\\x07\\x7f");
        assert_eq!(render_all(&["\u{9b}31m".as_bytes()]), "\\u{9b}31m");
    }

    #[test]
    fn invalid_utf8_is_escaped_per_byte() {
        assert_eq!(render_all(&[b"a\xffb"]), "a\\xffb");
        assert_eq!(render_all(&[b"\xc3\x28"]), "\\xc3(");
        assert_eq!(render_all(&[b"\xed\xa0\x80"]), "\\xed\\xa0\\x80");
    }

    #[test]
    fn character_split_across_reads_renders_once() {
        let s = "✓".as_bytes();
        assert_eq!(render_all(&[&s[..1], &s[1..2], &s[2..]]), "✓");
        assert_eq!(render_all(&[b"ab\xe2", b"\x9c\x93cd"]), "ab✓cd");
    }

    #[test]
    fn incomplete_character_at_end_is_escaped() {
        assert_eq!(render_all(&[b"ab\xe2\x9c"]), "ab\\xe2\\x9c");
    }

    #[test]
    fn rendering_does_not_depend_on_read_boundaries() {
        let data: &[u8] = b"x\xe2\x9c\x93\x1b\xff\xf0\x9f\x98\x80y\xc3";
        let whole = render_all(&[data]);
        for split in 0..=data.len() {
            let (a, b) = data.split_at(split);
            assert_eq!(render_all(&[a, b]), whole, "split at {split}");
        }
    }

    #[test]
    fn raw_mode_passes_bytes_through() {
        let mut r = Renderer::new(true);
        let mut out = Vec::new();
        r.render(b"\x1b\xff\x00", &mut out);
        r.finish(&mut out);
        assert_eq!(out, b"\x1b\xff\x00");
    }
}
