//! Phase 7 — incremental SSE usage extraction.
//!
//! OpenAI-compatible streaming responses normally end with a frame like
//! `data: {"id":"…","choices":[],"usage":{"prompt_tokens":7,…}}` (or
//! emit a `usage` block on a per-chunk basis when the client passes
//! `stream_options: {"include_usage": true}`). We watch chunks as they
//! pass downstream — without buffering or reordering them — and pull
//! the latest observed `usage` totals into a small accumulator.
//!
//! Why "latest, not summed": providers vary. Some send `usage` only
//! once at the end with cumulative totals; others (rarely) send
//! per-chunk deltas. Honoring the *latest* observed cumulative numbers
//! is correct for the common case and a best-effort overestimate for
//! the delta case (still bounded by the provider's truth, never
//! invented).

use bytes::Bytes;
use parking_lot::Mutex;

use crate::openai_compat::Usage;

/// Running totals captured from an SSE byte stream.
#[derive(Debug, Default)]
pub struct TokenAccumulator {
    inner: Mutex<TokenSnapshot>,
    /// Buffer for partial SSE lines split across chunk boundaries.
    /// Keeps the in-flight tail until we see a newline.
    pending: Mutex<Vec<u8>>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct TokenSnapshot {
    pub prompt_tokens: Option<u64>,
    pub completion_tokens: Option<u64>,
    pub total_tokens: Option<u64>,
    /// Latest `model` field observed in any frame, useful when the
    /// request did not specify one.
    /// Boxed-string would be heavier; we keep a small max length.
    pub model_seen: Option<[u8; 64]>,
    pub model_len: u8,
}

impl TokenAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inspect a chunk that is about to be forwarded downstream.
    /// Pure observation: never mutates the chunk, never delays it.
    pub fn observe(&self, chunk: &Bytes) {
        if chunk.is_empty() {
            return;
        }
        // Append to the pending tail and split on '\n'.
        let mut pending = self.pending.lock();
        pending.extend_from_slice(chunk);

        // Iterate over complete lines; keep the trailing partial line.
        let mut start = 0usize;
        // Find every `\n` in the buffer.
        let buf_len = pending.len();
        let mut last_nl: Option<usize> = None;
        for i in 0..buf_len {
            if pending[i] == b'\n' {
                let line = &pending[start..i];
                self.consume_line(line);
                start = i + 1;
                last_nl = Some(i);
            }
        }
        if let Some(_nl) = last_nl {
            // Drop the consumed prefix.
            pending.drain(..start);
        }
        // If a single chunk has no newline at all we keep it pending;
        // bounded by the upstream's frame size, normally a few hundred
        // bytes. (Pathological large frame protection is out of scope
        // here — the body limit applies upstream of this.)
    }

    fn consume_line(&self, line: &[u8]) {
        // Strip trailing `\r` (CRLF tolerance).
        let mut line = line;
        if let Some((&b'\r', rest)) = line.split_last() {
            line = rest;
        }
        // We only care about `data:` frames carrying JSON.
        let prefix = b"data:";
        if !line.starts_with(prefix) {
            return;
        }
        let payload = &line[prefix.len()..];
        // Trim leading whitespace.
        let payload = trim_leading_ws(payload);
        // Sentinel `[DONE]` frame — ignore.
        if payload == b"[DONE]" {
            return;
        }
        // Try to parse the payload as a partial chat-completion frame.
        if let Some(snap) = parse_frame(payload) {
            let mut g = self.inner.lock();
            if let Some(u) = snap.usage {
                if u.prompt_tokens.is_some() {
                    g.prompt_tokens = u.prompt_tokens;
                }
                if u.completion_tokens.is_some() {
                    g.completion_tokens = u.completion_tokens;
                }
                if u.total_tokens.is_some() {
                    g.total_tokens = u.total_tokens;
                }
            }
            if let Some(m) = snap.model {
                let bytes = m.as_bytes();
                let take = bytes.len().min(64);
                let mut buf = [0u8; 64];
                buf[..take].copy_from_slice(&bytes[..take]);
                g.model_seen = Some(buf);
                g.model_len = take as u8;
            }
        }
    }

    /// Snapshot of the latest observed totals.
    pub fn snapshot(&self) -> TokenSnapshot {
        *self.inner.lock()
    }

    /// Extract the latest observed totals as a typed [`Usage`].
    pub fn into_usage(&self) -> Option<Usage> {
        let snap = self.snapshot();
        if snap.prompt_tokens.is_none()
            && snap.completion_tokens.is_none()
            && snap.total_tokens.is_none()
        {
            return None;
        }
        Some(Usage {
            prompt_tokens: snap.prompt_tokens,
            completion_tokens: snap.completion_tokens,
            total_tokens: snap.total_tokens,
        })
    }

    pub fn observed_model(&self) -> Option<String> {
        let g = self.inner.lock();
        g.model_seen.and_then(|buf| {
            let len = g.model_len as usize;
            std::str::from_utf8(&buf[..len]).ok().map(|s| s.to_string())
        })
    }
}

fn trim_leading_ws(mut b: &[u8]) -> &[u8] {
    while let Some((first, rest)) = b.split_first() {
        if *first == b' ' || *first == b'\t' {
            b = rest;
        } else {
            break;
        }
    }
    b
}

#[derive(serde::Deserialize)]
struct Frame {
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    usage: Option<Usage>,
}

fn parse_frame(payload: &[u8]) -> Option<Frame> {
    serde_json::from_slice::<Frame>(payload).ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::from(s.to_string())
    }

    #[test]
    fn extracts_usage_from_terminal_sse_frame() {
        let acc = TokenAccumulator::new();
        // Two pseudo-content chunks then a final usage frame.
        acc.observe(&b(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
        ));
        acc.observe(&b(
            "data: {\"choices\":[],\"model\":\"axon-sim\",\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":6,\"total_tokens\":10}}\n\n",
        ));
        acc.observe(&b("data: [DONE]\n\n"));
        let u = acc.into_usage().expect("usage observed");
        assert_eq!(u.prompt_tokens, Some(4));
        assert_eq!(u.completion_tokens, Some(6));
        assert_eq!(u.total_tokens, Some(10));
        assert_eq!(acc.observed_model().as_deref(), Some("axon-sim"));
    }

    #[test]
    fn handles_chunk_split_across_newline() {
        let acc = TokenAccumulator::new();
        // Split a single SSE frame across three chunks.
        acc.observe(&b("data: {\"choices\":[],\"usa"));
        acc.observe(&b("ge\":{\"prompt_tokens\":7,\"completion_tokens\":13,"));
        acc.observe(&b("\"total_tokens\":20}}\n\n"));
        let u = acc.into_usage().expect("usage observed");
        assert_eq!(u.prompt_tokens, Some(7));
        assert_eq!(u.completion_tokens, Some(13));
        assert_eq!(u.total_tokens, Some(20));
    }

    #[test]
    fn no_usage_returns_none() {
        let acc = TokenAccumulator::new();
        acc.observe(&b(
            "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n",
        ));
        acc.observe(&b("data: [DONE]\n\n"));
        assert!(acc.into_usage().is_none());
    }

    #[test]
    fn ignores_non_data_lines() {
        let acc = TokenAccumulator::new();
        acc.observe(&b("event: ping\n\n: heartbeat\n\n"));
        assert!(acc.into_usage().is_none());
    }

    #[test]
    fn later_usage_overwrites_earlier() {
        let acc = TokenAccumulator::new();
        // Some providers send incremental usage; we honor the latest
        // cumulative observation.
        acc.observe(&b(
            "data: {\"usage\":{\"prompt_tokens\":4,\"total_tokens\":4}}\n\n",
        ));
        acc.observe(&b(
            "data: {\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":12,\"total_tokens\":16}}\n\n",
        ));
        let u = acc.into_usage().unwrap();
        assert_eq!(u.completion_tokens, Some(12));
        assert_eq!(u.total_tokens, Some(16));
    }

    #[test]
    fn crlf_line_endings_tolerated() {
        let acc = TokenAccumulator::new();
        acc.observe(&b(
            "data: {\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":2,\"total_tokens\":3}}\r\n\r\n",
        ));
        assert_eq!(acc.into_usage().unwrap().total_tokens, Some(3));
    }
}
