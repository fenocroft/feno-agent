use anyhow::{Context, Result};
use bytes::Bytes;
use futures_util::{Stream, StreamExt};
use feno_protocol::RunStreamEvent;
use serde_json::Value;
use std::{collections::VecDeque, pin::Pin};

pub type BoxByteStream = Pin<Box<dyn Stream<Item = Result<Bytes>> + Send>>;
pub type BoxEventStream = Pin<Box<dyn Stream<Item = Result<RunStreamEvent>> + Send>>;

/// Incremental W3C Server-Sent Events parser producing [`RunStreamEvent`] items
/// as byte chunks arrive over the wire.
#[derive(Debug, Default)]
pub struct SseParser {
    buf: Vec<u8>,
    event_name: Option<String>,
    data_lines: Vec<String>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends raw network bytes and extracts all completed SSE frames.
    pub fn feed(&mut self, chunk: &[u8]) -> Result<Vec<RunStreamEvent>> {
        self.buf.extend_from_slice(chunk);
        let mut events = Vec::new();

        while let Some(newline_pos) = self.buf.iter().position(|&b| b == b'\n') {
            let mut line_bytes: Vec<u8> = self.buf.drain(..=newline_pos).collect();
            if line_bytes.last() == Some(&b'\n') {
                line_bytes.pop();
            }
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }

            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(ev) = self.process_line(&line)? {
                events.push(ev);
            }
        }

        Ok(events)
    }

    /// Flushes any trailing frame when the underlying byte stream reaches EOF.
    pub fn finish(&mut self) -> Result<Vec<RunStreamEvent>> {
        let mut events = Vec::new();

        if !self.buf.is_empty() {
            let mut line_bytes = std::mem::take(&mut self.buf);
            if line_bytes.last() == Some(&b'\r') {
                line_bytes.pop();
            }
            let line = String::from_utf8_lossy(&line_bytes);
            if let Some(ev) = self.process_line(&line)? {
                events.push(ev);
            }
        }

        if let Some(ev) = self.dispatch_frame()? {
            events.push(ev);
        }

        Ok(events)
    }

    fn process_line(&mut self, line: &str) -> Result<Option<RunStreamEvent>> {
        if line.is_empty() {
            return self.dispatch_frame();
        }

        // SSE comment / keep-alive line (e.g. `: keep-alive`)
        if line.starts_with(':') {
            return Ok(None);
        }

        let (field, raw_value) = match line.split_once(':') {
            Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)),
            None => (line, ""),
        };

        match field {
            "event" => {
                self.event_name = Some(raw_value.to_string());
            }
            "data" => {
                self.data_lines.push(raw_value.to_string());
            }
            // `id`, `retry`, and unknown fields are safely ignored per SSE specification.
            _ => {}
        }

        Ok(None)
    }

    fn dispatch_frame(&mut self) -> Result<Option<RunStreamEvent>> {
        let event_name = self.event_name.take();
        if self.data_lines.is_empty() {
            return Ok(None);
        }

        let raw_data = self.data_lines.join("\n");
        self.data_lines.clear();

        let trimmed = raw_data.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }

        parse_run_stream_event(event_name.as_deref(), trimmed)
            .map(Some)
            .with_context(|| format!("failed to decode SSE RunStreamEvent frame: {trimmed}"))
    }
}

fn parse_run_stream_event(event_name: Option<&str>, data: &str) -> Result<RunStreamEvent> {
    match serde_json::from_str::<RunStreamEvent>(data) {
        Ok(ev) => Ok(ev),
        Err(primary_err) => {
            if let Some(ev_tag) = event_name
                && let Ok(Value::Object(mut obj)) = serde_json::from_str::<Value>(data)
                && !obj.contains_key("event")
            {
                obj.insert("event".to_string(), Value::String(ev_tag.to_string()));
                if let Ok(ev) = serde_json::from_value::<RunStreamEvent>(Value::Object(obj)) {
                    return Ok(ev);
                }
            }
            Err(primary_err.into())
        }
    }
}

struct StreamState {
    byte_stream: BoxByteStream,
    parser: SseParser,
    queued: VecDeque<Result<RunStreamEvent>>,
    eof: bool,
}

/// Converts a chunked HTTP response byte stream into a live stream of [`RunStreamEvent`] frames.
pub fn into_sse_event_stream(byte_stream: BoxByteStream) -> BoxEventStream {
    let initial = StreamState {
        byte_stream,
        parser: SseParser::new(),
        queued: VecDeque::new(),
        eof: false,
    };

    Box::pin(futures_util::stream::unfold(initial, |mut state| async move {
        loop {
            if let Some(item) = state.queued.pop_front() {
                return Some((item, state));
            }
            if state.eof {
                return None;
            }

            match state.byte_stream.next().await {
                Some(Ok(chunk)) => match state.parser.feed(&chunk) {
                    Ok(events) => {
                        for ev in events {
                            state.queued.push_back(Ok(ev));
                        }
                    }
                    Err(err) => {
                        state.eof = true;
                        return Some((Err(err), state));
                    }
                },
                Some(Err(err)) => {
                    state.eof = true;
                    return Some((Err(err), state));
                }
                None => {
                    state.eof = true;
                    match state.parser.finish() {
                        Ok(events) => {
                            for ev in events {
                                state.queued.push_back(Ok(ev));
                            }
                        }
                        Err(err) => {
                            return Some((Err(err), state));
                        }
                    }
                }
            }
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use feno_protocol::{CanonicalTurn, RunStepDto};

    #[test]
    fn parses_chunked_frames_split_across_arbitrary_byte_boundaries() {
        let ev1 = RunStreamEvent::StepCommitted {
            step: RunStepDto {
                run_id: "01JRUN1".into(),
                seq: 1,
                kind: "ASSISTANT".into(),
                model_id: Some("claude-sonnet".into()),
                turn: CanonicalTurn::assistant_text("Investigating — checking files 🔍"),
                duration_ms: Some(420),
                created_at: 1000,
            },
            prompt_tokens: 1000,
            cached_tokens: 800,
            completion_tokens: 50,
        };
        let ev2 = RunStreamEvent::StateChanged {
            run_id: "01JRUN1".into(),
            state: "COMPLETED".into(),
            updated_at: 1005,
        };

        let wire = format!(
            ": keep-alive\r\n\r\nevent: {}\r\ndata: {}\r\n\r\nevent: {}\ndata: {}\n\n",
            ev1.event_name(),
            serde_json::to_string(&ev1).unwrap(),
            ev2.event_name(),
            serde_json::to_string(&ev2).unwrap(),
        );

        // Feed 3 bytes at a time (splitting multi-byte UTF-8 emoji & CRLF pairs).
        let mut parser = SseParser::new();
        let mut parsed = Vec::new();
        for chunk in wire.as_bytes().chunks(3) {
            parsed.extend(parser.feed(chunk).unwrap());
        }
        parsed.extend(parser.finish().unwrap());

        assert_eq!(parsed, vec![ev1, ev2]);
    }

    #[test]
    fn parses_external_event_header_when_json_omits_event_field() {
        let mut parser = SseParser::new();
        let frame = b"event: state_changed\ndata: {\"run_id\":\"01J1\",\"state\":\"FAILED\",\"updated_at\":42}\n\n";
        let out = parser.feed(frame).unwrap();
        assert_eq!(
            out,
            vec![RunStreamEvent::StateChanged {
                run_id: "01J1".into(),
                state: "FAILED".into(),
                updated_at: 42,
            }]
        );
    }
}
