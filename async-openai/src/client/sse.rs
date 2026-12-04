//! Adapt russe's wire events to the EventSource events exposed by the client.

use bytes::{Buf, BytesMut};
use eventsource_stream::Event;
use memchr::memchr2;
use tokio_util::codec::Decoder;

#[derive(Default)]
pub(super) struct EventDecoder {
    scan: usize,
    line_start: usize,
    after_cr: bool,
    has_data: bool,
    started: bool,
    last_id: String,
    retry: Option<std::time::Duration>,
}

impl EventDecoder {
    // Keep the data-field presence bit. russe represents both an ID-only block
    // and an explicit empty data field with an empty message payload.
    fn take_frame(&mut self, src: &mut BytesMut) -> Option<(BytesMut, bool)> {
        while self.scan < src.len() {
            if std::mem::take(&mut self.after_cr) && src[self.scan] == b'\n' {
                if self.scan == 0 {
                    src.advance(1);
                } else {
                    self.scan += 1;
                    self.line_start = self.scan;
                }
                continue;
            }

            let Some(offset) = memchr2(b'\r', b'\n', &src[self.scan..]) else {
                self.scan = src.len();
                return None;
            };

            let end = self.scan + offset;
            let line = &src[self.line_start..end];
            self.scan = end + 1;
            self.after_cr = src[end] == b'\r';

            if line.is_empty() {
                let frame = src.split_to(std::mem::take(&mut self.scan));
                self.line_start = 0;
                return Some((frame, std::mem::take(&mut self.has_data)));
            }

            if let Some(value) = line.strip_prefix(b"retry:") {
                let value = value.strip_prefix(b" ").unwrap_or(value);
                if let Some(ms) = std::str::from_utf8(value)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                {
                    self.retry = Some(std::time::Duration::from_millis(ms));
                }
            }

            self.has_data |= line == b"data" || line.starts_with(b"data:");
            self.line_start = self.scan;
        }

        None
    }
}

impl Decoder for EventDecoder {
    type Item = Event;
    type Error = russe::DecodeError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Event>, Self::Error> {
        if !self.started {
            const BOM: &[u8] = b"\xef\xbb\xbf";
            if src.starts_with(BOM) {
                src.advance(BOM.len());
            } else if BOM.starts_with(src) {
                return Ok(None);
            }
            self.started = true;
        }

        while let Some((mut frame, has_data)) = self.take_frame(src) {
            std::str::from_utf8(&frame)
                .map_err(|source| russe::DecodeError::InvalidUtf8 { source })?;

            let retry = self.retry.take();
            let mut decoder = russe::Decoder::default();
            while let Some(event) = decoder.decode(&mut frame)? {
                if let russe::Event::Message(message) = event {
                    if let Some(id) = message.id {
                        self.last_id.clear();
                        self.last_id.push_str(&id);
                    }

                    if has_data {
                        return Ok(Some(Event {
                            event: message
                                .event
                                .as_deref()
                                .filter(|s| !s.is_empty())
                                .unwrap_or("message")
                                .to_owned(),
                            data: message.data.to_string(),
                            id: self.last_id.clone(),
                            retry,
                        }));
                    }
                }
            }
        }

        Ok(None)
    }

    fn decode_eof(&mut self, src: &mut BytesMut) -> Result<Option<Event>, Self::Error> {
        let event = self.decode(src)?;
        if event.is_none() {
            std::str::from_utf8(src)
                .map_err(|source| russe::DecodeError::InvalidUtf8 { source })?;
            src.clear();
        }
        Ok(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(input: &[u8], width: usize) -> Result<Vec<Event>, russe::DecodeError> {
        let mut decoder = EventDecoder::default();
        let mut buf = BytesMut::new();
        let mut events = Vec::new();

        for chunk in input.chunks(width) {
            buf.extend_from_slice(chunk);
            while let Some(event) = decoder.decode(&mut buf)? {
                events.push(event);
            }
        }
        while let Some(event) = decoder.decode_eof(&mut buf)? {
            events.push(event);
        }
        Ok(events)
    }

    #[test]
    fn truncated_utf8_is_a_stream_error() {
        assert!(matches!(
            decode(b"data: \xc3", 1),
            Err(russe::DecodeError::InvalidUtf8 { .. })
        ));
    }

    #[test]
    fn metadata_and_empty_data_across_chunk_boundaries() {
        for newline in ["\n", "\r", "\r\n"] {
            let wire = "\u{feff}: hello\n\nid: first\n\nevent: ignored\n\nretry: 25\n\n: comment\nevent: delta\ndata:\nretry: +12\nretry: 18446744073709551616\n\nid:\ndata: café\ndata: two\n\ndata: incomplete".replace('\n', newline);
            let expected = [
                Event {
                    id: "first".into(),
                    event: "delta".into(),
                    retry: Some(std::time::Duration::from_millis(12)),
                    data: String::new(),
                },
                Event {
                    event: "message".into(),
                    data: "café\ntwo".into(),
                    ..Default::default()
                },
            ];
            for width in 1..=wire.len() {
                assert_eq!(
                    decode(wire.as_bytes(), width).unwrap(),
                    expected,
                    "newline {newline:?}, width {width}"
                );
            }
        }
    }
}
