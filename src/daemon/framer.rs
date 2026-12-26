//! Cuts the request stream into lines, and decides which are too long.

use bytes::{Buf as _, BytesMut};
use tokio_util::codec::Decoder;

/// The longest request line, newline excluded. A request is an op, an id
/// and a glob, so any legitimate one is far shorter.
pub(crate) const MAX_REQUEST_LINE: usize = 64 * 1024;

/// One request line, or the report that one was too long.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Frame {
    /// A line's bytes, without its newline. Not checked for UTF-8: that is
    /// `parse_request`'s.
    Line(Vec<u8>),
    /// A line exceeded the maximum; its bytes are skipped to the newline.
    TooLong,
}

/// Splits on `\n`. Past `max` bytes without a newline it yields
/// [`Frame::TooLong`] once and skips to the next newline. It never fails
/// on content, so only an I/O error or EOF ends the stream: `LinesCodec`
/// would return an error, after which `FramedRead` ends the stream, and a
/// reader would take that for the client going away.
pub(crate) struct LineFramer {
    max: usize,
    /// Skipping the rest of an over-long line.
    discarding: bool,
}

impl LineFramer {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max,
            discarding: false,
        }
    }
}

impl Decoder for LineFramer {
    type Item = Frame;
    type Error = std::io::Error;

    fn decode(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>, Self::Error> {
        loop {
            let newline = buf.iter().position(|b| *b == b'\n');
            if self.discarding {
                match newline {
                    Some(at) => {
                        buf.advance(at + 1);
                        self.discarding = false;
                    }
                    None => {
                        buf.clear();
                        return Ok(None);
                    }
                }
                continue;
            }
            return Ok(match newline {
                Some(at) if at <= self.max => {
                    let line = buf.split_to(at + 1);
                    Some(Frame::Line(line[..at].to_vec()))
                }
                Some(_) => {
                    self.discarding = true;
                    Some(Frame::TooLong)
                }
                None if buf.len() > self.max => {
                    self.discarding = true;
                    Some(Frame::TooLong)
                }
                None => None,
            });
        }
    }

    /// An unterminated line at EOF is dropped: the client is gone.
    fn decode_eof(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>, Self::Error> {
        let frame = self.decode(buf)?;
        if frame.is_none() {
            buf.clear();
        }
        Ok(frame)
    }
}

#[cfg(test)]
mod tests {
    use assert2::check;
    use futures::StreamExt as _;
    use tokio::io::AsyncWriteExt as _;
    use tokio_util::codec::FramedRead;

    use super::*;

    /// Over a real `FramedRead`: an over-long line yields `TooLong` once,
    /// and the stream stays open for the next line; an unterminated line
    /// at EOF is dropped.
    #[tokio::test]
    async fn an_over_long_line_is_reported_and_the_stream_goes_on() {
        let (mut client, server) = tokio::io::duplex(1024);
        let mut frames = FramedRead::new(server, LineFramer::new(8));
        client
            .write_all(b"short\n0123456789abcdef\nnext\n0123456789")
            .await
            .unwrap();
        client.write_all(b"more\nlast\npartial").await.unwrap();
        drop(client);
        let mut got = Vec::new();
        while let Some(frame) = frames.next().await {
            got.push(frame.unwrap());
        }
        check!(
            got == [
                Frame::Line(b"short".to_vec()),
                Frame::TooLong,
                Frame::Line(b"next".to_vec()),
                Frame::TooLong,
                Frame::Line(b"last".to_vec()),
            ]
        );
    }

    /// Past the maximum with no newline yet: `TooLong` at once, then the
    /// rest of that line is skipped as it arrives, and the next line is
    /// read.
    #[test]
    fn an_over_long_line_is_reported_before_its_newline_arrives() {
        let mut framer = LineFramer::new(8);
        let mut buf = BytesMut::from(&b"0123456789"[..]);
        check!(framer.decode(&mut buf).unwrap() == Some(Frame::TooLong));
        check!(framer.decode(&mut buf).unwrap() == None);
        buf.extend_from_slice(b"more");
        check!(framer.decode(&mut buf).unwrap() == None);
        buf.extend_from_slice(b"\nnext\n");
        check!(framer.decode(&mut buf).unwrap() == Some(Frame::Line(b"next".to_vec())));
    }

    #[tokio::test]
    async fn a_line_at_the_maximum_is_a_line() {
        let (mut client, server) = tokio::io::duplex(64);
        let mut frames = FramedRead::new(server, LineFramer::new(4));
        client.write_all(b"abcd\nabcde\n").await.unwrap();
        drop(client);
        check!(frames.next().await.unwrap().unwrap() == Frame::Line(b"abcd".to_vec()));
        check!(frames.next().await.unwrap().unwrap() == Frame::TooLong);
        check!(frames.next().await.is_none());
    }
}
