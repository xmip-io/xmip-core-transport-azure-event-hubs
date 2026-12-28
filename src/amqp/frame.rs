//! AMQP 1.0's frames (part 2): the protocol headers a connection opens
//! with, a performative and what it carries on a channel, and a connection
//! read frame by frame.

use std::io::{Read, Write};

use net::ceiling;
use transport::error::{Result, TransportError, classify, protocol_error};

use super::value::{Reader, Value};

/// The performatives and the other described types a consumer and a hub
/// exchange, by their descriptors (parts 2, 3 and 5).
pub mod code {
    pub const OPEN: u64 = 0x10;
    pub const BEGIN: u64 = 0x11;
    pub const ATTACH: u64 = 0x12;
    pub const FLOW: u64 = 0x13;
    pub const TRANSFER: u64 = 0x14;
    pub const DISPOSITION: u64 = 0x15;
    pub const DETACH: u64 = 0x16;
    pub const END: u64 = 0x17;
    pub const CLOSE: u64 = 0x18;
    pub const ERROR: u64 = 0x1d;
    pub const ACCEPTED: u64 = 0x24;
    pub const SOURCE: u64 = 0x28;
    pub const TARGET: u64 = 0x29;
    pub const SASL_MECHANISMS: u64 = 0x40;
    pub const SASL_INIT: u64 = 0x41;
    pub const SASL_OUTCOME: u64 = 0x44;
}

/// What an AMQP connection opens with, and what its SASL layer does.
pub const AMQP: [u8; 8] = *b"AMQP\x00\x01\x00\x00";
pub const SASL: [u8; 8] = *b"AMQP\x03\x01\x00\x00";

/// The largest frame either side takes: what Event Hubs offers itself.
pub const LARGEST: u32 = 64 * 1024;

/// A frame's type: AMQP's own, or its SASL layer's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layer {
    Amqp,
    Sasl,
}

impl Layer {
    const fn byte(self) -> u8 {
        match self {
            Self::Amqp => 0,
            Self::Sasl => 1,
        }
    }
}

/// One frame: its performative and what follows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Frame {
    /// The performative's descriptor ([`code`]) and its fields.
    pub code: u64,
    pub fields: Value,
    /// A transfer's part of its message; empty in any other.
    pub payload: Vec<u8>,
}

/// A connection of frames. What is read of a frame before a read's wait
/// runs out is kept, so the next read goes on with it.
pub struct Frames<C> {
    connection: C,
    held: Vec<u8>,
}

impl<C> std::fmt::Debug for Frames<C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Frames")
            .field("held", &self.held.len())
            .finish_non_exhaustive()
    }
}

/// What the next read of a connection gave.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Frame(Frame),
    /// A frame with nothing in it: the far side says it is there.
    Heartbeat,
    /// Nothing came within the connection's wait.
    Quiet,
}

impl<C: Read + Write> Frames<C> {
    /// Frames over `connection`, none read yet.
    #[must_use]
    pub const fn over(connection: C) -> Self {
        Self {
            connection,
            held: Vec::new(),
        }
    }

    /// Say `header` and hear the same: the layer both speak next.
    ///
    /// # Errors
    /// Where the connection failed, or the far side speaks another.
    pub fn agree(&mut self, header: [u8; 8]) -> Result<()> {
        self.say(&header)?;
        self.hear(header)
    }

    /// Hear `header` from the far side.
    ///
    /// # Errors
    /// As [`Self::agree`].
    pub fn hear(&mut self, header: [u8; 8]) -> Result<()> {
        while self.held.len() < header.len() {
            if !self.fill()? {
                return Err(silent());
            }
        }
        let rest = self.held.split_off(header.len());
        let said = std::mem::replace(&mut self.held, rest);
        if said != header {
            return Err(protocol_error(
                "the far side does not speak this layer of AMQP 1.0",
            ));
        }
        Ok(())
    }

    /// Say `bytes`.
    ///
    /// # Errors
    /// Where the connection failed.
    pub fn say(&mut self, bytes: &[u8]) -> Result<()> {
        self.connection
            .write_all(bytes)
            .and_then(|()| self.connection.flush())
            .map_err(|e| classify("writing an AMQP frame", &e))
    }

    /// Send the performative `code` with `fields`, and `payload` after it.
    ///
    /// # Errors
    /// Where the frame is over [`LARGEST`] or the connection failed.
    pub fn send(
        &mut self,
        layer: Layer,
        (code, fields): (u64, Vec<Value>),
        payload: &[u8],
    ) -> Result<()> {
        let mut frame = vec![0, 0, 0, 0, 2, layer.byte(), 0, 0];
        Value::described(code, fields).write(&mut frame)?;
        frame.extend_from_slice(payload);
        let most: usize = transport::error::fitting(LARGEST, "a frame this machine holds")?;
        ceiling::within(frame.len(), most, "one AMQP frame carries")?;
        let size: u32 = transport::error::fitting(frame.len(), "an AMQP frame of over 4 GiB")?;
        for (place, byte) in frame.iter_mut().zip(size.to_be_bytes()) {
            *place = byte;
        }
        self.say(&frame)
    }

    /// Send a frame with nothing in it, which keeps the connection from
    /// being taken for idle (part 2, section 2.4.5).
    ///
    /// # Errors
    /// Where the connection failed.
    pub fn heartbeat(&mut self) -> Result<()> {
        self.say(&[0, 0, 0, 8, 2, Layer::Amqp.byte(), 0, 0])
    }

    /// The next frame, of `layer`.
    ///
    /// # Errors
    /// Where the connection failed or closed, or what came is no frame.
    pub fn next(&mut self, layer: Layer) -> Result<Next> {
        let frame = loop {
            if let Some(size) = self.size()?
                && self.held.len() >= size
            {
                let rest = self.held.split_off(size);
                break std::mem::replace(&mut self.held, rest);
            }
            if !self.fill()? {
                return Ok(Next::Quiet);
            }
        };
        let [_, _, _, _, offset, kind, ..] = frame.as_slice() else {
            return Err(protocol_error("an AMQP frame with no header"));
        };
        // The offset counts words of four bytes, and the header is two.
        let body = usize::from(*offset).saturating_mul(4);
        let body = frame
            .get(body..)
            .filter(|_| *offset >= 2 && *kind == layer.byte())
            .ok_or_else(|| protocol_error("an AMQP frame whose header is not one"))?;
        if body.is_empty() {
            return Ok(Next::Heartbeat);
        }
        let mut reader = Reader::new(body);
        let performative = Value::read(&mut reader)?;
        let Value::Described(descriptor, fields) = performative else {
            return Err(protocol_error("an AMQP frame with no performative"));
        };
        let Value::Ulong(code) = *descriptor else {
            return Err(protocol_error(
                "an AMQP performative named by no descriptor",
            ));
        };
        Ok(Next::Frame(Frame {
            code,
            fields: *fields,
            payload: reader.rest().to_vec(),
        }))
    }

    /// The size the frame under way says it is, once that much is read.
    fn size(&self) -> Result<Option<usize>> {
        let Some(size) = self.held.first_chunk::<4>() else {
            return Ok(None);
        };
        let size = u32::from_be_bytes(*size);
        if !(8..=LARGEST).contains(&size) {
            return Err(protocol_error(format!(
                "an AMQP frame of {size} bytes, and one is 8 to {LARGEST}"
            )));
        }
        transport::error::fitting(size, "a frame this machine holds").map(Some)
    }

    /// Read what there is; whether anything came within the wait.
    fn fill(&mut self) -> Result<bool> {
        let mut piece = [0; 16 * 1024];
        match self.connection.read(&mut piece) {
            Ok(0) => Err(TransportError::retryable(
                "the far side closed the AMQP connection",
            )),
            Ok(read) => {
                self.held.extend(piece.iter().take(read));
                Ok(true)
            }
            Err(e) if net::timed_out(&e) => Ok(false),
            Err(e) => Err(classify("reading an AMQP frame", &e)),
        }
    }
}

/// The far side said nothing where it owed an answer.
#[must_use]
pub fn silent() -> TransportError {
    TransportError::retryable("the far side did not answer within the timeout")
}

/// What `error`, an AMQP error as a close, an end, a detach or an outcome
/// carries one (part 2, section 2.8.15), says went wrong: retryable but
/// where the condition is one the same request meets again.
#[must_use]
pub fn failure(doing: &str, error: &Value) -> TransportError {
    let fields = error
        .as_described()
        .map_or(&Value::Null, |(_, fields)| fields);
    let condition = fields.field(0).as_str().unwrap_or("no error named");
    let said = fields.field(1).as_str().unwrap_or_default();
    let message = format!("Event Hubs refused {doing}: {condition} {said}");
    let message = message.trim_end().to_string();
    if matches!(
        condition,
        "amqp:unauthorized-access"
            | "amqp:not-found"
            | "amqp:not-allowed"
            | "amqp:not-implemented"
            | "amqp:invalid-field"
            | "com.microsoft:argument-error"
            | "com.microsoft:argument-out-of-range"
    ) {
        TransportError::permanent(message)
    } else {
        TransportError::retryable(message)
    }
}

/// An error `condition` in words, as [`failure`] reads one.
#[must_use]
pub fn error(condition: &str, said: &str) -> Value {
    Value::described(
        code::ERROR,
        vec![Value::symbol(condition), Value::text(said)],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    /// Pieces read one a read, a wait that ran out where one is empty;
    /// closed after the last.
    struct Pieces(std::collections::VecDeque<Vec<u8>>);

    impl Read for Pieces {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            match self.0.pop_front() {
                None => Ok(0),
                Some(piece) if piece.is_empty() => Err(io::ErrorKind::WouldBlock.into()),
                Some(piece) => {
                    out[..piece.len()].copy_from_slice(&piece);
                    Ok(piece.len())
                }
            }
        }
    }

    impl Write for Pieces {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.push_back(bytes.to_vec());
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn pieces(pieces: &[&[u8]]) -> Frames<Pieces> {
        Frames::over(Pieces(pieces.iter().map(|p| p.to_vec()).collect()))
    }

    #[test]
    fn a_frame_cut_by_a_wait_that_ran_out_is_read_on() {
        let mut written = pieces(&[]);
        let fields = vec![Value::Uint(7)];
        written
            .send(Layer::Amqp, (code::TRANSFER, fields.clone()), b"body")
            .expect("written");
        written.heartbeat().expect("written");
        let bytes = written.connection.0.make_contiguous().concat();
        let (start, rest) = bytes.split_at(5);
        let mut read = pieces(&[start, b"", rest]);
        assert_eq!(read.next(Layer::Amqp).expect("a wait"), Next::Quiet);
        let whole = Frame {
            code: code::TRANSFER,
            fields: Value::List(fields),
            payload: b"body".to_vec(),
        };
        assert_eq!(read.next(Layer::Amqp).expect("read"), Next::Frame(whole));
        assert_eq!(read.next(Layer::Amqp).expect("read"), Next::Heartbeat);
        assert!(read.next(Layer::Amqp).expect_err("closed").retryable);
    }

    #[test]
    fn a_frame_that_is_none_is_refused_before_it_is_waited_for() {
        for (bytes, why) in [
            (&[0xff, 0xff, 0xff, 0xff][..], "4294967295 bytes"),
            (&[0, 0, 0, 7], "7 bytes"),
            (&[0, 0, 0, 8, 1, 0, 0, 0], "header"),
            (&[0, 0, 0, 8, 3, 0, 0, 0], "header"),
            (&[0, 0, 0, 8, 2, 1, 0, 0], "header"),
            (&[0, 0, 0, 9, 2, 0, 0, 0, 0x40], "no performative"),
        ] {
            let refused = pieces(&[bytes]).next(Layer::Amqp).expect_err("no frame");
            assert!(refused.message.contains(why), "{bytes:?}: {refused}");
        }
        let http = pieces(&[b"HTTP/1.1 400"]).hear(AMQP).expect_err("no AMQP");
        assert!(http.message.contains("AMQP 1.0"), "{http}");
    }

    #[test]
    fn an_error_is_said_and_is_final_where_the_same_request_meets_it_again() {
        let denied = failure("the read", &error("amqp:unauthorized-access", "no"));
        assert!(!denied.retryable);
        assert!(denied.message.ends_with("amqp:unauthorized-access no"));
        assert!(failure("the read", &error("com.microsoft:server-busy", "")).retryable);
        assert!(failure("the read", &Value::Null).retryable);
    }
}
