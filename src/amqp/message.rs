//! An AMQP 1.0 message (part 3): its sections, written and read.

use transport::error::{Result, protocol_error};

use super::value::{Reader, Value};

/// The sections by their descriptors.
const HEADER: u64 = 0x70;
const DELIVERY_ANNOTATIONS: u64 = 0x71;
const MESSAGE_ANNOTATIONS: u64 = 0x72;
const PROPERTIES: u64 = 0x73;
const APPLICATION_PROPERTIES: u64 = 0x74;
const DATA: u64 = 0x75;
const SEQUENCE: u64 = 0x76;
const VALUE: u64 = 0x77;
const FOOTER: u64 = 0x78;

/// A message as a consumer and a hub read it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    /// What the service says of it: its offset and sequence number.
    pub annotations: Value,
    pub properties: Value,
    /// What its sender says of it.
    pub application: Value,
    pub body: Body,
}

/// A message's body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Body {
    /// Its data sections, one after another.
    Data(Vec<u8>),
    /// The value it is.
    Value(Value),
}

impl Message {
    /// A message of `body` alone.
    #[must_use]
    pub const fn of(body: Body) -> Self {
        Self {
            annotations: Value::Null,
            properties: Value::Null,
            application: Value::Null,
            body,
        }
    }

    /// It as its sections are written, those that say nothing left out.
    ///
    /// # Errors
    /// Where a section is longer than AMQP says a length in.
    pub fn written(self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        let body = match self.body {
            Body::Data(bytes) => (DATA, Value::Binary(bytes)),
            Body::Value(value) => (VALUE, value),
        };
        for (code, section) in [
            (MESSAGE_ANNOTATIONS, self.annotations),
            (PROPERTIES, self.properties),
            (APPLICATION_PROPERTIES, self.application),
        ] {
            if section != Value::Null {
                described(code, section).write(&mut out)?;
            }
        }
        described(body.0, body.1).write(&mut out)?;
        Ok(out)
    }

    /// The message `bytes` is.
    ///
    /// # Errors
    /// Where they are no message: a section that is none, or no body.
    pub fn read(bytes: &[u8]) -> Result<Self> {
        let mut reader = Reader::new(bytes);
        let mut message = Self::of(Body::Value(Value::Null));
        let mut body = None;
        while !reader.rest().is_empty() {
            let section = Value::read(&mut reader)?;
            let Value::Described(descriptor, section) = section else {
                return Err(protocol_error("an AMQP message with a section of no kind"));
            };
            match (descriptor.as_number(), *section) {
                (Some(HEADER | DELIVERY_ANNOTATIONS | FOOTER), _) => {}
                (Some(MESSAGE_ANNOTATIONS), section) => message.annotations = section,
                (Some(PROPERTIES), section) => message.properties = section,
                (Some(APPLICATION_PROPERTIES), section) => message.application = section,
                (Some(DATA), Value::Binary(mut bytes)) => match &mut body {
                    None => body = Some(Body::Data(bytes)),
                    Some(Body::Data(held)) => held.append(&mut bytes),
                    Some(Body::Value(_)) => return Err(two_bodies()),
                },
                (Some(VALUE | SEQUENCE), value) => {
                    if body.replace(Body::Value(value)).is_some() {
                        return Err(two_bodies());
                    }
                }
                _ => return Err(protocol_error("an AMQP message with a section of no kind")),
            }
        }
        message.body = body.ok_or_else(|| protocol_error("an AMQP message with no body"))?;
        Ok(message)
    }
}

impl Body {
    /// The bytes it is as a Stream: data, a binary or a text as it is, and
    /// any other value as AMQP writes it.
    ///
    /// # Errors
    /// Where the value is longer than AMQP says a length in.
    pub fn into_bytes(self) -> Result<Vec<u8>> {
        match self {
            Self::Data(bytes) | Self::Value(Value::Binary(bytes)) => Ok(bytes),
            Self::Value(Value::Text(text)) => Ok(text.into_bytes()),
            Self::Value(value) => {
                let mut out = Vec::new();
                value.write(&mut out)?;
                Ok(out)
            }
        }
    }
}

fn described(code: u64, section: Value) -> Value {
    Value::Described(Box::new(Value::Ulong(code)), Box::new(section))
}

fn two_bodies() -> transport::TransportError {
    protocol_error("an AMQP message with two bodies")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_reads_back_and_its_data_sections_are_one_body() {
        let message = Message {
            annotations: Value::Map(vec![(Value::symbol("x-opt-offset"), Value::text("8"))]),
            application: Value::Map(vec![(Value::text("sender"), Value::text("c1"))]),
            ..Message::of(Body::Data(b"UNA".to_vec()))
        };
        let mut bytes = message.clone().written().expect("written");
        assert_eq!(Message::read(&bytes).expect("read"), message);
        described(DATA, Value::Binary(b"+UNB".to_vec()))
            .write(&mut bytes)
            .expect("written");
        let read = Message::read(&bytes).expect("read");
        assert_eq!(read.body.into_bytes().expect("bytes"), b"UNA+UNB");
    }

    #[test]
    fn a_body_that_is_a_value_is_its_text_its_bytes_or_the_value_as_written() {
        for (value, bytes) in [
            (Value::text("text"), b"text".to_vec()),
            (Value::Binary(vec![0xff]), vec![0xff]),
            (Value::Boolean(true), vec![0x41]),
        ] {
            let written = Message::of(Body::Value(value)).written().expect("written");
            let read = Message::read(&written).expect("read");
            assert_eq!(read.body.into_bytes().expect("bytes"), bytes);
        }
    }

    #[test]
    fn what_is_no_message_is_refused() {
        let data = Message::of(Body::Data(Vec::new())).written().expect("ok");
        let value = Message::of(Body::Value(Value::Null)).written().expect("ok");
        for (bytes, why) in [
            (Vec::new(), "no body"),
            (vec![0x40], "of no kind"),
            ([data.clone(), value.clone()].concat(), "two bodies"),
            ([value, data].concat(), "two bodies"),
            (vec![0x00, 0x53, 0x79, 0x40], "of no kind"),
        ] {
            let refused = Message::read(&bytes).expect_err("no message");
            assert!(refused.message.contains(why), "{refused}");
        }
    }
}
