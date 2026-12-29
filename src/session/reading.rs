//! The far end a consumer reads: enough of AMQP 1.0 to let one consumer in
//! by its token and hand it the events the session holds on one partition,
//! until it goes.
//!
//! What it holds of the exchange is what a consumer is to keep to: a token
//! put before a link is attached, where the session is handed something to
//! admit by; events only as far as the link's credit; and a heartbeat once
//! nothing is left, which the consumer answers.

use std::net::{TcpListener, TcpStream};

use net::http::Request;
use transport::error::{Result, protocol_error};
use transport::socket;

use super::Session;
use crate::amqp::frame::{AMQP, Frame, Frames, LARGEST, Layer, Next, SASL, code, error};
use crate::amqp::message::{Body, Message};
use crate::amqp::value::Value;
use crate::consumer::{CBS, OFFSET, SELECTOR, SEQUENCE, TOKEN};

/// How much of a message one transfer frame carries here.
const PIECE: usize = 32 * 1024;

/// What a consumer did, as [`Session::serve_consumer`] reports it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Served {
    /// The node it read, `hub/ConsumerGroups/group/Partitions/0`.
    pub address: String,
    /// The offset it read on from after, `-1` where from the oldest.
    pub after: String,
    /// How many events it was sent.
    pub sent: usize,
    /// How many heartbeats it answered.
    pub heartbeats: usize,
    /// Why it was refused, where it was.
    pub refused: Option<String>,
}

/// One consumer's connection.
struct Serving<'a> {
    session: &'a Session,
    frames: Frames<TcpStream>,
    served: Served,
    admitted: bool,
    /// The link events go out on, its handle, and what is left to send.
    reading: Option<(Value, Vec<Message>)>,
    delivery: u32,
    closed: bool,
}

impl Session {
    /// Accept one connection on `listener` and serve the consumer on it
    /// until it goes: what it read.
    ///
    /// # Errors
    /// Where the connection could not be accepted, or what came on it is no
    /// consumer.
    pub fn serve_consumer(&self, listener: &TcpListener) -> Result<Served> {
        let (stream, _) = socket::accept_tcp(listener, self.timeout)?;
        let mut serving = Serving {
            session: self,
            frames: Frames::over(stream),
            served: Served::default(),
            admitted: self.admit.is_none(),
            reading: None,
            delivery: 0,
            closed: false,
        };
        serving.greet()?;
        loop {
            match serving.frames.next(Layer::Amqp) {
                Ok(Next::Frame(frame)) => {
                    match serving.answer(&frame) {
                        Ok(()) if !serving.closed => {}
                        Ok(()) => return Ok(serving.served),
                        // Gone while it was written to.
                        Err(gone) if gone.retryable => return Ok(serving.served),
                        Err(broken) => return Err(broken),
                    }
                }
                Ok(Next::Heartbeat) => {
                    serving.served.heartbeats = serving.served.heartbeats.saturating_add(1);
                }
                // Gone, or silent past the timeout: it has read what it
                // came for.
                Ok(Next::Quiet) | Err(_) => return Ok(serving.served),
            }
        }
    }

    /// The events held on `partition` of `hub` whose place is after
    /// `after`, as a hub sends them.
    fn after(&self, hub: &str, partition: &str, after: i64) -> Vec<Message> {
        let on = format!("/{hub}/partitions/{partition}#");
        let events = self.hubs.get(hub).into_iter().flatten();
        events
            .filter_map(|event| {
                let (_, sequence) = event.origin_uri.split_once(&on)?;
                let sequence = sequence.parse::<i64>().ok().filter(|it| *it > after)?;
                Some(Message {
                    annotations: Value::Map(vec![
                        (Value::symbol(OFFSET), Value::Text(sequence.to_string())),
                        (Value::symbol(SEQUENCE), Value::Long(sequence)),
                    ]),
                    application: Value::Map(vec![(Value::text("sent"), Value::Long(sequence))]),
                    ..Message::of(Body::Data(event.bytes.clone()))
                })
            })
            .collect()
    }
}

impl Serving<'_> {
    fn greet(&mut self) -> Result<()> {
        self.frames.agree(SASL)?;
        let mechanisms = Value::Array(vec![Value::symbol("EXTERNAL"), Value::symbol("ANONYMOUS")]);
        let offered = (code::SASL_MECHANISMS, vec![mechanisms]);
        self.frames.send(Layer::Sasl, offered, &[])?;
        let Next::Frame(init) = self.frames.next(Layer::Sasl)? else {
            return Err(protocol_error("a consumer that says no SASL mechanism"));
        };
        if init.code != code::SASL_INIT || init.fields.field(0).as_str() != Some("ANONYMOUS") {
            return Err(protocol_error("a consumer by another SASL mechanism"));
        }
        let taken = (code::SASL_OUTCOME, vec![Value::Ubyte(0)]);
        self.frames.send(Layer::Sasl, taken, &[])?;
        self.frames.agree(AMQP)
    }

    fn send(&mut self, code: u64, fields: Vec<Value>) -> Result<()> {
        self.frames.send(Layer::Amqp, (code, fields), &[])
    }

    fn answer(&mut self, frame: &Frame) -> Result<()> {
        match frame.code {
            code::OPEN => {
                let open = vec![Value::text("hub"), Value::Null, Value::Uint(LARGEST)];
                self.send(code::OPEN, open)
            }
            code::BEGIN => self.send(
                code::BEGIN,
                vec![
                    Value::Ushort(0),
                    Value::Uint(0),
                    Value::Uint(2048),
                    Value::Uint(2048),
                ],
            ),
            code::ATTACH => self.attached(&frame.fields),
            code::FLOW => self.flowed(&frame.fields),
            code::TRANSFER => self.asked(frame),
            _ => Ok(()),
        }
    }

    /// An attach answered in kind, the asking link given its credit; one to
    /// a partition refused where no token let the consumer in.
    fn attached(&mut self, fields: &Value) -> Result<()> {
        let at = |index: usize| fields.field(index).clone();
        let receives = at(2) == Value::Boolean(true);
        let source = at(5);
        let source = source
            .as_described()
            .map_or(&Value::Null, |(_, source)| source);
        let address = source.field(0).as_str().unwrap_or_default();
        let reads = receives && address != CBS;
        let messages = reads.then(|| self.held(address, source)).flatten();
        let refused = reads && !(self.admitted && messages.is_some());
        let answered = if refused { Value::Null } else { at(5) };
        let attach = vec![
            at(0),
            at(1),
            Value::Boolean(!receives),
            Value::Null,
            Value::Null,
            answered,
            at(6),
            Value::Null,
            Value::Null,
            Value::Uint(0),
        ];
        self.send(code::ATTACH, attach)?;
        if refused {
            let (condition, why) = if self.admitted {
                ("amqp:not-found", "no such partition")
            } else {
                ("amqp:unauthorized-access", "no token let this link in")
            };
            self.served.refused = Some(why.to_string());
            let detach = vec![at(1), Value::Boolean(true), error(condition, why)];
            return self.send(code::DETACH, detach);
        }
        if reads {
            self.reading = messages.map(|messages| (at(1), messages));
            return Ok(());
        }
        if receives {
            return Ok(());
        }
        let credit = vec![
            Value::Uint(0),
            Value::Uint(2048),
            Value::Uint(0),
            Value::Uint(2048),
            at(1),
            Value::Uint(0),
            Value::Uint(1),
        ];
        self.send(code::FLOW, credit)
    }

    /// What is held for a consumer attached to `address` with `source`;
    /// none where it names no partition the session has.
    fn held(&mut self, address: &str, source: &Value) -> Option<Vec<Message>> {
        let (hub, rest) = address.split_once("/ConsumerGroups/")?;
        let (_, partition) = rest.split_once("/Partitions/")?;
        let partition: u32 = partition.parse().ok().filter(|p| *p < super::PARTITIONS)?;
        let (_, selector) = source.field(7).entry(SELECTOR)?.as_described()?;
        let after = selector
            .as_str()?
            .strip_prefix("amqp.annotation.x-opt-offset > '")?
            .strip_suffix('\'')?;
        self.served.address = address.to_string();
        self.served.after = after.to_string();
        let after = after.parse().ok()?;
        Some(self.session.after(hub, &partition.to_string(), after))
    }

    /// Credit given: as many events as it covers, then a heartbeat once
    /// none is left.
    fn flowed(&mut self, fields: &Value) -> Result<()> {
        let Some((handle, mut left)) = self.reading.take() else {
            return Ok(());
        };
        if *fields.field(4) != handle {
            self.reading = Some((handle, left));
            return Ok(());
        }
        let credit = fields.field(6).as_number().unwrap_or_default();
        let covered = usize::try_from(credit)
            .unwrap_or(usize::MAX)
            .min(left.len());
        let rest = left.split_off(covered);
        for message in left {
            self.transfer(&handle, &message.written()?)?;
            self.served.sent = self.served.sent.saturating_add(1);
        }
        let done = rest.is_empty();
        self.reading = Some((handle, rest));
        if !done {
            return Ok(());
        }
        if self.session.ends {
            let ended = error("amqp:connection:forced", "the token is at its end");
            self.closed = true;
            return self.send(code::CLOSE, vec![ended]);
        }
        self.frames.heartbeat()
    }

    /// `message` sent on the link `handle`, in as many frames as it takes.
    fn transfer(&mut self, handle: &Value, message: &[u8]) -> Result<()> {
        let mut pieces = message.chunks(PIECE).peekable();
        while let Some(piece) = pieces.next() {
            let transfer = vec![
                handle.clone(),
                Value::Uint(self.delivery),
                Value::Binary(self.delivery.to_be_bytes().to_vec()),
                Value::Uint(0),
                Value::Boolean(true),
                Value::Boolean(pieces.peek().is_some()),
            ];
            self.frames
                .send(Layer::Amqp, (code::TRANSFER, transfer), piece)?;
        }
        self.delivery = self.delivery.saturating_add(1);
        Ok(())
    }

    /// A token put: checked by what the session admits by, and answered on
    /// the consumer's answering link, whose handle is the one after.
    fn asked(&mut self, frame: &Frame) -> Result<()> {
        let question = Message::read(&frame.payload)?;
        let named = |name| question.application.entry(name).and_then(Value::as_str);
        let token = match &question.body {
            Body::Value(token) => token.as_str().unwrap_or_default(),
            Body::Data(_) => "",
        };
        let request = Request::new("PUT", "/").header(codec::header::AUTHORIZATION, token);
        let refused = if named("operation") == Some("put-token") && named("type") == Some(TOKEN) {
            azure::signing::refusing(self.session.admit.as_deref(), &request)
        } else {
            Some("no token was put".to_string())
        };
        self.admitted = refused.is_none();
        let (status, why) = refused
            .as_ref()
            .map_or((202, "Accepted"), |why| (401, why.as_str()));
        let answer = Message {
            application: Value::Map(vec![
                (Value::text("status-code"), Value::Int(status)),
                (Value::text("status-description"), Value::text(why)),
            ]),
            ..Message::of(Body::Value(Value::Null))
        };
        self.served.refused = refused;
        self.transfer(&Value::Uint(1), &answer.written()?)
    }
}
