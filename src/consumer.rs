//! A consumer of one partition of an Event Hub: an AMQP 1.0 connection
//! that reads on from a place, in a consumer group.
//!
//! The connection opens under SASL `ANONYMOUS`, as the service's own
//! clients do, and is let in by a Shared Access Signature put to the
//! namespace's `$cbs` node (claims-based security), so a policy's key never
//! crosses the wire. Then a link is attached to
//! `<hub>/ConsumerGroups/<group>/Partitions/<partition>`, its filter the
//! offset the events are to come after. Nothing is acknowledged: a
//! partition is a log, and the place is its reader's.

use std::time::Duration;

use http::endpoint::{Connection, connect};
use http::signed::Signer;
use net::{Endpoint, MAX_BODY, ceiling};
use transport::Presenting;
use transport::error::{Result, TransportError, protocol_error};

use crate::amqp::frame::{Frame, Frames, Layer, Next, code, failure};
use crate::amqp::message::Message;
use crate::amqp::value::Value;
use crate::client::SERVICE;

mod opening;
pub(crate) use opening::{CBS, SELECTOR, TOKEN};

/// The ports a namespace takes AMQP on, in TLS and in the clear, where its
/// URL names none.
const SECURE_PORT: u16 = 5671;
const CLEAR_PORT: u16 = 5672;

/// How many events may be on their way at once, and how many frames.
const CREDIT: u32 = 64;
const WINDOW: u32 = 2048;

/// The annotations a hub writes on each event.
pub(crate) const OFFSET: &str = "x-opt-offset";
pub(crate) const SEQUENCE: &str = "x-opt-sequence-number";

/// The partition a consumer reads, and in which group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Partition {
    pub hub: String,
    pub group: String,
    pub id: String,
}

impl Partition {
    /// The node a link reading it is attached to.
    #[must_use]
    pub fn address(&self) -> String {
        format!(
            "{}/ConsumerGroups/{}/Partitions/{}",
            self.hub, self.group, self.id
        )
    }
}

/// One event read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Read {
    /// Its place in the partition, which the next read may come after: the
    /// service's to write, and opaque.
    pub offset: String,
    pub sequence: u64,
    /// What its sender says of it, by name.
    pub said: Vec<(String, String)>,
    pub body: Vec<u8>,
}

/// A delivery under way: its message so far.
struct Under {
    id: Value,
    settled: bool,
    bytes: Vec<u8>,
}

/// A connection reading one partition.
pub struct Consumer {
    frames: Frames<Box<dyn Connection>>,
    /// The next transfer frame the service sends, and how many more it may.
    next_incoming: u32,
    window: u32,
    /// The events read on the link, and how many more may come.
    delivered: u32,
    credit: u32,
    under: Option<Under>,
}

impl std::fmt::Debug for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer")
            .field("frames", &self.frames)
            .field("delivered", &self.delivered)
            .finish_non_exhaustive()
    }
}

impl Consumer {
    /// Read `partition` of the namespace at `endpoint` on from after the
    /// event at the offset `after`, or from the oldest it holds, let in by
    /// the identity `presenting` holds as the shared access policy
    /// `policy`; asking to be let in by nothing where there is none.
    ///
    /// # Errors
    /// Where the namespace could not be reached, does not speak AMQP 1.0,
    /// refused the token or the partition, or was silent past `timeout`.
    pub fn open(
        endpoint: &str,
        (policy, presenting): (&str, Option<Presenting>),
        partition: &Partition,
        after: Option<&str>,
        timeout: Option<Duration>,
    ) -> Result<Self> {
        let endpoint = Endpoint::parse(endpoint)?;
        let port = if endpoint.secure() {
            SECURE_PORT
        } else {
            CLEAR_PORT
        };
        let endpoint = endpoint.or_port(port);
        let signer = Signer::new(presenting, policy, &endpoint, SERVICE.technology);
        let mut consumer = Self {
            frames: Frames::over(connect(&endpoint, timeout)?),
            next_incoming: 0,
            window: 0,
            delivered: 0,
            credit: 0,
            under: None,
        };
        consumer.begin(endpoint.host())?;
        if signer.signs() {
            consumer.let_in(&signer, endpoint.host(), &partition.hub)?;
        }
        consumer.attach(partition, after)?;
        Ok(consumer)
    }

    /// The next event, or nothing where none came within the timeout or
    /// the service only said it is there.
    ///
    /// # Errors
    /// Where the connection failed, or the service ended it: retryable, for
    /// a new one reads on from the same place.
    pub fn read_next(&mut self) -> Result<Option<Read>> {
        loop {
            let frame = match self.frames.next(Layer::Amqp)? {
                Next::Quiet => return Ok(None),
                Next::Heartbeat => {
                    self.frames.heartbeat()?;
                    return Ok(None);
                }
                Next::Frame(frame) => frame,
            };
            ended(&frame, "to go on").map_err(|why| TransportError::retryable(why.message))?;
            if frame.code == code::FLOW && *frame.fields.field(9) == Value::Boolean(true) {
                self.flow(2, self.delivered, self.credit)?;
            }
            if frame.code != code::TRANSFER {
                continue;
            }
            let Some(message) = self.taken(&frame)? else {
                continue;
            };
            self.delivered = self.delivered.wrapping_add(1);
            self.credit = self.credit.saturating_sub(1);
            if self.credit <= CREDIT / 2 {
                self.replenish()?;
            }
            return event(Message::read(&message)?).map(Some);
        }
    }

    fn replenish(&mut self) -> Result<()> {
        self.credit = CREDIT;
        self.flow(2, self.delivered, CREDIT)
    }

    /// Say that `credit` more messages may come on the link `handle` after
    /// the `delivered` it brought, and that the session's window is open.
    fn flow(&mut self, handle: u32, delivered: u32, credit: u32) -> Result<()> {
        self.window = WINDOW;
        let flow = vec![
            Value::Uint(self.next_incoming),
            Value::Uint(WINDOW),
            Value::Uint(0),
            Value::Uint(WINDOW),
            Value::Uint(handle),
            Value::Uint(delivered),
            Value::Uint(credit),
        ];
        self.frames.send(Layer::Amqp, (code::FLOW, flow), &[])
    }

    /// The message `frame`, a transfer, completes, where it is its last.
    fn taken(&mut self, frame: &Frame) -> Result<Option<Vec<u8>>> {
        let said = |index| *frame.fields.field(index) == Value::Boolean(true);
        self.next_incoming = self.next_incoming.wrapping_add(1);
        self.window = self.window.saturating_sub(1);
        let mut under = self.under.take().unwrap_or_else(|| Under {
            id: frame.fields.field(1).clone(),
            settled: false,
            bytes: Vec::new(),
        });
        under.settled |= said(4);
        let whole = under.bytes.len().saturating_add(frame.payload.len());
        ceiling::within(whole, MAX_BODY, "Xmip reads in one event")?;
        under.bytes.extend_from_slice(&frame.payload);
        let (more, aborted) = (said(5), said(9));
        if more && !aborted {
            self.under = Some(under);
            if self.window == 0 {
                self.flow(2, self.delivered, self.credit)?;
            }
            return Ok(None);
        }
        if aborted {
            return Ok(None);
        }
        if !under.settled {
            let accepted = Value::described(code::ACCEPTED, Vec::new());
            let disposition = vec![
                Value::Boolean(true),
                under.id,
                Value::Null,
                Value::Boolean(true),
                accepted,
            ];
            self.frames
                .send(Layer::Amqp, (code::DISPOSITION, disposition), &[])?;
        }
        Ok(Some(under.bytes))
    }
}

/// Nothing where `frame` ends nothing; why where it ends the link, the
/// session or the connection while Xmip asks for `what`.
fn ended(frame: &Frame, what: &str) -> Result<()> {
    match frame.code {
        code::DETACH => Err(failure(what, frame.fields.field(2))),
        code::END | code::CLOSE => Err(failure(what, frame.fields.field(0))),
        _ => Ok(()),
    }
}

/// The event `message` is, by the place the hub wrote on it.
fn event(message: Message) -> Result<Read> {
    let noted = |name| message.annotations.entry(name);
    let offset = noted(OFFSET)
        .and_then(Value::as_str)
        .ok_or_else(|| protocol_error("an event with no offset"))?;
    let sequence = noted(SEQUENCE)
        .and_then(Value::as_number)
        .ok_or_else(|| protocol_error("an event with no sequence number"))?;
    let said = match &message.application {
        Value::Map(entries) => entries.iter().filter_map(said).collect(),
        _ => Vec::new(),
    };
    Ok(Read {
        offset: placed(offset)?.to_string(),
        sequence,
        said,
        body: message.body.into_bytes()?,
    })
}

/// One of the sender's properties as text, where its value has a text: a
/// text, a truth or a whole number.
fn said((name, value): &(Value, Value)) -> Option<(String, String)> {
    let value = match value {
        Value::Boolean(truth) => truth.to_string(),
        Value::Int(number) => number.to_string(),
        Value::Long(number) => number.to_string(),
        value => match value.as_number() {
            Some(number) => number.to_string(),
            None => value.as_str()?.to_string(),
        },
    };
    Some((name.as_str()?.to_string(), value))
}

/// `offset` where it can stand in a filter: printable, short, and with
/// nothing that would end the text it is quoted in.
///
/// # Errors
/// Where it cannot.
pub fn placed(offset: &str) -> Result<&str> {
    let stands = |byte: u8| byte.is_ascii_graphic() && byte != b'\'' && byte != b'\\';
    if offset.is_empty() || offset.len() > 128 || !offset.bytes().all(stands) {
        return Err(TransportError::permanent("no Event Hubs offset"));
    }
    Ok(offset)
}
