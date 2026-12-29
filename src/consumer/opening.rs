//! A consumer let in and set to read: the connection and its session
//! begun, the token put to the `$cbs` node, the link to the partition
//! attached.

use http::signed::Signer;
use net::http::Request;
use transport::error::{Result, fitting, protocol_error};

use super::{Consumer, OFFSET, Partition, WINDOW, ended};
use crate::amqp::frame::{AMQP, Frame, LARGEST, Layer, Next, SASL, code, silent};
use crate::amqp::message::{Body, Message};
use crate::amqp::value::Value;

/// The node a token is put to, and the two links it is put and answered on.
pub(crate) const CBS: &str = "$cbs";
const ASKING: &str = "xmip-asking";
const ANSWERED: &str = "xmip-answered";
/// The link events come on.
const READING: &str = "xmip-reading";

/// How long the service may be silent before it says it is there, in
/// milliseconds. Each time it does is answered, which keeps the connection
/// from being taken for idle with no timer on this side.
const IDLE: u32 = 60_000;

/// The type a Shared Access Signature is put under.
pub(crate) const TOKEN: &str = "servicebus.windows.net:sastoken";

/// The filter's name, and its descriptor, which a link reads on by.
pub(crate) const SELECTOR: &str = "apache.org:selector-filter:string";
const SELECTOR_CODE: u64 = 0x0000_468C_0000_0004;

impl Consumer {
    /// The connection and its one session begun.
    pub(super) fn begin(&mut self, host: &str) -> Result<()> {
        self.frames.agree(SASL)?;
        let offered = self.expect(Layer::Sasl, code::SASL_MECHANISMS, "SASL")?;
        let anonymous = "ANONYMOUS";
        let takes = match offered.field(0) {
            Value::Array(names) => names.iter().any(|name| name.as_str() == Some(anonymous)),
            name => name.as_str() == Some(anonymous),
        };
        if !takes {
            return Err(protocol_error(
                "the namespace does not take SASL ANONYMOUS, which a token is put after",
            ));
        }
        let init = vec![Value::symbol(anonymous), Value::Null, Value::text(host)];
        self.frames
            .send(Layer::Sasl, (code::SASL_INIT, init), &[])?;
        let outcome = self.expect(Layer::Sasl, code::SASL_OUTCOME, "SASL")?;
        if outcome.field(0).as_number() != Some(0) {
            return Err(protocol_error("the namespace refused SASL ANONYMOUS"));
        }
        self.frames.agree(AMQP)?;
        // Of this connection alone: a link of the same name from the same
        // container would take another's place.
        let container = codec::hex::encode(&codec::random::array::<16>());
        let open = vec![
            Value::text(&format!("xmip-{container}")),
            Value::text(host),
            Value::Uint(LARGEST),
            Value::Ushort(0),
            Value::Uint(IDLE),
        ];
        self.frames.send(Layer::Amqp, (code::OPEN, open), &[])?;
        self.expect(Layer::Amqp, code::OPEN, "the connection")?;
        let window = vec![
            Value::Null,
            Value::Uint(0),
            Value::Uint(WINDOW),
            Value::Uint(WINDOW),
        ];
        self.frames.send(Layer::Amqp, (code::BEGIN, window), &[])?;
        let begun = self.expect(Layer::Amqp, code::BEGIN, "the session")?;
        self.next_incoming = number(begun.field(1))?;
        self.window = WINDOW;
        Ok(())
    }

    /// Let in to `hub` at `host` by a token `signer` makes for it.
    pub(super) fn let_in(&mut self, signer: &Signer, host: &str, hub: &str) -> Result<()> {
        let resource = format!("amqps://{host}/{hub}");
        let request = signer.sign(&resource, Request::new("PUT", "/"), 0)?;
        let token = request
            .header_value(codec::header::AUTHORIZATION)
            .unwrap_or_default();

        let cbs = || Value::described(code::SOURCE, vec![Value::text(CBS)]);
        let node = |name| Value::described(code::TARGET, vec![Value::text(name)]);
        let asking = link(ASKING, 0, false, Value::Null, node(CBS));
        self.frames.send(Layer::Amqp, (code::ATTACH, asking), &[])?;
        let answered = link(ANSWERED, 1, true, cbs(), node(ANSWERED));
        self.frames
            .send(Layer::Amqp, (code::ATTACH, answered), &[])?;
        self.flow(1, 0, 1)?;
        // The service's handle of the asking link, on which it says the
        // question may come.
        let mut handle = None;
        loop {
            let Frame { code, fields, .. } = self.answer("the token")?;
            if code == code::ATTACH && fields.field(0).as_str() == Some(ASKING) {
                handle = fields.field(1).as_number();
            } else if code == code::FLOW
                && handle.is_some()
                && fields.field(4).as_number() == handle
                && fields.field(6).as_number() > Some(0)
            {
                break;
            }
        }
        let question = Message {
            // Its message-id, and where the answer goes.
            properties: Value::List(vec![
                Value::text("1"),
                Value::Null,
                Value::Null,
                Value::Null,
                Value::text(ANSWERED),
            ]),
            application: Value::Map(vec![
                (Value::text("operation"), Value::text("put-token")),
                (Value::text("type"), Value::text(TOKEN)),
                (Value::text("name"), Value::text(&resource)),
            ]),
            ..Message::of(Body::Value(Value::text(token)))
        };
        let transfer = vec![
            Value::Uint(0),
            Value::Uint(0),
            Value::Binary(vec![0]),
            Value::Uint(0),
            Value::Boolean(true),
        ];
        self.frames.send(
            Layer::Amqp,
            (code::TRANSFER, transfer),
            &question.written()?,
        )?;
        let answer = loop {
            let frame = self.answer("the token")?;
            if frame.code == code::TRANSFER
                && let Some(answer) = self.taken(&frame)?
            {
                break Message::read(&answer)?;
            }
        };
        let said = |name| answer.application.entry(name);
        let status = said("status-code").and_then(Value::as_number);
        let status = status.and_then(|status| u16::try_from(status).ok());
        let status = status.unwrap_or_default();
        http::status::answered(status, || {
            let why = said("status-description").and_then(Value::as_str);
            format!(
                "Event Hubs refused the token: {status} {}",
                why.unwrap_or_default()
            )
        })
    }

    /// The link events come on attached, and events asked for.
    pub(super) fn attach(&mut self, partition: &Partition, after: Option<&str>) -> Result<()> {
        // `-1` comes before every offset: the oldest event there is.
        let after = after.unwrap_or("-1");
        let selector = format!("amqp.annotation.{OFFSET} > '{after}'");
        let filter = Value::Described(
            Box::new(Value::Ulong(SELECTOR_CODE)),
            Box::new(Value::Text(selector)),
        );
        let mut source = vec![Value::Text(partition.address())];
        source.resize(7, Value::Null);
        source.push(Value::Map(vec![(Value::symbol(SELECTOR), filter)]));
        let source = Value::described(code::SOURCE, source);
        let target = Value::described(code::TARGET, vec![Value::text(READING)]);
        let attach = link(READING, 2, true, source, target);
        self.frames.send(Layer::Amqp, (code::ATTACH, attach), &[])?;
        loop {
            let frame = self.answer("the partition")?;
            // A refusal is an attach with no source, and a detach after it
            // that says why, which `answer` fails with.
            if frame.code == code::ATTACH
                && frame.fields.field(0).as_str() == Some(READING)
                && *frame.fields.field(5) != Value::Null
            {
                break;
            }
        }
        self.under = None;
        self.replenish()
    }

    /// The next frame, one the service owes while Xmip asks for `what`.
    fn answer(&mut self, what: &str) -> Result<Frame> {
        self.answer_in(Layer::Amqp, what)
    }

    fn answer_in(&mut self, layer: Layer, what: &str) -> Result<Frame> {
        // A service that says twice it is there, half a minute apart, and
        // nothing else is not answering.
        let mut there = false;
        loop {
            match self.frames.next(layer)? {
                Next::Quiet => return Err(silent()),
                Next::Heartbeat if there => return Err(silent()),
                Next::Heartbeat => {
                    there = true;
                    self.frames.heartbeat()?;
                }
                Next::Frame(frame) => {
                    ended(&frame, what)?;
                    return Ok(frame);
                }
            }
        }
    }

    /// The fields of the next frame, which is to be a `code`.
    fn expect(&mut self, layer: Layer, code: u64, what: &str) -> Result<Value> {
        let frame = self.answer_in(layer, what)?;
        if frame.code != code {
            return Err(protocol_error(format!(
                "the namespace answered {what} with {:#x}, and {code:#x} was due",
                frame.code
            )));
        }
        Ok(frame.fields)
    }
}

/// The fields of an attach: the link `name` under `handle`, receiving where
/// `receives`, what comes on it settled as it is sent.
fn link(name: &str, handle: u32, receives: bool, source: Value, target: Value) -> Vec<Value> {
    let source = if receives {
        source
    } else {
        Value::described(code::SOURCE, vec![Value::text(name)])
    };
    let mut fields = vec![
        Value::text(name),
        Value::Uint(handle),
        Value::Boolean(receives),
        Value::Ubyte(1),
        Value::Ubyte(0),
        source,
        target,
    ];
    if !receives {
        fields.extend([Value::Null, Value::Null, Value::Uint(0)]);
    }
    fields
}

fn number(value: &Value) -> Result<u32> {
    let number = value
        .as_number()
        .ok_or_else(|| protocol_error("an AMQP session with no first transfer"))?;
    fitting(number, "an AMQP transfer number")
}
