//! AMQP 1.0's type system (part 1): a value written with its constructor,
//! and read back however its sender encoded it.
//!
//! A value's bytes are the far side's, so each size and count is held to
//! the bytes there are before anything is made of it, and a value nests
//! [`DEEPEST`] deep at most.

use transport::error::{Result, protocol_error};

/// How deep a value may nest: a filter in a source in an attach is five.
const DEEPEST: usize = 16;

/// One AMQP value. A primitive Xmip gives no meaning to — a float, a
/// decimal, a UUID — keeps its constructor and its bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Null,
    Boolean(bool),
    Ubyte(u8),
    Ushort(u16),
    Uint(u32),
    Ulong(u64),
    Int(i32),
    Long(i64),
    Timestamp(i64),
    Binary(Vec<u8>),
    Text(String),
    Symbol(String),
    List(Vec<Self>),
    Map(Vec<(Self, Self)>),
    Array(Vec<Self>),
    Described(Box<Self>, Box<Self>),
    Other(u8, Vec<u8>),
}

impl Value {
    /// A symbol: a name of the protocol's.
    #[must_use]
    pub fn symbol(name: &str) -> Self {
        Self::Symbol(name.to_string())
    }

    /// Text.
    #[must_use]
    pub fn text(text: &str) -> Self {
        Self::Text(text.to_string())
    }

    /// `fields` described by `descriptor`: a performative, a terminus, a
    /// section.
    #[must_use]
    pub fn described(descriptor: u64, fields: Vec<Self>) -> Self {
        Self::Described(
            Box::new(Self::Ulong(descriptor)),
            Box::new(Self::List(fields)),
        )
    }

    /// The text or symbol it is.
    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Text(text) | Self::Symbol(text) => Some(text),
            _ => None,
        }
    }

    /// The whole number it is, where that is none below zero.
    #[must_use]
    pub fn as_number(&self) -> Option<u64> {
        match *self {
            Self::Ubyte(number) => Some(number.into()),
            Self::Ushort(number) => Some(number.into()),
            Self::Uint(number) => Some(number.into()),
            Self::Ulong(number) => Some(number),
            Self::Int(number) => number.try_into().ok(),
            Self::Long(number) => number.try_into().ok(),
            _ => None,
        }
    }

    /// The numeric descriptor it is described by, and what it describes.
    #[must_use]
    pub fn as_described(&self) -> Option<(u64, &Self)> {
        match self {
            Self::Described(descriptor, value) => match **descriptor {
                Self::Ulong(code) => Some((code, value)),
                _ => None,
            },
            _ => None,
        }
    }

    /// The field at `index` of the list it is: null where the sender left
    /// it out, as a list's trailing fields may be (part 1, section 1.4).
    #[must_use]
    pub fn field(&self, index: usize) -> &Self {
        match self {
            Self::List(fields) => fields.get(index).unwrap_or(&Self::Null),
            _ => &Self::Null,
        }
    }

    /// The value the map it is holds under `key`, text or symbol.
    #[must_use]
    pub fn entry(&self, key: &str) -> Option<&Self> {
        match self {
            Self::Map(entries) => entries
                .iter()
                .find(|(name, _)| name.as_str() == Some(key))
                .map(|(_, value)| value),
            _ => None,
        }
    }

    /// It written at the end of `out`, each number in its full width.
    ///
    /// # Errors
    /// Where a text or a list is longer than AMQP says a length in.
    pub fn write(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Null => out.push(0x40),
            Self::Boolean(true) => out.push(0x41),
            Self::Boolean(false) => out.push(0x42),
            Self::Ubyte(number) => fixed(out, 0x50, &number.to_be_bytes()),
            Self::Ushort(number) => fixed(out, 0x60, &number.to_be_bytes()),
            Self::Uint(number) => fixed(out, 0x70, &number.to_be_bytes()),
            Self::Ulong(number) => match u8::try_from(*number) {
                Ok(small) => fixed(out, 0x53, &[small]),
                Err(_) => fixed(out, 0x80, &number.to_be_bytes()),
            },
            Self::Int(number) => fixed(out, 0x71, &number.to_be_bytes()),
            Self::Long(number) => fixed(out, 0x81, &number.to_be_bytes()),
            Self::Timestamp(number) => fixed(out, 0x83, &number.to_be_bytes()),
            Self::Binary(bytes) => variable(out, 0xb0, bytes)?,
            Self::Text(text) => variable(out, 0xb1, text.as_bytes())?,
            Self::Symbol(name) => variable(out, 0xb3, name.as_bytes())?,
            Self::List(items) => compound(out, 0xd0, items.len(), items.iter())?,
            Self::Map(entries) => {
                let count = entries.len().saturating_mul(2);
                let each = entries.iter().flat_map(|(key, value)| [key, value]);
                compound(out, 0xd1, count, each)?;
            }
            Self::Array(items) => array(out, items)?,
            Self::Described(descriptor, value) => {
                out.push(0x00);
                descriptor.write(out)?;
                value.write(out)?;
            }
            Self::Other(code, bytes) => fixed(out, *code, bytes),
        }
        Ok(())
    }

    /// The value `reader` holds next.
    ///
    /// # Errors
    /// Where its bytes end before it does, or are no AMQP value.
    pub fn read(reader: &mut Reader<'_>) -> Result<Self> {
        read_at(reader, 0)
    }
}

fn fixed(out: &mut Vec<u8>, code: u8, bytes: &[u8]) {
    out.push(code);
    out.extend_from_slice(bytes);
}

fn length(length: usize) -> Result<[u8; 4]> {
    let length: u32 = transport::error::fitting(length, "an AMQP value of over 4 GiB")?;
    Ok(length.to_be_bytes())
}

fn variable(out: &mut Vec<u8>, code: u8, bytes: &[u8]) -> Result<()> {
    out.push(code);
    out.extend_from_slice(&length(bytes.len())?);
    out.extend_from_slice(bytes);
    Ok(())
}

fn compound<'a>(
    out: &mut Vec<u8>,
    code: u8,
    count: usize,
    items: impl Iterator<Item = &'a Value>,
) -> Result<()> {
    let mut inside = length(count)?.to_vec();
    for item in items {
        item.write(&mut inside)?;
    }
    variable(out, code, &inside)
}

/// `items` as an array: the constructor they share once, then the bytes of
/// each.
fn array(out: &mut Vec<u8>, items: &[Value]) -> Result<()> {
    let mut inside = length(items.len())?.to_vec();
    let mut shared = None;
    for item in items {
        let mut written = Vec::new();
        item.write(&mut written)?;
        let (code, bytes) = written
            .split_first()
            .ok_or_else(|| protocol_error("an AMQP value with no constructor"))?;
        if *shared.get_or_insert(*code) != *code {
            return Err(protocol_error("an AMQP array of more than one type"));
        }
        if inside.len() == 4 {
            inside.push(*code);
        }
        inside.extend_from_slice(bytes);
    }
    if items.is_empty() {
        inside.push(0x40);
    }
    variable(out, 0xf0, &inside)
}

/// Bytes read from their start, each read held to what is left.
#[derive(Clone, Debug)]
pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    /// `bytes`, read from the first.
    #[must_use]
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    /// What is not read yet.
    #[must_use]
    pub const fn rest(&self) -> &'a [u8] {
        self.0
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let (taken, rest) = self
            .0
            .split_at_checked(count)
            .ok_or_else(|| protocol_error("an AMQP value cut short"))?;
        self.0 = rest;
        Ok(taken)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut array = [0; N];
        array.copy_from_slice(self.take(N)?);
        Ok(array)
    }

    fn byte(&mut self) -> Result<u8> {
        self.array::<1>().map(|[byte]| byte)
    }

    /// A length or count, one byte where `short`, four where not.
    fn size(&mut self, short: bool) -> Result<usize> {
        if short {
            return self.byte().map(usize::from);
        }
        let size = u32::from_be_bytes(self.array()?);
        transport::error::fitting(size, "an AMQP length this machine does not hold")
    }
}

fn read_at(reader: &mut Reader<'_>, depth: usize) -> Result<Value> {
    let code = reader.byte()?;
    if code == 0x00 {
        let depth = deeper(depth)?;
        let descriptor = read_at(reader, depth)?;
        let value = read_at(reader, depth)?;
        return Ok(Value::Described(Box::new(descriptor), Box::new(value)));
    }
    read_as(reader, code, depth)
}

fn deeper(depth: usize) -> Result<usize> {
    depth
        .checked_add(1)
        .filter(|depth| *depth <= DEEPEST)
        .ok_or_else(|| protocol_error(format!("an AMQP value nested over {DEEPEST} deep")))
}

/// The value the constructor `code` begins, its bytes next.
fn read_as(reader: &mut Reader<'_>, code: u8, depth: usize) -> Result<Value> {
    Ok(match code {
        0x40 => Value::Null,
        0x41 => Value::Boolean(true),
        0x42 => Value::Boolean(false),
        0x56 => Value::Boolean(reader.byte()? != 0),
        0x50 => Value::Ubyte(reader.byte()?),
        0x60 => Value::Ushort(u16::from_be_bytes(reader.array()?)),
        0x43 => Value::Uint(0),
        0x52 => Value::Uint(reader.byte()?.into()),
        0x70 => Value::Uint(u32::from_be_bytes(reader.array()?)),
        0x44 => Value::Ulong(0),
        0x53 => Value::Ulong(reader.byte()?.into()),
        0x80 => Value::Ulong(u64::from_be_bytes(reader.array()?)),
        0x54 => Value::Int(i8::from_be_bytes(reader.array()?).into()),
        0x71 => Value::Int(i32::from_be_bytes(reader.array()?)),
        0x55 => Value::Long(i8::from_be_bytes(reader.array()?).into()),
        0x81 => Value::Long(i64::from_be_bytes(reader.array()?)),
        0x83 => Value::Timestamp(i64::from_be_bytes(reader.array()?)),
        0xa0 | 0xb0 => Value::Binary(sized(reader, code == 0xa0)?.to_vec()),
        0xa1 | 0xb1 => Value::Text(utf8(sized(reader, code == 0xa1)?)?),
        0xa3 | 0xb3 => Value::Symbol(utf8(sized(reader, code == 0xa3)?)?),
        0x45 => Value::List(Vec::new()),
        0xc0 | 0xd0 => Value::List(items(reader, code == 0xc0, deeper(depth)?)?),
        0xc1 | 0xd1 => {
            let mut items = items(reader, code == 0xc1, deeper(depth)?)?.into_iter();
            let mut entries = Vec::with_capacity(items.len() / 2);
            while let Some(key) = items.next() {
                let value = items
                    .next()
                    .ok_or_else(|| protocol_error("an AMQP map with a key and no value"))?;
                entries.push((key, value));
            }
            Value::Map(entries)
        }
        0xe0 | 0xf0 => Value::Array(elements(reader, code == 0xe0, deeper(depth)?)?),
        // What no meaning is given to, by the width its constructor says
        // (part 1, section 1.2).
        0x51 => Value::Other(code, reader.take(1)?.to_vec()),
        0x61 => Value::Other(code, reader.take(2)?.to_vec()),
        0x72..=0x74 => Value::Other(code, reader.take(4)?.to_vec()),
        0x82 | 0x84 => Value::Other(code, reader.take(8)?.to_vec()),
        0x94 | 0x98 => Value::Other(code, reader.take(16)?.to_vec()),
        _ => {
            return Err(protocol_error(format!(
                "{code:#04x} is no AMQP value's constructor"
            )));
        }
    })
}

fn sized<'a>(reader: &mut Reader<'a>, short: bool) -> Result<&'a [u8]> {
    let size = reader.size(short)?;
    reader.take(size)
}

fn utf8(bytes: &[u8]) -> Result<String> {
    str::from_utf8(bytes)
        .map(str::to_string)
        .map_err(|why| protocol_error(format!("an AMQP text that is not UTF-8: {why}")))
}

/// What a list or a map holds: each at least a byte, so no more of them
/// than there are bytes.
fn items(reader: &mut Reader<'_>, short: bool, depth: usize) -> Result<Vec<Value>> {
    let (count, mut inside) = counted(reader, short)?;
    let mut items = Vec::new();
    for _ in 0..count {
        items.push(read_at(&mut inside, depth)?);
    }
    Ok(items)
}

/// What an array holds, one constructor before them all. An element may
/// have no bytes of its own, so their count is held to the array's.
fn elements(reader: &mut Reader<'_>, short: bool, depth: usize) -> Result<Vec<Value>> {
    let (count, mut inside) = counted(reader, short)?;
    let code = inside.byte()?;
    if code == 0x00 {
        return Err(protocol_error("an AMQP array of described values"));
    }
    let mut elements = Vec::new();
    for _ in 0..count {
        elements.push(read_as(&mut inside, code, depth)?);
    }
    Ok(elements)
}

fn counted<'a>(reader: &mut Reader<'a>, short: bool) -> Result<(usize, Reader<'a>)> {
    let mut inside = Reader::new(sized(reader, short)?);
    let count = inside.size(short)?;
    if count > inside.rest().len() {
        return Err(protocol_error(format!(
            "an AMQP value said to hold {count} in {} bytes",
            inside.rest().len()
        )));
    }
    Ok((count, inside))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(bytes: &[u8]) -> Result<Value> {
        Value::read(&mut Reader::new(bytes))
    }

    #[test]
    fn what_is_written_reads_back() {
        let value = Value::described(
            0x28,
            vec![
                Value::Null,
                Value::Boolean(true),
                Value::Ubyte(1),
                Value::Ushort(2),
                Value::Uint(3),
                Value::Ulong(1 << 40),
                Value::Int(-4),
                Value::Long(-5),
                Value::Timestamp(6),
                Value::Binary(vec![0, 0xff]),
                Value::text("r\u{e4}k"),
                Value::Map(vec![(Value::symbol("k"), Value::Ulong(7))]),
                Value::Other(0x98, vec![9; 16]),
                Value::Array(vec![Value::symbol("a"), Value::symbol("bc")]),
                Value::Array(Vec::new()),
            ],
        );
        let mut bytes = Vec::new();
        value.write(&mut bytes).expect("written");
        assert_eq!(read(&bytes).expect("read"), value);
        let (code, fields) = value.as_described().expect("described");
        assert_eq!((code, fields.field(4).as_number()), (0x28, Some(3)));
        assert_eq!(fields.field(11).entry("k"), Some(&Value::Ulong(7)));
        assert_eq!(fields.field(99), &Value::Null);
    }

    #[test]
    fn the_compact_encodings_read_as_the_wide_ones() {
        for (bytes, value) in [
            (&[0x43][..], Value::Uint(0)),
            (&[0x52, 9], Value::Uint(9)),
            (&[0x44], Value::Ulong(0)),
            (&[0x54, 0xff], Value::Int(-1)),
            (&[0x55, 0xfe], Value::Long(-2)),
            (&[0x56, 1], Value::Boolean(true)),
            (&[0x45], Value::List(Vec::new())),
            (&[0xc0, 2, 1, 0x40], Value::List(vec![Value::Null])),
            (
                &[0xe0, 7, 2, 0xa3, 1, b'a', 2, b'b', b'c'],
                Value::Array(vec![Value::symbol("a"), Value::symbol("bc")]),
            ),
        ] {
            assert_eq!(read(bytes).expect("read"), value, "{bytes:?}");
        }
    }

    #[test]
    fn a_value_that_lies_about_itself_is_refused() {
        for (bytes, why) in [
            (&[][..], "cut short"),
            (&[0xb0, 0xff, 0xff, 0xff, 0xff, 1], "cut short"),
            (&[0xa1, 1, 0xff], "not UTF-8"),
            (&[0xc1, 2, 1, 0x40], "no value"),
            (&[0x3f], "constructor"),
            // Four thousand million nulls, which have no bytes, in five.
            (
                &[0xf0, 0, 0, 0, 5, 0xff, 0xff, 0xff, 0xff, 0x40],
                "said to hold",
            ),
            (&[0x00].repeat(40)[..], "deep"),
        ] {
            let refused = read(bytes).expect_err("a lie");
            assert!(refused.message.contains(why), "{bytes:?}: {refused}");
        }
    }
}
