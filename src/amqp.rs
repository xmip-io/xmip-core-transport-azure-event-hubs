//! AMQP 1.0 (OASIS, 2012) as far as a consumer of an Event Hub speaks it,
//! and the hub that answers one: the values and frames both write and read,
//! the sections of a message, and one connection over them.
//!
//! ```text
//! value.rs       the type system: a value written and read (part 1)
//! frame.rs       frames, the protocol headers, a connection of them (part 2)
//! message.rs     a message's sections (part 3)
//! ```

pub mod frame;
pub mod message;
pub mod value;
