//! Where a Receive Location reads its partition from, the connection it
//! reads on, and how a verdict moves the place.
//!
//! A partition is read, never consumed, and Event Hubs keeps no place for
//! its readers, so the place is the transport's own: the offset last
//! accepted or refused for good, which moves only contiguously
//! ([`Contiguous`]). An event whose cycle failed is read again, on a new
//! connection from the place: at least once, never a skip.

use std::sync::{Arc, Mutex};

use transport::contiguous::Contiguous;
use transport::error::Result;
use transport::{Acknowledgement, Verdict};
use xcore::lock::Locked;

use crate::consumer::{Consumer, Read};

/// The place on the partition and the connection past it, shared by a
/// transport and the acknowledgements of what it handed on.
#[derive(Clone, Debug, Default)]
pub(crate) struct Reading {
    /// The offset last accepted, `None` before the first.
    pub(crate) place: Contiguous<Option<String>>,
    /// Held only to take or put the connection, never across a read.
    consumer: Arc<Mutex<Option<Consumer>>>,
}

impl Reading {
    /// Read on from after `offset`, on a new connection.
    pub(crate) fn restore(&self, offset: &str) {
        self.let_go();
        self.place.set(Some(offset.to_string()));
    }

    /// The next event, on the connection kept or on one `open` opens after
    /// the place; nothing where none came. One kept that the service ended
    /// meanwhile — its token at its end, a node of the service gone — is
    /// replaced at once.
    pub(crate) fn next(
        &self,
        open: impl Fn(Option<&str>) -> Result<Consumer>,
    ) -> Result<Option<Read>> {
        let kept = self.consumer.locked().take();
        if let Some(mut consumer) = kept
            && let Ok(read) = consumer.read_next()
        {
            self.keep(consumer);
            return Ok(read);
        }
        let mut consumer = open(self.place.at().as_deref())?;
        let read = consumer.read_next()?;
        self.keep(consumer);
        Ok(read)
    }

    fn keep(&self, consumer: Consumer) {
        *self.consumer.locked() = Some(consumer);
    }

    fn let_go(&self) {
        *self.consumer.locked() = None;
    }

    /// How the event at `offset`, read after the one at `after`, is
    /// acknowledged: accepted, the place moves to it. Refused, the same: a
    /// partition has no place to reject an event into. Failed, the place
    /// stands and the connection, which is past it, is let go.
    #[must_use]
    pub(crate) fn acknowledgement(&self, offset: String) -> Acknowledgement {
        let (reading, after) = (self.clone(), self.place.at());
        Acknowledgement::deferred(move |verdict| {
            if verdict == Verdict::Failed || !reading.place.advance(&after, Some(offset)) {
                reading.let_go();
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
