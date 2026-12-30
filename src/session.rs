//! The far end: enough of Event Hubs to take one Location's events, and
//! what a test or the System Tests put on loopback.
//!
//! Not Event Hubs. One session holds the events sent to every hub it is
//! asked about in memory, by partition, admits every request through the
//! [`Admit`] it is handed — the Shared Access Signature's module behind
//! the gates, where the build links it — and answers a send the way
//! the service does — 201 for an event, the XML error with its subcode,
//! the mechanism's where it refused. It checks no token itself
//! (`azure::signing::refusing`); until 2026-12-04 it verified one with
//! `azure::sas`. A hub here opens with [`PARTITIONS`] partitions as a new
//! hub does; an event sent to the hub rather than to a partition is dealt
//! round them in turn, which is what the service does where no partition
//! key is given. The namespace an event's origin names is the one the
//! request's `Host` reaches (`azure::namespace::origin`). A consumer reads back what was sent
//! over AMQP 1.0 ([`Session::serve_consumer`]).

mod reading;

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use transport::Taken;
use transport::admit::Admit;
use transport::error::Result;

pub use reading::Served;

use crate::ceiling;
use azure::namespace::{self, subcode};
use http::server;
use net::http::{Request, Response};

/// How many partitions a hub opens with.
pub const PARTITIONS: u32 = 4;

/// What the client did, as [`Session::serve_one`] reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// The client sent an event; here is the Stream, its origin the
    /// partition it landed on and the sequence number it was given.
    Sent(Taken),
    /// The client was answered with this error subcode.
    Refused(String),
}

pub struct Session {
    /// What admits each request; every request where it is handed none.
    admit: Option<Arc<dyn Admit>>,
    hubs: BTreeMap<String, Vec<Taken>>,
    next: u64,
    timeout: Option<Duration>,
    /// Whether a consumer that has read what is held is let go, as the
    /// service lets one go whose token is at its end.
    ends: bool,
}

/// What admits each request has nothing to show but that it is there.
impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("admitting", &self.admit.is_some())
            .field("hubs", &self.hubs.len())
            .field("next", &self.next)
            .field("timeout", &self.timeout)
            .field("ends", &self.ends)
            .finish_non_exhaustive()
    }
}

impl Session {
    /// Answer the requests `admit` admits, each by the mechanism its
    /// `Authorization` names; every request where it is handed none.
    #[must_use]
    pub fn new(admit: Option<Arc<dyn Admit>>) -> Self {
        Self {
            admit,
            hubs: BTreeMap::new(),
            next: 1,
            timeout: None,
            ends: false,
        }
    }

    /// Let a consumer go once it has read what is held.
    #[must_use]
    pub const fn ending(mut self) -> Self {
        self.ends = true;
        self
    }

    /// Give up on a client that stops mid-request after `timeout`; wait
    /// as long as the connection does where it is `None`.
    #[must_use]
    pub const fn timing_out_after(mut self, timeout: Option<Duration>) -> Self {
        self.timeout = timeout;
        self
    }

    /// Every event taken so far, in the order they came, each under its
    /// origin.
    #[must_use]
    pub fn events(&self) -> Vec<Taken> {
        let mut all: Vec<Taken> = self.hubs.values().flatten().cloned().collect();
        all.sort_by_key(|event| {
            event
                .origin_uri
                .rsplit('#')
                .next()
                .and_then(|sequence| sequence.parse::<u64>().ok())
        });
        all
    }

    /// Accept one connection on `listener`, answer its one request, and say
    /// what it was.
    ///
    /// # Errors
    /// Where the connection could not be accepted, broke, or sent nothing.
    pub fn serve_one(&mut self, listener: &TcpListener) -> Result<Event> {
        server::serve_one_at_far_end(listener, self.timeout, |request| self.answer(request))
    }

    fn answer(&mut self, request: &Request) -> (Event, Response) {
        if let Some(why) = azure::signing::refusing(self.admit.as_deref(), request) {
            return refused(401, &why);
        }
        let path = request.path.trim_prefix('/');
        let Some(target) = path.strip_suffix("/messages") else {
            return refused(404, "40400: Not a hub's messages");
        };
        if request.method != "POST" {
            return refused(405, "40500: An event is sent, nothing else");
        }
        let Some((hub, partition)) = self.place(target) else {
            return refused(404, "40400: No such partition");
        };
        if request.body.len() > ceiling() {
            return refused(
                413,
                &format!("40000: An event is at most {} bytes", ceiling()),
            );
        }
        let sequence = self.next;
        self.next = self.next.saturating_add(1);
        let origin = format!(
            "{}/partitions/{partition}#{sequence}",
            namespace::origin(request, hub)
        );
        let event = Taken::new(origin, request.body.clone());
        let kept = event.clone();
        // The hub's name is copied once, on its first event.
        match self.hubs.get_mut(hub) {
            Some(events) => events.push(kept),
            None => {
                self.hubs.insert(hub.to_string(), vec![kept]);
            }
        }
        (Event::Sent(event), Response::new(201))
    }

    /// The hub and partition `target` names — the partition the target
    /// chose where it chose one, the next in turn where it did not; none
    /// where it names a partition the hub does not have.
    fn place<'a>(&self, target: &'a str) -> Option<(&'a str, u32)> {
        let Some((hub, partition)) = target.split_once("/partitions/") else {
            let dealt = self
                .next
                .saturating_sub(1)
                .checked_rem(u64::from(PARTITIONS))
                .and_then(|dealt| u32::try_from(dealt).ok());
            return Some((target, dealt.unwrap_or(0)));
        };
        partition
            .parse::<u32>()
            .ok()
            .filter(|partition| *partition < PARTITIONS)
            .map(|partition| (hub, partition))
    }
}

fn refused(status: u16, detail: &str) -> (Event, Response) {
    (
        Event::Refused(subcode(detail)),
        namespace::error(status, detail),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use azure::signing::SAS;
    use std::assert_matches;

    /// `method` on `path` as the stand-in signs it with `key`: the token is
    /// its mechanism's module's to test, the framing this crate's
    /// (ADR-0068).
    fn signed_with(method: &str, path: &str, key: &str) -> Request {
        Request::new(method, path)
            .header(codec::header::HOST, "ns.local")
            .header(
                codec::header::AUTHORIZATION,
                &format!("SharedAccessSignature {key}"),
            )
    }

    fn signed(method: &str, path: &str) -> Request {
        signed_with(method, path, "secret")
    }

    #[test]
    fn a_session_deals_events_round_the_partitions_and_refuses_what_is_not_one() {
        let admit = http::fixture::admitting(SAS[0], "policy", "secret");
        let mut session = Session::new(Some(admit));
        for expected in 0..=PARTITIONS {
            let (event, response) =
                session.answer(&signed("POST", "/telemetry/messages").body(b"e"));
            assert_eq!(response.status, 201);
            let partition = expected % PARTITIONS;
            let sequence = expected + 1;
            assert_eq!(
                event,
                Event::Sent(Taken::new(
                    format!("http://ns.local/telemetry/partitions/{partition}#{sequence}"),
                    b"e".to_vec()
                ))
            );
        }
        let chosen = signed("POST", "/telemetry/partitions/3/messages").body(b"");
        let (event, _) = session.answer(&chosen);
        assert_eq!(
            event,
            Event::Sent(Taken::new(
                "http://ns.local/telemetry/partitions/3#6",
                Vec::new()
            ))
        );
        assert_eq!(session.events().len(), 6);
        assert!(session.events()[5].origin_uri.ends_with("/3#6"));
        let (event, response) = session.answer(&signed("POST", "/telemetry/partitions/9/messages"));
        assert_eq!(
            (event, response.status),
            (Event::Refused("40400".to_string()), 404)
        );
        let (_, response) = session.answer(&signed("POST", "/telemetry/partitions/x/messages"));
        assert_eq!(response.status, 404);
        let (_, response) = session.answer(&signed("GET", "/telemetry/messages"));
        assert_eq!(response.status, 405);
        let (_, response) = session.answer(&signed("POST", "/telemetry"));
        assert_eq!(response.status, 404);
        let over = signed("POST", "/telemetry/messages").body(&vec![0; ceiling() + 1]);
        let (event, response) = session.answer(&over);
        assert_eq!(
            (event, response.status),
            (Event::Refused("40000".to_string()), 413)
        );
        let wrong = signed_with("POST", "/telemetry/messages", "wrong");
        let (event, response) = session.answer(&wrong);
        assert_eq!(response.status, 401);
        assert_matches!(event, Event::Refused(why) if why.contains("policy's secret"));
        let unsigned =
            Request::new("POST", "/telemetry/messages").header(codec::header::HOST, "ns.local");
        let (_, response) = session.answer(&unsigned);
        assert_eq!(response.status, 401, "a request with no token");
        let (event, _) = Session::new(None).answer(&unsigned.body(b"e"));
        assert_matches!(
            event,
            Event::Sent(_),
            "a session handed nothing to admit by takes every request"
        );
    }
}
