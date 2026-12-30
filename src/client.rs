//! Xmip's side: the one call a Send Location makes, a request with a
//! Shared Access Signature over one connection to the namespace, which the
//! Azure crate's `azure::namespace::Namespace` sends and judges.
//!
//! A hub is a path under the namespace — `https://ns.servicebus.windows.
//! net/telemetry` at Azure, `http://127.0.0.1:port/telemetry` for a
//! stand-in — and one event is one `POST …/messages`, or `POST …/
//! partitions/<id>/messages` where the Location chooses the partition
//! rather than letting the hub. The body is the event; the REST API
//! documents `application/atom+xml;type=entry;charset=utf-8` as its
//! content type and takes any bytes under it.
//!
//! Each request is signed by the identity the Location presents, its
//! presenter the Shared Access Signature's module
//! (xmip-core-identity-azure-sas, handed in by the build), through
//! `http::signed`: the token names the hub's URL, its scope, and lives as
//! long as that module says. Until 2026-12-04 the signer was `azure::sas`,
//! both sides. Until 2026-12-10 this client held the namespace's URL, the
//! signer and the connections itself, as azure-service-bus's did.

use transport::error::Result;

use azure::namespace::{Namespace, Service};
use net::http::{Request, Response};

/// The content type the REST API documents for one event.
pub const CONTENT_TYPE: &str = "application/atom+xml;type=entry;charset=utf-8";

/// Event Hubs, as the signatures it carries and the failures it answers
/// name it.
pub const SERVICE: Service = Service {
    technology: "azure-event-hubs",
    name: "Event Hubs",
};

/// The call a Send Location makes to the hubs under its namespace.
#[derive(Debug)]
pub struct Client {
    namespace: Namespace,
}

impl Client {
    /// Send to the hubs under `namespace`, which signs each request and
    /// judges its answer.
    #[must_use]
    pub const fn new(namespace: Namespace) -> Self {
        Self { namespace }
    }

    /// Send `bytes` as one event to `hub`, to `partition` where one is
    /// named and to whichever the hub chooses where none is.
    ///
    /// # Errors
    /// Where the identity's presenter refused, or the namespace refused or
    /// could not be reached.
    pub fn send(&self, hub: &str, partition: Option<&str>, bytes: &[u8]) -> Result<()> {
        let path = match partition {
            Some(partition) => format!("/{hub}/partitions/{partition}/messages"),
            None => format!("/{hub}/messages"),
        };
        let request = Request::new("POST", path)
            .header(codec::header::CONTENT_TYPE, CONTENT_TYPE)
            .body(bytes);
        self.namespace.call(hub, request).map(|_: Response| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::session::{Event, Session};
    use azure::signing::SAS;
    use http::endpoint::Connections;
    use std::sync::Arc;
    use std::time::Duration;
    use transport::secured::Kept;
    use transport::{Presenting, Taken, socket};

    /// The policy's key the Location's secret holds, presented by the
    /// capability's stand-in, never the mechanism's module (ADR-0068).
    fn presenting() -> (Presenting, String) {
        let key = Kept::drawn();
        let kept = Arc::new(Kept::default());
        kept.set("partner-x.hubs", xcore::SecretKind::Password, &key);
        (kept.presenting_in("partner-x.hubs", SAS), key)
    }

    #[test]
    fn an_event_reaches_a_session_at_the_hub_or_at_one_of_its_partitions() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let (presenting, key) = presenting();
        let admit = http::fixture::admitting(SAS[0], "policy", &key);
        let session = Session::new(Some(admit)).timing_out_after(Some(Duration::from_secs(2)));
        let far_end = http::fixture::serving(session, listener, 3, Session::serve_one);
        let endpoint = format!("http://{address}/");
        let namespace = Namespace::new(
            SERVICE,
            &endpoint,
            "policy",
            Some(presenting),
            (&Connections::new(), Some(Duration::from_secs(2))),
        )
        .expect("endpoint");
        let client = Client::new(namespace);
        client.send("telemetry", None, b"UNA:+.? '").expect("sent");
        client
            .send("telemetry", Some("3"), &[0, 0xff, b'\n'])
            .expect("sent");
        let refused = client
            .send("telemetry", Some("32"), b"x")
            .expect_err("no such partition");
        assert!(refused.message.contains("404"), "{refused}");
        assert!(!refused.retryable);
        let (session, events) = far_end.join().expect("thread");
        assert_eq!(session.events().len(), 2);
        let base = format!("http://{address}/telemetry/partitions");
        assert_eq!(
            events[0],
            Event::Sent(Taken::new(format!("{base}/0#1"), b"UNA:+.? '".to_vec()))
        );
        assert_eq!(
            events[1],
            Event::Sent(Taken::new(format!("{base}/3#2"), vec![0, 0xff, b'\n']))
        );
        assert_eq!(events[2], Event::Refused("40400".to_string()));
    }

    #[test]
    fn a_missing_endpoint_is_retryable() {
        let namespace = Namespace::new(
            SERVICE,
            "http://127.0.0.1:1",
            "p",
            None,
            (&Connections::new(), None),
        )
        .expect("ok");
        let nobody = Client::new(namespace);
        assert!(nobody.send("h", None, b"x").expect_err("nobody").retryable);
    }
}
