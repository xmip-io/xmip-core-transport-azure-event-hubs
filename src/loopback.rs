//! Both ends of the `azure-event-hubs` technology on one machine: its
//! loopback, the far end that takes one event, and the near end that sends it.

use std::net::TcpListener;

use net::Endpoint;
use transport::error::{Result, protocol_error};
use transport::listening::Listening;
use transport::loopback::{FarEnd, LOOPBACK_TIMEOUT, Loopback};
use transport::{ArrivalIdentity, Configured, Transport, socket};

use crate::{Event, EventHubsTransport, LOOPBACK_HUB, ceiling};

impl EventHubsTransport {
    /// Both ends on this machine: an ephemeral local port, one policy, no
    /// identity and nothing to admit by, the loopback timeout.
    #[must_use]
    pub fn loopback() -> Self {
        Self::new("http://127.0.0.1:0", LOOPBACK_HUB)
            .with_policy(azure::key_name::ROOT_POLICY)
            .timing_out_after(LOOPBACK_TIMEOUT)
    }
}

impl Loopback for EventHubsTransport {
    fn arrival_identity(&self) -> ArrivalIdentity {
        ArrivalIdentity::Unnamed(
            "an event names no sender: its properties are the sender's own words",
        )
    }

    fn ceiling(&self) -> Option<usize> {
        Some(ceiling())
    }

    fn far_end(&self) -> Result<Box<dyn FarEnd>> {
        let mut session = self.session();
        Ok(Box::new(Listening::new(
            move |listener: &TcpListener| match session.serve_one(listener)? {
                Event::Sent(arrived) => Ok(arrived),
                Event::Refused(code) => Err(protocol_error(format!("the session refused: {code}"))),
            },
            socket::bind_tcp(&Endpoint::parse(&self.endpoint)?.address())?,
        )))
    }

    /// Send the payload as one event, from a fresh near end signing as
    /// this transport does, at the namespace on `address`.
    fn send_to(&self, address: &str, payload: &[u8]) -> Result<()> {
        let near = Self {
            endpoint: format!("http://{address}"),
            ..self.clone()
        };
        near.send("", payload)
    }
}
