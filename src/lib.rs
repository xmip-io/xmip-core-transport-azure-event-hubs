#![forbid(unsafe_code)]
#![cfg_attr(
    not(test),
    warn(
        clippy::arithmetic_side_effects,
        clippy::indexing_slicing,
        reason = "reads bytes a Party sent: a length or offset that does not fit is refused, \
                  never a panic; a test indexes what it checked, and its panic is its failure"
    )
)]

//! Streams that travel as events into an Event Hub. One event is one
//! Stream, the partition it landed on and its sequence number kept beside
//! it.
//!
//! Event Hubs is the event log of every organization that lives in Azure:
//! a hub, partitions under it, consumers reading each partition from an
//! offset. Its REST API is one call: send an event to the hub, or to one
//! of its partitions. A Send Location sends a Stream as one event, with a
//! Shared Access Signature over plain HTTP/1.1 on a socket — `https://`
//! with the `tls` feature, which is the http technology's TLS (ADR-0033).
//!
//! **Reading is AMQP 1.0** and nothing else, so a Receive Location reads one
//! partition over a connection of its own ([`consumer::Consumer`]), let in by
//! the same signature: one event a receive, in order, from after the place
//! last accepted, which the runtime keeps with the Message
//! ([`Transport::checkpoint_scope`]). A partition is never consumed, so
//! nothing is acknowledged to the service.
//!
//! ```text
//! client.rs    Xmip's side: send to the hub or to a partition
//! consumer.rs  Xmip's side: a partition read over AMQP 1.0
//! reading.rs   the place on it, and how a verdict moves it
//! amqp.rs      AMQP 1.0: values, frames, messages
//! session.rs   the far end a test or the System Tests run on loopback
//! ```
//!
//! HTTP itself comes from the http technology; the namespace each event
//! goes to, signed for its hub and its answer judged
//! (`azure::namespace::Namespace`), from the Azure crate (ADR-0044).
//! Until 2026-09-14 the judgment came from the azure-service-bus
//! technology, a sideways import the record forbids, and from the http
//! technology until the owner's ruling of 2026-09-22: what Azure speaks is
//! the Azure crate's to share. Until 2026-12-10 the client held the
//! namespace's URL, signer and connections itself.
//!
//! The Shared Access Signature is the identity's presenter's: the Location
//! presents an identity, the build hands in the mechanism's module
//! (xmip-core-authenticate-azure-sas), and the client signs through
//! `http::signed`. The far end admits through what it is handed
//! ([`EventHubsTransport::admitting`]), the same module behind the gates.
//! Until 2026-12-04 the signer was `azure::sas`, both sides.
//!
//! An event is bytes — the body as it is, one mebibyte at most on the
//! Standard tier: [`ceiling`]. Nothing is refused for its content, an
//! empty body included.
//!
//! A hub is not an artifact anyone claims, so [`Transport::claims`]
//! answers `None`. The origin URI is the partition's URL with the sequence
//! number as its fragment, sent or read. A send target is a hub name under this
//! transport's namespace, `hub/partitions/<id>` for one of its partitions,
//! or empty for this transport's own hub and partition.
//!
//! The transport is its own far end (ADR-0051): [`Loopback`] stands the
//! session up at the endpoint's authority and takes the one send.
//!
//! **Built with its `declaration` feature alone** the crate is
//! [`declaration`].

#[cfg(feature = "default")]
pub mod amqp;
#[cfg(feature = "default")]
pub mod client;
#[cfg(feature = "default")]
mod configured;
#[cfg(feature = "default")]
pub mod consumer;
#[cfg(feature = "declaration")]
pub mod declaration;
#[cfg(feature = "default")]
mod loopback;
#[cfg(feature = "default")]
mod reading;
#[cfg(feature = "default")]
pub mod session;

#[cfg(feature = "default")]
use std::sync::Arc;
#[cfg(feature = "default")]
use std::time::Duration;

#[cfg(feature = "default")]
use azure::namespace::Namespace;
#[cfg(feature = "default")]
pub use client::{CONTENT_TYPE, Client};
#[cfg(feature = "default")]
use consumer::{Consumer, Partition, placed};
#[cfg(feature = "default")]
use http::endpoint::Connections;
#[cfg(feature = "default")]
use net::ceiling;
#[cfg(feature = "default")]
use reading::Reading;
#[cfg(feature = "default")]
pub use session::{Event, PARTITIONS, Served, Session};
#[cfg(feature = "default")]
use transport::admit::Admit;
#[cfg(feature = "default")]
use transport::error::{Result, TransportError};
#[cfg(feature = "default")]
use transport::{Arrived, Directions, Headers, Transport};

/// The largest event a Standard namespace carries: one mebibyte.
#[cfg(feature = "default")]
#[must_use]
pub const fn ceiling() -> usize {
    1024 * 1024
}

/// What the loopback pair agrees on: one hub, under the policy a namespace
/// is made with (`azure::key_name::ROOT_POLICY`), the request unsigned as
/// the pair is handed no identity.
#[cfg(feature = "default")]
const LOOPBACK_HUB: &str = "telemetry";

#[cfg(feature = "default")]
#[derive(Clone)]
pub struct EventHubsTransport {
    endpoint: String,
    hub: String,
    partition: Option<String>,
    /// The consumer group a Receive Location reads its partition in.
    consumer_group: String,
    policy: String,
    timeout: Option<Duration>,
    /// The connections kept to the service, shared by every client this
    /// makes.
    connections: Connections,
    /// Where a Receive Location has read its partition to, and the
    /// connection it reads on, shared by every clone.
    reading: Reading,
    /// The identity a Location presents, the key of the shared access
    /// policy `policy` names, which its presenter makes a Shared Access
    /// Signature with, read at each request (ADR-0019, amendment
    /// 2026-10-29; ADR-0015, amendment 2026-11-25); unsigned where it
    /// names none.
    presenting: Option<transport::Presenting>,
    /// What the far end admits a request by; every request where it is
    /// handed none.
    admit: Option<Arc<dyn Admit>>,
}

/// What admits each request has nothing to show but that it is there.
#[cfg(feature = "default")]
impl std::fmt::Debug for EventHubsTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EventHubsTransport")
            .field("endpoint", &self.endpoint)
            .field("hub", &self.hub)
            .field("partition", &self.partition)
            .field("consumer_group", &self.consumer_group)
            .field("policy", &self.policy)
            .field("timeout", &self.timeout)
            .field("connections", &self.connections)
            .field("reading", &self.reading)
            .field("presenting", &self.presenting)
            .field("admitting", &self.admit.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "default")]
impl EventHubsTransport {
    /// Speak to the namespace at `endpoint` — `https://<ns>.servicebus.
    /// windows.net` at Azure, `http://host:port` for a stand-in —
    /// about `hub`.
    #[must_use]
    pub fn new(endpoint: impl Into<String>, hub: &str) -> Self {
        Self {
            endpoint: endpoint.into(),
            hub: hub.to_string(),
            partition: None,
            consumer_group: declaration::CONSUMER_GROUP.to_string(),
            policy: String::new(),
            timeout: None,
            connections: Connections::new(),
            reading: Reading::default(),
            presenting: None,
            admit: None,
        }
    }

    /// Sign as this shared access policy, its key the identity's.
    #[must_use]
    pub fn with_policy(mut self, policy: &str) -> Self {
        self.policy = policy.to_string();
        self
    }

    /// Admit each request the far end takes by `admit`, the mechanism's
    /// module behind the gates where the build links it.
    #[must_use]
    pub fn admitting(mut self, admit: Arc<dyn Admit>) -> Self {
        self.admit = Some(admit);
        self
    }

    /// Send to this partition of the hub rather than letting the hub
    /// choose, and read it.
    #[must_use]
    pub fn on_partition(mut self, partition: &str) -> Self {
        self.partition = Some(partition.to_string());
        self
    }

    /// Read the partition in this consumer group.
    #[must_use]
    pub fn in_group(mut self, consumer_group: &str) -> Self {
        self.consumer_group = consumer_group.to_string();
        self
    }

    /// The partition a Receive Location reads.
    ///
    /// # Errors
    /// Permanent, where none is named: a receive reads one, and one left
    /// out would leave the events on every other unread and unsaid.
    fn read_from(&self) -> Result<Partition> {
        let id = self.partition.clone().ok_or_else(|| {
            TransportError::permanent(
                "a Receive Location reads one partition of its hub, which its \"partition\" \
                 setting names, and none is named",
            )
        })?;
        Ok(Partition {
            hub: self.hub.clone(),
            group: self.consumer_group.clone(),
            id,
        })
    }

    /// The client this transport speaks through, each request signed by
    /// the identity the Location presents; unsigned where it names none.
    ///
    /// # Errors
    /// Where the endpoint is not an HTTP URL.
    pub fn client(&self) -> Result<Client> {
        let presenting = self.presenting.clone();
        let namespace = Namespace::new(client::SERVICE, &self.endpoint, &self.policy, presenting)?
            .sharing(self.connections.clone());
        Ok(Client::new(match self.timeout {
            Some(timeout) => namespace.timing_out_after(timeout),
            None => namespace,
        }))
    }

    /// A far end that admits by what this transport is handed, for a test
    /// or the System Tests to run on loopback.
    #[must_use]
    pub fn session(&self) -> Session {
        let session = Session::new(self.admit.clone());
        match self.timeout {
            Some(timeout) => session.timing_out_after(timeout),
            None => session,
        }
    }

    /// The hub and partition a target names — `hub`, `hub/partitions/3` —
    /// or this transport's own where it names none.
    fn resolve<'a>(&'a self, target: &'a str) -> (&'a str, Option<&'a str>) {
        let Some(target) = transport::destination::named(target) else {
            return (&self.hub, self.partition.as_deref());
        };
        match target.split_once("/partitions/") {
            Some((hub, partition)) => (hub, Some(partition)),
            None => (target, None),
        }
    }
}

#[cfg(feature = "default")]
impl Transport for EventHubsTransport {
    fn name(&self) -> &'static str {
        "azure-event-hubs"
    }

    fn directions(&self) -> Directions {
        Directions::BOTH
    }

    fn checkpoint_scope(&self) -> Option<Vec<String>> {
        Some(vec![
            "event-hubs".to_string(),
            self.endpoint.clone(),
            self.hub.clone(),
            self.consumer_group.clone(),
            self.partition.clone()?,
        ])
    }

    fn restore_position(&self, position: &str) -> Result<()> {
        self.reading.restore(placed(position)?);
        Ok(())
    }

    fn arrivals(&self) -> transport::Arrivals {
        transport::Arrivals::Ordered("a place on a partition moves only contiguously")
    }

    fn waiting(&self) -> transport::Waiting {
        transport::Waiting::Waits("the connection waits for the partition's next event")
    }

    /// The next event after the last one accepted, the oldest held where
    /// none has been, whole. A partition is never consumed: what a verdict
    /// moves is this transport's own place — on
    /// [`transport::Verdict::Accepted`] to the event; on `Refused` the
    /// same, as a partition has no place to reject an event into; on
    /// `Failed` nowhere, so the next receive reads the event again.
    fn receive_up_to(&self, _most: usize) -> Result<Vec<Arrived>> {
        let partition = self.read_from()?;
        let read = self.reading.next(|after| {
            let identity = (self.policy.as_str(), self.presenting.clone());
            Consumer::open(&self.endpoint, identity, &partition, after, self.timeout)
        })?;
        let Some(read) = read else {
            return Ok(Vec::new());
        };
        let sequence = read.sequence.to_string();
        let url = self.endpoint.trim_end_matches('/');
        let (hub, id) = (&partition.hub, &partition.id);
        let origin = format!("{url}/{hub}/partitions/{id}#{sequence}");
        let acknowledgement = self.reading.acknowledgement(read.offset.clone());
        Ok(vec![
            Arrived::whole(origin, read.body, acknowledgement)
                .with_position(read.offset)
                .with_record(&["event-hubs", url, hub, id, &sequence])
                .detected()
                .with_headers(Headers::of("azure-event-hubs").text(read.said)),
        ])
    }

    fn sending(&self) -> transport::Sending {
        transport::Sending::Gathered("one Event Hubs event carries the whole body")
    }

    fn taking(&self) -> transport::Taking {
        transport::Taking::Whole(
            "an event is put together from its frames before it is handed over",
        )
    }

    fn send_from(&self, target: &str, outgoing: transport::Outgoing<'_>) -> Result<()> {
        ceiling::within(outgoing.len(), ceiling(), "one Event Hubs event carries")?;
        let bytes: &[u8] = &outgoing.gather()?;
        let (hub, partition) = self.resolve(target);
        self.client()?.send(hub, partition, bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use azure::signing::SAS;
    use std::assert_matches;
    use transport::Configured;
    use transport::Taken;
    use transport::loopback::Loopback;
    use transport::secured::Kept;
    use transport::socket;
    use xcore::settings::Applies;

    fn node(endpoint: &str) -> EventHubsTransport {
        EventHubsTransport::new(endpoint, "telemetry")
            .with_policy("policy")
            .timing_out_after(Duration::from_secs(2))
    }

    /// The policy's key `key`, presented by the capability's stand-in:
    /// what signs is its mechanism's module's (ADR-0068).
    fn presenting(key: &str) -> transport::Presenting {
        let kept = Arc::new(Kept::default());
        kept.set("partner-x.hubs", xcore::SecretKind::Password, key);
        kept.presenting_in("partner-x.hubs", SAS)
    }

    /// The far end's stand-in, admitting what is signed with `key`.
    fn admitting(key: &str) -> Arc<dyn Admit> {
        http::fixture::admitting(SAS[0], "policy", key)
    }

    #[test]
    fn a_send_location_sends_to_its_hub_and_a_target_naming_another_wins() {
        use xcore::settings::given;
        let location = "azure-event-hubs://trade.servicebus.windows.net";
        let given = [given("hub", "telemetry"), given("partition", "2")];
        let sent = EventHubsTransport::open(location, Applies::Send, &given).expect("built");
        let own = sent.resolve(EventHubsTransport::own_target(location));
        assert_eq!(own, ("telemetry", Some("2")));
        assert_eq!(sent.resolve("alarms"), ("alarms", None));
    }

    #[test]
    fn event_hubs_declares_its_settings_and_reads_through_them() {
        use xcore::settings::given;
        EventHubsTransport::SETTINGS.assert_sound();
        let namespace = "https://trade.servicebus.windows.net";
        let given = [
            given("hub", "telemetry"),
            given("partition", "2"),
            given("timeout", "5s"),
        ];
        let sent = EventHubsTransport::open(namespace, Applies::Send, &given).expect("built");
        assert_eq!(
            (sent.endpoint.as_str(), sent.hub.as_str()),
            (namespace, "telemetry")
        );
        assert_eq!(sent.partition.as_deref(), Some("2"));
        assert_eq!(sent.timeout, Some(Duration::from_secs(5)));
        assert_matches!(sent.presenting, None, "the key is the Location's secret");
        let Err(refused) = EventHubsTransport::open(namespace, Applies::Send, &given[1..]) else {
            panic!("the hub is required");
        };
        assert!(refused.message.contains("\"hub\""), "{refused}");
    }

    #[test]
    fn what_is_sent_lands_on_the_hub_or_the_partition_the_target_names() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let near = node(&format!("http://{address}"))
            .admitting(admitting("secret"))
            .presenting(presenting("secret"))
            .expect("presents")
            .on_partition("2");
        let far_end = http::fixture::serving(near.session(), listener, 3, Session::serve_one);
        near.send("", b"UNA:+.? '").expect("its own partition");
        near.send("telemetry", b"").expect("the hub chooses");
        near.send("audit/partitions/1", &[0xff])
            .expect("another hub's partition");
        let (session, events) = far_end.join().expect("thread");
        let base = format!("http://{address}");
        assert_eq!(
            events[0],
            Event::Sent(Taken::new(
                format!("{base}/telemetry/partitions/2#1"),
                b"UNA:+.? '".to_vec()
            ))
        );
        let origin = |event: &Event| match event {
            Event::Sent(arrived) => arrived.origin_uri.clone(),
            Event::Refused(code) => code.clone(),
        };
        assert!(origin(&events[1]).ends_with("/telemetry/partitions/1#2"));
        assert!(origin(&events[2]).ends_with("/audit/partitions/1#3"));
        assert_eq!(session.events().len(), 3);
    }

    #[test]
    fn a_wrong_key_is_refused_with_the_namespaces_own_status_and_the_reason() {
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let mut session = node("http://x").admitting(admitting("secret")).session();
        let far_end = std::thread::spawn(move || session.serve_one(&listener).expect("served"));
        let failure = node(&format!("http://{address}"))
            .presenting(presenting("d3Jvbmc="))
            .expect("presents")
            .send("", b"x")
            .expect_err("refused");
        assert!(failure.message.contains("401"), "{failure}");
        assert!(!failure.retryable);
        let Event::Refused(why) = far_end.join().expect("thread") else {
            panic!("taken");
        };
        assert!(why.contains("policy's secret"), "{why}");
    }

    #[test]
    fn a_location_presents_the_key_of_the_policy_it_names_from_its_secret() {
        use xcore::settings::given;
        let drawn = Kept::drawn();
        let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
        let mut session = node("http://x").admitting(admitting(&drawn)).session();
        let far_end = std::thread::spawn(move || session.serve_one(&listener).expect("served"));
        let endpoint = format!("http://{address}");
        let kept = Arc::new(Kept::default());
        let unnamed = [given("hub", "telemetry")];
        let refused = EventHubsTransport::open(&endpoint, Applies::Send, &unnamed)
            .expect("built")
            .presenting(kept.presenting_in("partner-x.hubs", SAS))
            .expect_err("a secret with no policy is refused");
        assert!(
            !refused.retryable && refused.message.contains("\"key_name\""),
            "{refused}"
        );
        let given = [given("hub", "telemetry"), given("key_name", "policy")];
        let near = EventHubsTransport::open(&endpoint, Applies::Send, &given)
            .expect("built")
            .timing_out_after(Duration::from_secs(2))
            .presenting(kept.presenting_in("partner-x.hubs", SAS))
            .expect("Event Hubs presents the policy's key");
        let unset = near.send("", b"x").expect_err("not set yet");
        assert!(
            unset.retryable && unset.message.contains("is not set"),
            "{unset}"
        );
        kept.set("partner-x.hubs", xcore::SecretKind::Password, &drawn);
        near.send("", b"signed").expect("signed with the secret");
        let Event::Sent(taken) = far_end.join().expect("thread") else {
            panic!("refused");
        };
        assert_eq!(taken.bytes, b"signed");
    }

    #[test]
    fn a_hub_is_read_by_partition_and_one_not_named_is_refused() {
        use xcore::settings::given;
        let near = node("http://127.0.0.1:1");
        assert!(near.claims().is_none());
        assert_eq!(near.name(), "azure-event-hubs");
        assert!(near.directions().sends() && near.directions().receives());
        let named = [given("hub", "telemetry"), given("partition", "2")];
        let namespace = "https://trade.servicebus.windows.net";
        let built = EventHubsTransport::open(namespace, Applies::Receive, &named).expect("built");
        assert_eq!(built.consumer_group, "$Default");
        let refused = EventHubsTransport::open(namespace, Applies::Receive, &named[..1])
            .expect_err("no partition");
        assert!(!refused.retryable && refused.message.contains("\"partition\""));
        assert!(
            near.on_partition("0")
                .receive()
                .expect_err("nobody")
                .retryable
        );
        let near = node("http://127.0.0.1:1");
        assert!(
            near.send("", b"x")
                .expect_err("nothing listening")
                .retryable
        );
        assert!(
            !node("ns.local")
                .send("", b"x")
                .expect_err("no scheme")
                .retryable
        );
    }

    #[test]
    fn what_is_over_the_ceiling_is_refused_before_the_wire_with_the_reason() {
        let near = node("http://127.0.0.1:1");
        let over = vec![b'x'; ceiling() + 1];
        let failure = near.send("", &over).expect_err("over the ceiling");
        assert!(!failure.retryable);
        assert!(failure.message.contains("1048576"), "{failure}");
    }

    #[test]
    fn an_event_rounds_through_the_loopback_session() {
        let loopback = EventHubsTransport::loopback();
        let arrived = loopback.round(b"UNA:+.? '").expect("round");
        assert_eq!(arrived.bytes, b"UNA:+.? '");
        assert!(
            arrived.origin_uri.starts_with("http://127.0.0.1:"),
            "{}",
            arrived.origin_uri
        );
        assert!(
            arrived.origin_uri.contains("/telemetry/partitions/0#1"),
            "{}",
            arrived.origin_uri
        );
        assert_eq!(loopback.name(), "azure-event-hubs");
        assert_eq!(loopback.ceiling(), Some(ceiling()));
        assert_matches!(loopback.refuses(&[0xff]), None);
    }

    #[test]
    fn the_loopback_returns_the_edge_payloads_whole_and_refuses_over_the_brim() {
        let loopback = EventHubsTransport::loopback();
        let mut edges = transport::payload::edge_payloads();
        edges.push(("the brim", vec![b'x'; ceiling()]));
        for (name, payload) in edges {
            assert_matches!(loopback.refuses(&payload), None, "{name}");
            let arrived = loopback.round(&payload).expect(name);
            assert_eq!(arrived.bytes, payload, "{name}");
        }
        let over = vec![b'x'; ceiling() + 1];
        let failure = loopback.round(&over).expect_err("over the brim");
        assert!(failure.message.starts_with("send failed:"), "{failure}");
        assert!(failure.message.contains("1048576"), "{failure}");
    }
}
