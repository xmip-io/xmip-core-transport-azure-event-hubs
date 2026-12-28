//! A partition read over loopback: Xmip's consumer against the session.

use std::net::TcpListener;
use std::sync::Arc;
use std::time::Duration;

use azure::signing::SAS;
use transport::loopback::LOOPBACK_TIMEOUT;
use transport::secured::Kept;
use transport::{Arrived, Refusal, Transport, socket};

use crate::{EventHubsTransport, PARTITIONS, Served, Session};

const KEY: &str = "secret";

/// A Receive Location on partition 2 of `telemetry`, in the group
/// `billing`, presenting `key`.
fn near(address: &str, key: &str) -> EventHubsTransport {
    use transport::Configured;
    let kept = Arc::new(Kept::default());
    kept.set("party-x.hubs", xcore::SecretKind::Password, key);
    EventHubsTransport::new(format!("http://{address}"), "telemetry")
        .with_policy("policy")
        .on_partition("2")
        .in_group("billing")
        .timing_out_after(Duration::from_secs(5))
        .presenting(kept.presenting_in("party-x.hubs", SAS))
        .expect("presents")
}

/// A session holding `events` on partition 2 of `telemetry`, and one on
/// each other partition, sent to it as a Send Location sends.
fn holding(events: &[&[u8]]) -> Session {
    let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
    let admit = http::fixture::admitting(SAS[0], "policy", KEY);
    let session = Session::new(Some(admit));
    let count = events.len() + 1;
    let far_end = http::fixture::serving(session, listener, count, Session::serve_one);
    let near = near(&address, KEY);
    for event in events {
        near.send("", event).expect("sent");
    }
    near.send("telemetry/partitions/1", b"elsewhere")
        .expect("sent");
    far_end.join().expect("thread").0
}

/// `reads` run against `session`, which serves `consumers` of them: what
/// each read.
fn served(session: &Session, consumers: usize, reads: impl FnOnce(&str)) -> Vec<Served> {
    let (listener, address): (TcpListener, String) = socket::bind_tcp("127.0.0.1:0").expect("bind");
    std::thread::scope(|scope| {
        let far_end = scope.spawn(move || {
            let served = |_| session.serve_consumer(&listener).expect("a consumer");
            (0..consumers).map(served).collect()
        });
        reads(&address);
        far_end.join().expect("the far end")
    })
}

fn one(near: &EventHubsTransport) -> Arrived {
    let mut arrived = near.receive().expect("received");
    assert_eq!(arrived.len(), 1);
    arrived.remove(0)
}

#[test]
fn a_partition_is_read_in_order_and_a_failed_event_is_read_again() {
    let long = vec![0xa5; 100_000];
    let session = holding(&[b"UNA", &long, b""]);
    let served = served(&session, 3, |address| {
        let near = near(address, KEY);
        let mut first = one(&near);
        assert_eq!(
            first.origin_uri,
            format!("http://{address}/telemetry/partitions/2#1")
        );
        assert_eq!(first.take_position().as_deref(), Some("1"));
        assert_eq!(first.taken().expect("accepted").bytes, b"UNA");
        one(&near).failed().expect("told");
        let again = one(&near);
        assert_eq!(again.taken().expect("accepted").bytes, long);
        one(&near).refused(Refusal::Unacceptable).expect("told");
        assert_eq!(near.receive().expect("a heartbeat").len(), 0);
        drop(near);

        // Another node, where the first left its place with the Message.
        let after = self::near(address, KEY);
        after.restore_position("2").expect("a place");
        assert_eq!(one(&after).taken().expect("accepted").bytes, b"");
    });
    let after: Vec<&str> = served.iter().map(|served| served.after.as_str()).collect();
    assert_eq!(after, ["-1", "1", "2"]);
    let node = "telemetry/ConsumerGroups/billing/Partitions/2";
    assert!(served.iter().all(|served| served.address == node));
    assert_eq!(served[1].sent, 2);
    assert_eq!(served[1].heartbeats, 1, "answered, never timed");
}

#[test]
fn a_connection_the_service_ends_is_replaced_from_the_place() {
    let session = holding(&[b"one", b"two"]).ending();
    let served = served(&session, 2, |address| {
        let near = near(address, KEY);
        assert_eq!(one(&near).taken().expect("accepted").bytes, b"one");
        assert_eq!(one(&near).taken().expect("accepted").bytes, b"two");
        let ended = near.receive().expect_err("nothing left, and let go");
        assert!(ended.retryable, "{ended}");
        assert!(ended.message.contains("token is at its end"), "{ended}");
    });
    assert_eq!((served[0].sent, served[1].sent), (2, 0));
    assert_eq!(served[1].after, "2");
}

#[test]
fn a_wrong_key_no_key_and_no_such_partition_are_refused_in_the_services_words() {
    let session = holding(&[]);
    let served = served(&session, 3, |address| {
        let wrong = near(address, "other").receive().expect_err("a wrong key");
        assert!(!wrong.retryable, "{wrong}");
        assert!(wrong.message.contains("refused the token: 401"), "{wrong}");
        assert!(!wrong.message.contains("other"), "{wrong}");
        let mut unsigned = near(address, KEY);
        unsigned.presenting = None;
        let unsigned = unsigned.receive().expect_err("no key");
        assert!(!unsigned.retryable, "{unsigned}");
        assert!(unsigned.message.contains("unauthorized-access"));
        let none = near(address, KEY).on_partition(&PARTITIONS.to_string());
        let none = none.receive().expect_err("no such partition");
        assert!(!none.retryable, "{none}");
        assert!(none.message.contains("not-found"), "{none}");
    });
    assert!(served.iter().all(|served| served.refused.is_some()));
}

#[test]
fn a_far_side_that_is_no_hub_is_refused() {
    let (listener, address) = socket::bind_tcp("127.0.0.1:0").expect("bind");
    let far = std::thread::spawn(move || {
        use std::io::Write;
        let (mut stream, _) =
            socket::accept_tcp(&listener, Some(LOOPBACK_TIMEOUT)).expect("accepted");
        stream.write_all(b"HTTP/1.1 400 Bad Request\r\n\r\n")
    });
    let refused = near(&address, KEY).receive().expect_err("no AMQP");
    assert!(refused.message.contains("AMQP 1.0"), "{refused}");
    far.join().expect("thread").expect("written");
}

#[test]
fn a_place_that_would_end_the_filter_it_stands_in_is_refused() {
    let near = near("127.0.0.1:1", KEY);
    near.restore_position("4294967296").expect("an offset");
    for refused in ["", "1' OR '1", "1\\", "a b", &"1".repeat(129)] {
        assert!(near.restore_position(refused).is_err(), "{refused}");
    }
    let scope = near.checkpoint_scope().expect("a scope");
    assert_eq!(scope[2..], ["telemetry", "billing", "2"]);
}
