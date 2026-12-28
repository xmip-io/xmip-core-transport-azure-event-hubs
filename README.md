# xmip-core-transport-azure-event-hubs

Azure Event Hubs: one Stream is one event. A Send Location sends to a hub or to one of its partitions, over the Representational State Transfer (REST) interface; a Receive Location reads one partition of a hub, over the Advanced Message Queuing Protocol (AMQP) 1.0, the only way Event Hubs hands events out. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

A Location's address is the namespace's URL behind the scheme, `azure-event-hubs://https://<namespace>.servicebus.windows.net`. A Send Location sends to the hub, and the partition, its `hub` and `partition` settings name: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), read through `transport::destination::named`. A target naming another hub, `alarms` or `alarms/partitions/3`, still wins (ADR-0064, amendment 2026-11-10).

One event is one `POST …/messages`, or `POST …/partitions/<id>/messages` where a partition is named. The body goes as it is, gathered whole, one mebibyte at most (`ceiling`, the Standard tier's). A send carries no deduplication key, so it is at least once.

The namespace each event goes to, its request signed for the hub's URL and its answer judged (`azure::namespace::Namespace`), comes from [xmip-core-transport-azure](https://github.com/xmip-io/xmip-core-transport-azure), which every Azure technology shares (ADR-0044, amendment 2026-09-24). HTTP, and the connections kept between requests (`http::endpoint::Connections`, HTTP/1.1), come from [xmip-core-transport-http](https://github.com/xmip-io/xmip-core-transport-http).

## Receiving

A Receive Location names its `hub`, its `partition` and, where it is not `$Default`, its `consumer_group`; one that names no partition is refused as the node starts. A hub with several partitions takes a Receive Location for each.

- **The place.** A partition is read and never consumed, and Event Hubs keeps no place for its readers. The place is the offset of the event last accepted, which the runtime keeps with the Message (`Transport::checkpoint_scope`), so a node that takes over reads on from it. With no place kept, reading begins at the oldest event the partition holds.
- **One event a receive, in order.** An event accepted, or refused for good, moves the place. One whose cycle failed does not, and is read again: at least once, never a skip.
- **What an event brings.** Its body as it is; its application properties as headers in the namespace `azure-event-hubs`, where their value is a text, a truth or a whole number; its partition and sequence number in the origin URI. A body sent as an AMQP value or sequence that is neither bytes nor text is handed on as its AMQP encoding.
- **The connection.** AMQP on port 5671 in TLS where the namespace's URL is `https://`, on 5672 in the clear where it is `http://`, or on the port the URL names. It is kept between receives. The service ends it when its token does, and the next receive opens another from the place, with a new token. No timer runs: the service's own heartbeats are answered.

The consumer (`consumer`) and what it needs of AMQP 1.0 (`amqp`) are this crate's own; the amqp technology is AMQP 0-9-1, another protocol. Both are proven against this crate's far end on loopback alone, never yet against Azure.

## Security

- **The wire.** Either way it is Xmip's Transport Layer Security (TLS) ([xmip-core-library-tls](https://github.com/xmip-io/xmip-core-library-tls), through the http technology's `tls` feature, which the service links) where the namespace's URL is `https://`; an `http://` one, a stand-in's, is in the clear.
- **What it presents.** A Shared Access Signature, in each send's `Authorization` header (`Configured::FRAMES`) and, for a receive, put to the namespace's `$cbs` node as the connection opens, so the key itself never crosses the wire: the Location's own `secret` as the key of the shared access policy its `key_name` setting names (`Configured::OWN`), or its Party's identity (ADR-0019 clause 3).
  - The token is made by [xmip-core-authenticate-azure-sas](https://github.com/xmip-io/xmip-core-authenticate-azure-sas), which the build hands in, through `http::signed`; it names the hub's URL. This crate links no mechanism (ADR-0068).
  - The key is read at each request, so a key set again reaches the next send, and the next connection a receive opens, without a restart (ADR-0019, amendment 2026-10-29; ADR-0015, amendment 2026-11-25).
  - A Location naming a secret and no `key_name` is refused as the node starts: a signature names its policy (`azure::key_name::signing_as`).
  - The far end a test or the System Tests stand up (`Session`) admits each request through what it is handed (`EventHubsTransport::admitting`), and each token a consumer puts, the same module's inward side; handed nothing, it takes every request, as the loopback pair does.
- **Not spoken yet.** Nothing open problem 278 lists for it.

## The declaration

`src/declaration.rs` declares the settings and the scheme `azure-event-hubs`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `key_name` is the Azure crate's (`azure::key_name`), taken through that crate's own `declaration` feature.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `key_name` | both | optional | the shared access policy a signature is made under |
| `hub` | both | required | the hub read from, and sent to by default |
| `partition` | both | required to receive | the partition read, or sent to; the hub chooses on send when left out |
| `consumer_group` | receive | `$Default` | the consumer group the partition is read in |
| `timeout` | both | optional | how long a silent namespace is waited on, unbounded by default |

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
