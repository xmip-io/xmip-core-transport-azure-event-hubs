# xmip-core-transport-azure-event-hubs

Azure Event Hubs over its Representational State Transfer (REST) interface: one Stream is one event, sent to a hub or to one of its partitions. A Send Location sends; the technology takes no receive, since Event Hubs hands events to a consumer over the Advanced Message Queuing Protocol (AMQP) 1.0 alone, and a receive answers with that reason. A technology of [xmip-core-transport](https://github.com/xmip-io/xmip-core-transport).

A Location's address is the namespace's URL behind the scheme, `azure-event-hubs://https://<namespace>.servicebus.windows.net`. A Send Location sends to the hub, and the partition, its `hub` and `partition` settings name: it sends to the empty target (`Configured::own_target`, `transport::destination::OWN`), read through `transport::destination::named`. A target naming another hub, `alarms` or `alarms/partitions/3`, still wins (ADR-0064, amendment 2026-11-10).

One event is one `POST …/messages`, or `POST …/partitions/<id>/messages` where a partition is named. The body goes as it is, gathered whole, one mebibyte at most (`ceiling`, the Standard tier's). A send carries no deduplication key, so it is at least once.

The namespace each event goes to, its request signed for the hub's URL and its answer judged (`azure::namespace::Namespace`), comes from [xmip-core-transport-azure](https://github.com/xmip-io/xmip-core-transport-azure), which every Azure technology shares (ADR-0044, amendment 2026-09-24). HTTP, and the connections kept between requests (`http::endpoint::Connections`, HTTP/1.1), come from [xmip-core-transport-http](https://github.com/xmip-io/xmip-core-transport-http).

## Security

- **The wire.** No receive. A send is Xmip's Transport Layer Security (TLS) ([xmip-core-library-tls](https://github.com/xmip-io/xmip-core-library-tls), through the http technology's `tls` feature, which the service links) where the namespace's URL is `https://`; an `http://` one, a stand-in's, is in the clear.
- **What it presents.** A Shared Access Signature in each request's `Authorization` header (`Configured::FRAMES`): the Location's own `secret` as the key of the shared access policy its `key_name` setting names (`Configured::OWN`), or its Party's identity (ADR-0019 clause 3).
  - The token is made by [xmip-core-authenticate-azure-sas](https://github.com/xmip-io/xmip-core-authenticate-azure-sas), which the build hands in, through `http::signed`; it names the hub's URL. This crate links no mechanism (ADR-0068).
  - The key is read at each request, so a key set again reaches the next send without a restart (ADR-0019, amendment 2026-10-29; ADR-0015, amendment 2026-11-25).
  - A Location naming a secret and no `key_name` is refused as the node starts: a signature names its policy (`azure::key_name::signing_as`).
  - The far end a test or the System Tests stand up (`Session`) admits each request through what it is handed (`EventHubsTransport::admitting`), the same module's inward side; handed nothing, it takes every request, as the loopback pair does.
- **Not spoken yet.** Nothing open problem 278 lists for it.

## The declaration

`src/declaration.rs` declares the settings and the scheme `azure-event-hubs`, which `Configured` reads; the crate builds with its `declaration` feature alone, as the capability's guide says: [The declaration](https://github.com/xmip-io/xmip-core-transport/blob/main/doc/adding-a-transport.md#the-declaration). `key_name` is the Azure crate's (`azure::key_name`), taken through that crate's own `declaration` feature.

| setting | side | default | what it sets |
| --- | --- | --- | --- |
| `key_name` | send | optional | the shared access policy a signature is made under |
| `hub` | send | required | the hub sent to by default |
| `partition` | send | optional | a partition of the hub, else the hub's choice |
| `timeout` | send | optional | how long a silent namespace is waited on, unbounded by default |

## Not built yet

- Receiving from a hub: AMQP 1.0, which no technology of the estate speaks (the amqp technology is AMQP 0-9-1; open problem 309).

## Verification

The included workflow is manual-only and calls the versioned shared workflow at
`xmip-io/.github@v1`.
