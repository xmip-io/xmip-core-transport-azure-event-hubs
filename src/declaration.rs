//! This technology's declaration: the transport guide's "The declaration",
//! `module/core/capability/transport/doc/adding-a-transport.md`. `key_name`
//! is the Azure crate's, taken by that crate's own `declaration` feature.

use xcore::settings::{Applies, Fixed, Kind, Presence, Setting, Settings};

/// The setting a Receive Location names its consumer group by.
pub const GROUP: &str = "consumer_group";

/// The consumer group every hub is made with.
pub const CONSUMER_GROUP: &str = "$Default";

/// Every setting a Location takes beyond its address, the namespace,
/// `https://<ns>.servicebus.windows.net`. The shared access policy is the
/// `key_name` setting, and its key the Location's `secret`, a password
/// secret the Administration Database keeps, never a setting
/// (`Configured::presenting`).
pub const SETTINGS: &Settings = &Settings {
    technology: env!("CARGO_PKG_NAME"),
    settings: &[
        azure::key_name::key_name(Applies::Both),
        Setting {
            name: "hub",
            kind: Kind::Text,
            presence: Presence::Required,
            meaning: "The Event Hub read from, and sent to when a send target names none.",
            applies: Applies::Both,
        },
        Setting {
            name: "partition",
            kind: Kind::Text,
            presence: Presence::Optional,
            meaning: "The partition of the hub a Receive Location reads, which it must name, or \
                      a Send Location sends to; the hub chooses on send when left out.",
            applies: Applies::Both,
        },
        Setting {
            name: GROUP,
            kind: Kind::Text,
            presence: Presence::Default(Fixed::Text(CONSUMER_GROUP)),
            meaning: "The consumer group a Receive Location reads its partition in.",
            applies: Applies::Receive,
        },
        transport::configured::timeout(
            Applies::Both,
            None,
            "How long an endpoint that stops answering is waited on; unbounded \
             when left out.",
        ),
    ],
};

/// This technology's schemes, as [`transport::Configured::SCHEMES`] defines
/// them.
pub const SCHEMES: &[&str] = &["azure-event-hubs"];
