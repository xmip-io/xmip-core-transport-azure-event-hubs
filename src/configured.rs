//! The `azure-event-hubs` technology built from what a Location declares.

use std::sync::Arc;

use transport::Configured;
use transport::error::Result;
use xcore::settings::{Read, Settings};

use crate::{EventHubsTransport, declaration};

impl Configured for EventHubsTransport {
    const SETTINGS: &'static Settings = declaration::SETTINGS;
    const SCHEMES: &'static [&'static str] = declaration::SCHEMES;

    /// Event Hubs takes a request's token in `Authorization`.
    const FRAMES: &'static [transport::Frame] = azure::signing::FRAMES;

    /// The Location's own secret is the policy's key, signing by Shared
    /// Access Signature.
    const OWN: &'static [transport::Form] = azure::signing::SAS;

    /// The hub and partition settings: the address names only the
    /// namespace.
    fn own_target(_address: &str) -> &str {
        transport::destination::OWN
    }

    fn timeout_kept(&mut self) -> Option<&mut dyn transport::configured::TimeoutKept> {
        Some(&mut self.timeout)
    }

    fn configured(address: &str, settings: &Read) -> Result<Self> {
        // The policy's key is the Location's secret (`presenting`).
        let hub = settings.optional_text("hub").unwrap_or_default();
        let mut transport = Self::new(address, hub);
        if let Some(partition) = settings.optional_text("partition") {
            transport = transport.on_partition(partition);
        }
        // Declared on receive alone, and with a default: here it is a
        // Receive Location's.
        if let Some(group) = settings.optional_text(declaration::GROUP) {
            transport = transport.in_group(group);
            transport.read_from()?;
        }
        if let Some(policy) = settings.optional_text(azure::key_name::KEY_NAME) {
            transport.policy = policy.to_string();
        }
        Ok(transport)
    }

    /// The identity the Location presents, the key of the policy
    /// `key_name` names, read at each request. A Location naming a secret
    /// and no `key_name` is refused (`azure::key_name::signing_as`).
    fn presenting(mut self, presenting: transport::Presenting) -> Result<Self> {
        self.presenting = Some(azure::key_name::signing_as(&self.policy, presenting)?);
        Ok(self)
    }

    /// The connections its clients share, an HTTP/2 one's frames in a span
    /// counted on `clock`, its node's (ADR-0068, amendment 2026-11-16).
    fn timed_by(mut self, clock: &Arc<dyn xcore::Clock>) -> Self {
        self.connections = self.connections.timed_by(clock);
        self
    }
}
