//! Broker runtime errors with typed detail and retained dependency sources.

use thiserror::Error;

/// Known protocol and configuration failures owned by the broker.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerProtocolError {
    /// Peer closed the connection before sending CONNECT.
    #[error("peer closed before CONNECT")]
    PeerClosedBeforeConnect,
    /// Reading the first CONNECT frame failed.
    #[error("peer read failed")]
    PeerReadFailed,
    /// CONNECT frame exceeds the configured packet limit.
    #[error("CONNECT frame too large")]
    ConnectFrameTooLarge,
    /// CONNECT probe timed out or returned malformed input.
    #[error("connect timeout or malformed packet")]
    ConnectTimeoutOrMalformed,
    /// Cannot determine the protocol level of the first frame.
    #[error("unprobeable CONNECT")]
    UnprobeableConnect,
    /// Recognized CONNECT protocol name with an unsupported protocol level.
    #[error("unsupported CONNECT protocol version")]
    UnsupportedProtocolVersion,
    /// First frame is malformed or is not CONNECT.
    #[error("malformed or non-CONNECT first frame")]
    MalformedConnectFrame,
    /// Reading the ACL file failed.
    #[error("ACL file read failed")]
    AclFileRead(#[source] std::io::Error),
    /// ACL file JSON is invalid.
    #[error("ACL file JSON is invalid")]
    AclFileJson(#[source] serde_json::Error),
    /// ACL file defines a principal more than once.
    #[error("ACL file contains a duplicate principal")]
    AclFileDuplicatePrincipal,
    /// ACL file defines a group more than once.
    #[error("ACL file contains a duplicate group")]
    AclFileDuplicateGroup,
    /// ACL file contains an invalid group name.
    #[error("ACL file contains an invalid group name")]
    AclFileInvalidGroupName,
    /// ACL file contains an invalid publish topic filter.
    #[error("ACL file contains an invalid publish topic filter")]
    AclFileInvalidPublishFilter,
    /// ACL file contains an invalid subscribe topic filter.
    #[error("ACL file contains an invalid subscribe topic filter")]
    AclFileInvalidSubscribeFilter,
    /// Reload configuration was structurally invalid.
    #[error("reload configuration is invalid")]
    InvalidReloadConfig,
    /// Connection admission stopped before completing.
    #[error("connection admission stopped")]
    ConnectionAdmissionStopped,
    /// Waiting for a connection admission slot timed out.
    #[error("connection admission timed out")]
    ConnectionAdmissionTimeout,
    /// Maximum packet size cannot be zero.
    #[error("maximum packet size cannot be zero")]
    ZeroMaximumPacketSize,
    /// Client identifier is invalid.
    #[error("client ID is invalid")]
    InvalidClientId,
    /// Connection admission queue is closed.
    #[error("connection admission is closed")]
    ConnectionAdmissionClosed,
    /// Offline discard lost session ownership.
    #[error("offline discard lost ownership")]
    OfflineDiscardLostOwnership,
    /// Offline handoff did not create an outbound exchange.
    #[error("offline handoff did not create an exchange")]
    OfflineHandoffMissingExchange,
    /// Offline handoff lost session ownership.
    #[error("offline handoff lost ownership")]
    OfflineHandoffLostOwnership,
    /// Offline replay closed the session.
    #[error("offline replay closed the session")]
    OfflineReplayClosedSession,
    /// Initial authentication was cancelled.
    #[error("initial authentication was cancelled")]
    InitialAuthenticationCancelled,
    /// Authentication packet is malformed.
    #[error("authentication packet is malformed")]
    MalformedAuthenticationPacket,
    /// Authenticator produced invalid output.
    #[error("authentication output is invalid")]
    InvalidAuthenticationOutput,
    /// Reading the auth file failed.
    #[error("auth file read failed")]
    AuthFileRead(#[source] std::io::Error),
    /// Auth file JSON is invalid.
    #[error("auth file JSON is invalid")]
    AuthFileJson(#[source] serde_json::Error),
    /// Auth file contains no users.
    #[error("auth file contains no users")]
    AuthFileEmptyUsers,
    /// Auth entry uses the removed legacy plaintext password format.
    #[error(
        "auth file entry {user} uses a legacy plaintext password; regenerate it with `mqtt auth-hash` (salted, iterated SHA-256)"
    )]
    AuthFileLegacyPlaintext {
        /// Affected username.
        user: String,
    },
    /// Auth entry lacks valid salt, positive iterations, or hash fields.
    #[error(
        "auth file entry {user} is malformed; it needs hex `salt`, positive `iterations` and `hash` fields"
    )]
    AuthFileMalformedEntry {
        /// Affected username.
        user: String,
    },
    /// Auth entry contains an invalid or duplicate group name.
    #[error("auth file entry {user} contains an invalid or duplicate group: {group}")]
    AuthFileInvalidGroup {
        /// Affected username.
        user: String,
        /// Invalid group name.
        group: String,
    },
    /// Auth entry has an empty or whitespace-padded username.
    #[error("auth file entry has an invalid user name: {user:?}")]
    AuthFileInvalidUser {
        /// Invalid username.
        user: String,
    },
    /// Auth file defines the same username more than once.
    #[error("auth file contains a duplicate user: {user}")]
    AuthFileDuplicateUser {
        /// Repeated username.
        user: String,
    },
    /// Stored outbound exchange has no packet identifier.
    #[error("stored outbound exchange has no packet ID")]
    StoredOutboundMissingPacketId,
    /// Stored outbound exchange exceeds the session byte budget.
    #[error("stored outbound exchange exceeds session budget")]
    StoredOutboundExceedsBudget,
    /// Session setup timed out.
    #[error("session setup timed out")]
    SessionSetupTimeout,
    /// Connection shutdown exceeded its deadline.
    #[error("connection shutdown deadline exceeded")]
    ConnectionShutdownDeadlineExceeded,
    /// Retained delivery closed the session.
    #[error("retained delivery closed the session")]
    RetainedDeliveryClosedSession,
}

/// Failures while fitting or sending a packet through a transport.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerTransportError {
    /// Transport connection, URI, TLS, or WebSocket failure.
    #[error("{0}")]
    Transport(#[from] mqtt_transport::TransportError),
    /// Frame encoding or decoding failure.
    #[error("{0}")]
    Codec(#[from] mqtt_codec::CodecError),
}

/// Store failures split by cause: backend errors retain their original source.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerStoreError {
    /// Storage backend operation failed; retains the original source error.
    #[error("storage backend failed: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
    /// Stored record failed validation or decoding.
    #[error("stored record is corrupt")]
    CorruptRecord,
    /// Outbound exchange has no packet identifier.
    #[error("outbound exchange has no packet ID")]
    OutboundMissingPacketId,
    /// Inbound exchange has no packet identifier.
    #[error("inbound exchange has no packet ID")]
    InboundMissingPacketId,
    /// In-memory storage lock is poisoned.
    #[error("storage lock is poisoned")]
    LockPoisoned,
    /// Configured redb backend requires the `redb-store` feature.
    #[error("redb backend requires feature redb-store")]
    BackendUnavailable,
    /// Legacy queued messages require explicit migration before recovery.
    #[error("legacy queued messages require migration for client {client_id}")]
    LegacyQueue {
        /// Client whose legacy queue needs migration.
        client_id: String,
    },
    /// Opaque storage detail.
    #[error("{0}")]
    Opaque(String),
}

impl From<String> for BrokerStoreError {
    fn from(message: String) -> Self {
        Self::Opaque(message)
    }
}

impl From<&str> for BrokerStoreError {
    fn from(message: &str) -> Self {
        Self::Opaque(message.to_owned())
    }
}

/// Missing required builder dependencies.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerBuilderError {
    /// Required router dependency is missing.
    #[error("BrokerSharedBuilder::router() is required")]
    MissingRouter,
    /// Required configuration is missing.
    #[error("BrokerSharedBuilder requires config")]
    MissingConfig,
    /// Injected listener authenticator key does not match a configured listener.
    #[error("injected listener authenticator does not match a configured listener: {0}")]
    UnknownListener(String),
    /// Opaque builder detail.
    #[error("{0}")]
    Opaque(String),
}

/// Typed broker runtime failures.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum BrokerError {
    /// Protocol error (with v5 Reason Code mapping).
    #[error("protocol error: {0}")]
    Protocol(#[source] BrokerProtocolError),

    /// Transport error.
    #[error("transport error: {0}")]
    Transport(#[source] BrokerTransportError),

    /// Listen failure.
    #[error("listen error on {addr}: {source}")]
    Listen {
        /// Listen address or endpoint.
        addr: String,
        /// Underlying listen I/O error.
        #[source]
        source: std::io::Error,
    },

    /// Authentication failure.
    #[error("authentication failed")]
    AuthenticationFailed,

    /// ACL denial.
    #[error("acl denied: {0}")]
    AclDenied(&'static str),

    /// Session taken over.
    #[error("session taken over: {0}")]
    SessionTakenOver(String),

    /// Slow-consumer queue overflow (default: disconnect).
    #[error("slow consumer: queue overflow")]
    SlowConsumer,

    /// A bounded retained-message budget rejected the update.
    #[error("retained message quota exceeded")]
    RetainedQuota,

    /// Broker shut down.
    #[error("broker shutting down")]
    ShuttingDown,

    /// Persistence backend or invariant failure.
    #[error("store error: {0}")]
    Store(#[source] BrokerStoreError),

    /// Shared-state Builder missing a required dependency.
    #[error("builder error: {0}")]
    Builder(#[source] BrokerBuilderError),

    /// Listener refused because the configuration is not production-safe and
    /// `allow_insecure_listener` was not set (library-level guard).
    #[error(
        "refusing to listen with a non-production-safe configuration; set allow_insecure_listener for local development"
    )]
    UnsafeListener,

    /// Operations HTTP/TLS configuration or startup failure; never contains credentials.
    #[error("operations endpoint error: {0}")]
    Ops(String),

    /// Native OTLP exporter configuration or startup failure; never contains credentials.
    #[error("OTLP exporter error: {0}")]
    Otlp(String),
}

impl From<mqtt_transport::TransportError> for BrokerError {
    fn from(error: mqtt_transport::TransportError) -> Self {
        Self::Transport(BrokerTransportError::Transport(error))
    }
}

#[cfg(test)]
mod tests;
