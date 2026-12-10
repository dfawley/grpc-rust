/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use http::HeaderValue;
use tokio::sync::oneshot;

use crate::async_trait;
use crate::client::Invoke;
use crate::client::boxed::BoxInvoker;
use crate::core::Address;
use crate::core::ArcAddress;
use crate::core::ConnectionInfo;
use crate::credentials::ChannelCredentials;
use crate::credentials::client::ClientHandshakeInfo;
use crate::credentials::common::Authority;
use crate::rt::GrpcRuntime;

pub(crate) mod http_connect;
mod registry;

pub(crate) mod tonic;

pub(crate) use registry::GLOBAL_TRANSPORT_REGISTRY;
pub(crate) use registry::TransportRegistry;

// TODO: The following options are specific to HTTP/2. We should
// instead pass an `Attribute` like struct to the connect method instead which
// can hold config relevant to a particular transport.
#[derive(Clone)]
pub(crate) struct TransportOptions {
    pub(crate) init_stream_window_size: Option<u32>,
    pub(crate) init_connection_window_size: Option<u32>,
    pub(crate) http2_keep_alive_interval: Option<Duration>,
    pub(crate) http2_keep_alive_timeout: Option<Duration>,
    pub(crate) http2_keep_alive_while_idle: Option<bool>,
    pub(crate) http2_max_header_list_size: Option<u32>,
    pub(crate) http2_adaptive_window: bool,
    pub(crate) tcp_keepalive: Option<Duration>,
    pub(crate) tcp_nodelay: bool,
}

impl Default for TransportOptions {
    fn default() -> Self {
        TransportOptions {
            init_stream_window_size: None,
            init_connection_window_size: None,
            http2_keep_alive_interval: None,
            http2_keep_alive_timeout: None,
            http2_keep_alive_while_idle: None,
            http2_max_header_list_size: None,
            http2_adaptive_window: true,
            tcp_keepalive: None,
            tcp_nodelay: true,
        }
    }
}

/// A client transport that connects to addresses of type
/// [`Transport::Address`].
///
/// Transports are registered in a [`TransportRegistry`] keyed by their address
/// type, and the channel selects the transport for a subchannel based on the
/// concrete type of the subchannel's address.
#[trait_variant::make(Send)]
pub(crate) trait Transport: Sync {
    /// The concrete address type this transport connects to.
    type Address: Address;
    type Service: Invoke + 'static;

    async fn connect(
        &self,
        address: &Self::Address,
        runtime: GrpcRuntime,
        security_opts: &SecurityOpts,
        opts: &TransportOptions,
    ) -> Result<
        (
            Self::Service,
            ConnectionInfo,
            oneshot::Receiver<Result<(), String>>,
        ),
        String,
    >;
}

type ConnectResult = Result<
    (
        BoxInvoker,
        ConnectionInfo,
        oneshot::Receiver<Result<(), String>>,
    ),
    String,
>;

/// A dyn-compatible version of [`Transport`] that accepts any
/// [`ArcAddress`].
///
/// To erase a [`Transport`], use [`ArcTransport::new`].
#[async_trait]
trait DynTransport: Send + Sync {
    async fn dyn_connect(
        &self,
        address: &ArcAddress,
        runtime: GrpcRuntime,
        security_opts: &SecurityOpts,
        opts: &TransportOptions,
    ) -> ConnectResult;
}

/// Every [`Transport`] is a [`DynTransport`]; the connections it returns are
/// type-erased into [`BoxInvoker`]s.
#[async_trait]
impl<T: Transport> DynTransport for T {
    async fn dyn_connect(
        &self,
        address: &ArcAddress,
        runtime: GrpcRuntime,
        security_opts: &SecurityOpts,
        opts: &TransportOptions,
    ) -> ConnectResult {
        let address = address.downcast_ref::<T::Address>().ok_or_else(|| {
            format!(
                "transport for {} cannot connect to address {address:?}",
                std::any::type_name::<T::Address>()
            )
        })?;
        let (i, sc, rx) = self.connect(address, runtime, security_opts, opts).await?;
        Ok((BoxInvoker::new(i), sc, rx))
    }
}

/// A type-erased, cloneable [`Transport`] whose connections are
/// [`BoxInvoker`]s.
///
/// Cheap to clone; clones share the same underlying transport.
#[derive(Clone)]
pub(crate) struct ArcTransport(Arc<dyn DynTransport>);

impl ArcTransport {
    /// Wraps `transport` in an `ArcTransport`.  The connections it returns are
    /// type-erased into [`BoxInvoker`]s.
    pub(crate) fn new<T: Transport + 'static>(transport: T) -> Self {
        Self(Arc::new(transport))
    }

    /// Returns an `ArcTransport` whose connection attempts always fail with
    /// `err`.  Used when no transport is available for an address, so that
    /// its subchannel reports TRANSIENT_FAILURE instead of panicking.
    pub(crate) fn failing(err: String) -> Self {
        Self(Arc::new(FailingTransport(err)))
    }

    /// Connects to `address`, which must be of the wrapped transport's
    /// [`Transport::Address`] type.
    pub(crate) async fn connect(
        &self,
        address: &ArcAddress,
        runtime: GrpcRuntime,
        security_opts: &SecurityOpts,
        opts: &TransportOptions,
    ) -> ConnectResult {
        self.0
            .dyn_connect(address, runtime, security_opts, opts)
            .await
    }
}

/// A [`DynTransport`] whose connection attempts always fail.
struct FailingTransport(String);

#[async_trait]
impl DynTransport for FailingTransport {
    async fn dyn_connect(
        &self,
        _address: &ArcAddress,
        _runtime: GrpcRuntime,
        _security_opts: &SecurityOpts,
        _opts: &TransportOptions,
    ) -> ConnectResult {
        Err(self.0.clone())
    }
}

impl Debug for ArcTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ArcTransport").finish_non_exhaustive()
    }
}

#[derive(Clone)]
pub(crate) struct SecurityOpts {
    pub(crate) credentials: Arc<dyn ChannelCredentials>,
    pub(crate) authority: Authority,
    pub(crate) handshake_info: ClientHandshakeInfo,
}

/// Configuration options for establishing an HTTP `CONNECT` proxy tunnel.
#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub(crate) struct ProxyOptions {
    proxy_authorization_header: Option<HeaderValue>,
    target_authority: String,
}

impl ProxyOptions {
    /// Creates a new `ProxyOptions`.
    ///
    /// # Arguments
    /// * `target_authority` - The address of the target server to connect to
    ///   (host:port). Must be a valid hostname.
    /// * `proxy_authorization_header` - The value of the `Proxy-Authorization` header, if present.
    pub(crate) fn new(
        target_authority: String,
        proxy_authorization_header: Option<HeaderValue>,
    ) -> Self {
        Self {
            proxy_authorization_header,
            target_authority,
        }
    }

    /// Returns the value of the `Proxy-Authorization` header, if present.
    pub(crate) fn proxy_authorization_header(&self) -> Option<&HeaderValue> {
        self.proxy_authorization_header.as_ref()
    }

    /// Returns the address of the proxy server to connect to (host:port).
    /// This is Punycode-encoded, i.e., it's a valid URL host:port.
    pub(crate) fn target_authority(&self) -> &str {
        &self.target_authority
    }
}

/// An [`Address`] that connects to a target via an HTTP `CONNECT` proxy.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct HttpProxyAddress {
    proxy_address: ArcAddress,
    options: Arc<ProxyOptions>,
}

impl HttpProxyAddress {
    /// The network identifier returned by [`Address::network`].
    pub(crate) const NETWORK: &str = "http-connect";

    /// Wraps `proxy_address` with HTTP `CONNECT` proxy `options`.
    pub(crate) fn new(proxy_address: ArcAddress, options: Arc<ProxyOptions>) -> Self {
        Self {
            proxy_address,
            options,
        }
    }

    /// Returns the underlying proxy server address.
    pub(crate) fn proxy_address(&self) -> &ArcAddress {
        &self.proxy_address
    }

    /// Returns the HTTP `CONNECT` proxy options.
    pub(crate) fn options(&self) -> &ProxyOptions {
        &self.options
    }
}

impl std::fmt::Display for HttpProxyAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} (via proxy {})",
            self.options.target_authority(),
            self.proxy_address
        )
    }
}

impl Address for HttpProxyAddress {
    fn network(&self) -> &str {
        Self::NETWORK
    }
}
