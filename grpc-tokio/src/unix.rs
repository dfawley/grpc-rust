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

//! Unix domain socket support for the tokio runtime.

use std::path::PathBuf;
use std::sync::Arc;

use tokio::net::UnixListener;
use tokio::net::UnixStream;
use tokio::runtime::Handle;

use grpc::__unstable::rt::EndpointListener;
use grpc::__unstable::rt::GrpcEndpoint;
use grpc::__unstable::rt::StreamEndpoint;
use grpc::core::Address;
use grpc::core::UnixAddress;

use crate::runtime::InRuntime;
use crate::runtime::TOKIO_ACCEPT_RETRY_POLICY;
use crate::runtime::accept_with_retry;

/// Connects to the Unix socket at `path`.
pub(crate) async fn connect(path: PathBuf) -> Result<Box<dyn GrpcEndpoint>, String> {
    let stream = UnixStream::connect(&path)
        .await
        .map_err(|err| err.to_string())?;
    endpoint(stream)
}

/// Binds a listener to the Unix socket at `path`. The listener accepts
/// connections within the context of `handle`'s runtime.
pub(crate) fn bind(path: PathBuf, handle: Handle) -> Result<Box<dyn EndpointListener>, String> {
    let listener = UnixListener::bind(&path).map_err(|e| e.to_string())?;
    let local_addr = listener.local_addr().map_err(|e| e.to_string())?;
    let local_address: Arc<dyn Address> =
        Arc::new(UnixAddress::from_socket_addr(&local_addr.into()));
    Ok(Box::new(TokioUnixListener {
        listener,
        local_address,
        handle,
    }))
}

fn endpoint(stream: UnixStream) -> Result<Box<dyn GrpcEndpoint>, String> {
    let peer_addr = stream.peer_addr().map_err(|e| e.to_string())?;
    let local_addr = stream.local_addr().map_err(|e| e.to_string())?;
    Ok(Box::new(StreamEndpoint::new(
        stream,
        Arc::new(UnixAddress::from_socket_addr(&local_addr.into())),
        Arc::new(UnixAddress::from_socket_addr(&peer_addr.into())),
    )))
}

/// Wraps `tokio::net::UnixListener` as an [`EndpointListener`].
struct TokioUnixListener {
    listener: UnixListener,
    /// Determined when binding, so that binding fails if it can't be read.
    local_address: Arc<dyn Address>,
    /// The runtime the listener was bound in, which `accept` runs within.
    handle: Handle,
}

#[grpc::async_trait]
impl EndpointListener for TokioUnixListener {
    async fn accept(&self) -> Result<Box<dyn GrpcEndpoint>, String> {
        let (stream, peer_addr) = InRuntime::new(
            self.handle.clone(),
            accept_with_retry(&TOKIO_ACCEPT_RETRY_POLICY, || self.listener.accept()),
        )
        .await;
        Ok(Box::new(StreamEndpoint::new(
            stream,
            self.local_address.clone(),
            Arc::new(UnixAddress::from_socket_addr(&peer_addr.into())),
        )))
    }

    fn local_address(&self) -> &dyn Address {
        self.local_address.as_ref()
    }
}
