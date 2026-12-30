//! Demand-opened Returning sibling. `LaneClient::tcp` owns *both* sockets and
//! cannot adopt the established interactive handle used for enrollment and updates.
use super::{AbortTask, Client, Initialization};
use crate::{liveness::join_retained_transport, TinkleError, TrustSource};
use std::{
    net::SocketAddr,
    sync::{atomic::Ordering, Arc, OnceLock},
    time::Duration,
};
use syntra_net::tcp::ClientHandle;
use syntra_runtime::Initiator;
use tinkle_sdk_schema::methods::filesservice::{DOWNLOAD_PART, UPLOAD_PART};
use tokio::sync::{watch, Mutex};

type Channel = (Initiator, Arc<Initialization>);
type Generation = watch::Receiver<Option<Result<Channel, TinkleError>>>;
pub(super) type TransferPin = Arc<OnceLock<Generation>>;

pub(super) fn is_part(method: &str) -> bool {
    matches!(method, UPLOAD_PART | DOWNLOAD_PART)
}

fn retired() -> TinkleError {
    TinkleError::NotConnected("media connection retired; resume explicitly".into())
}

pub(super) struct MediaLane {
    peer: SocketAddr,
    transport: Arc<Mutex<Option<ClientHandle>>>,
    attempt: Option<(AbortTask, Generation)>,
}

impl MediaLane {
    pub(super) fn new(peer: SocketAddr) -> Self {
        Self {
            peer,
            transport: Arc::default(),
            attempt: None,
        }
    }

    pub(super) async fn shutdown(&mut self) -> bool {
        if let Some((task, _)) = &mut self.attempt {
            task.shutdown().await;
        }
        join_retained_transport(&mut *self.transport.lock().await).await
    }

    #[cfg(test)]
    pub(super) async fn install_test_transport(&self, handle: ClientHandle) {
        *self.transport.lock().await = Some(handle);
    }

    fn generation(
        &mut self,
        client: &Client,
        parent_closed: syntra_runtime::CancelToken,
    ) -> Result<Generation, TinkleError> {
        if let Some((_, generation)) = &self.attempt {
            let reusable = match generation.borrow().as_ref() {
                None => true, // Single-flight establishment, not a queued RPC.
                Some(Ok((conn, _))) => !conn.is_closed(),
                Some(Err(e)) => !matches!(e, TinkleError::NetworkUnavailable),
            };
            if reusable {
                return Ok(generation.clone());
            }
        }
        // Live is locked here. Never wait for a source writer while holding the
        // generation: rotation removes the old Live before installing its source.
        let source = client.trust_source.try_read().map_err(|_| retired())?;
        if !matches!(*source, TrustSource::Returning { .. }) {
            return Err(retired());
        }
        let security = source.security()?;
        let (tx, rx) = watch::channel(None);
        let transport = self.transport.clone();
        let peer = self.peer;
        let client = client.background_clone();
        let task = tokio::spawn(async move {
            let mut slot = transport.lock().await;
            let establish = async {
                if !join_retained_transport(&mut slot).await {
                    return Err(TinkleError::NetworkUnavailable);
                }
                let handle = client.connect_sibling(peer, security).await?;
                let channel = (handle.conn.clone(), Arc::default());
                // Retain for joined shutdown before publishing readiness, with no intervening await.
                *slot = Some(handle);
                Ok(channel)
            };
            let result = tokio::select! { biased;
                _ = client.authorization.revoked.cancelled() => Err(TinkleError::SignedOut),
                _ = client.lifetime.cancelled() => Err(retired()),
                _ = parent_closed.cancelled() => Err(retired()),
                result = establish => result,
            };
            tx.send_replace(Some(result));
        });
        self.attempt = Some((AbortTask::new(task), rx.clone()));
        Ok(rx)
    }
}

impl Client {
    /// No DNS reroll or port fallback: dial the authenticated interactive peer.
    pub(super) async fn connect_sibling(
        &self,
        peer: SocketAddr,
        security: syntra_core::secure_channel::ClientConfig,
    ) -> Result<ClientHandle, TinkleError> {
        let budget = syntra_net::EstablishmentBudget::new(
            syntra_runtime::elapsed::ElapsedClock::new(),
            Duration::from_secs(15),
        )
        .map_err(TinkleError::from_network)?;
        let stream = budget
            .run(tokio::time::timeout(
                self.config.connect_timeout,
                tokio::net::TcpStream::connect(peer),
            ))
            .await
            .map_err(TinkleError::from_network)?
            .map_err(|_| TinkleError::NetworkUnavailable)?
            .map_err(|_| TinkleError::NetworkUnavailable)?;
        stream
            .set_nodelay(true)
            .map_err(|_| TinkleError::NetworkUnavailable)?;
        syntra_net::tcp::connect_stream_with_budget(
            stream,
            security,
            Vec::new(),
            self.config.connection.clone(),
            Default::default(),
            budget,
        )
        .await
        .map_err(|err| self.classify_establishment(err))
    }

    pub(crate) fn with_transfer_pin(mut self) -> Self {
        self.media_pin.get_or_insert_with(Default::default);
        self
    }

    pub(super) async fn part_connection(&self, method: &str) -> Result<Channel, TinkleError> {
        let parent = self.call_generation.as_ref().ok_or_else(retired)?;
        if !parent.returning {
            // Bootstrap stays single-connection; never selected after Returning fails.
            return self.live_conn().await;
        }
        let mut generation = if let Some(pin) = self.media_pin.as_ref().and_then(|pin| pin.get()) {
            pin.clone()
        } else {
            let mut current = self.live.write().await;
            self.check_call_admission(method)?;
            let live = current
                .as_mut()
                .filter(|l| Arc::ptr_eq(&l.generation, parent))
                .ok_or_else(retired)?;
            if let Some(generation) = self.media_pin.as_ref().and_then(|pin| pin.get()) {
                generation.clone()
            } else {
                let generation = live.media.generation(self, parent.closed.clone())?;
                if let Some(pin) = &self.media_pin {
                    let _ = pin.set(generation.clone());
                }
                generation
            }
        };
        // A retained/unpolled caller never holds teardown locks through dial or initialization.
        let state = generation
            .wait_for(Option::is_some)
            .await
            .map_err(|_| retired())?;
        let channel = state.as_ref().ok_or_else(retired)?.clone()?;
        if channel.0.is_closed() {
            return Err(retired());
        }
        Ok(channel)
    }

    pub(super) fn check_media_admission(&self, method: &str) -> Result<(), TinkleError> {
        if is_part(method)
            && self.call_generation.as_ref().is_some_and(|g| {
                g.returning
                    && (self.suspended.load(Ordering::SeqCst)
                        || !g.open.load(Ordering::SeqCst)
                        || g.source_revision != self.retirement.revision()
                        || self.retirement.has_pending_loss()
                        || self.lifetime.is_cancelled())
            })
        {
            return Err(retired());
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "media_lane_tests.rs"]
mod tests;
