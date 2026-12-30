//! A negotiated inbox takes over notification routing on its connection. Keep
//! ordinary notifications on the interactive socket for its entire lifetime.
use super::*;
use crate::{liveness::join_retained_transport, service_catalog::mutation_response::exact_fields};
use prost::Message;
use std::net::SocketAddr;
use syntra_net::tcp::ClientHandle;
use tinkle_sdk_schema::{methods::connectionservice as rpc, proto as p};

#[derive(Clone)]
pub(in crate::client) struct Lane {
    peer: SocketAddr,
    transport: Arc<Mutex<Option<ClientHandle>>>,
}

impl Lane {
    pub(in crate::client) fn new(peer: SocketAddr) -> Self {
        Self {
            peer,
            transport: Default::default(),
        }
    }

    pub(in crate::client) async fn shutdown(&self) -> bool {
        join_retained_transport(&mut *self.transport.lock().await).await
    }

    #[cfg(test)]
    pub(in crate::client) async fn install_test_transport(&self, handle: ClientHandle) {
        *self.transport.lock().await = Some(handle);
    }

    pub(super) async fn open(&self, client: &Client, owner: i64) -> Result<Initiator, Failure> {
        let conn = {
            let mut slot = self.transport.lock().await;
            if !join_retained_transport(&mut slot).await {
                return Err(Failure::Retry);
            }
            client
                .check_owner_read(Some(owner))
                .map_err(|_| Failure::Retry)?;
            let security = client
                .trust_source
                .try_read()
                .map_err(|_| Failure::Retry)?
                .security()
                .map_err(|_| Failure::Denied)?;
            let handle =
                client
                    .connect_sibling(self.peer, security)
                    .await
                    .map_err(|e| match e {
                        TinkleError::TrustRejected | TinkleError::EstablishmentFailed => {
                            Failure::Denied
                        }
                        _ => Failure::Retry,
                    })?;
            let conn = handle.conn.clone();
            *slot = Some(handle);
            conn
        };
        probe(client, &conn, owner, 1).await?;
        Ok(conn)
    }
}

async fn probe(
    client: &Client,
    conn: &Initiator,
    owner: i64,
    sequence: u64,
) -> Result<(), Failure> {
    client
        .check_owner_read(Some(owner))
        .map_err(|_| Failure::Retry)?;
    let payload = p::KeepAliveRequest { sequence }.encode_to_vec();
    let (path, bytes) = if sequence == 1 {
        let init = p::InitConnectRequest {
            client: Some(client.config.client_info.proto()),
            method: rpc::KEEP_ALIVE.into(),
            payload: payload.into(),
        };
        (rpc::INIT_CONNECT, init.encode_to_vec())
    } else {
        (rpc::KEEP_ALIVE, payload)
    };
    let response = conn.call(path, bytes, 5000).await.map_err(|error| {
        let error = TinkleError::from(error);
        client.observe_denial(&error);
        Failure::Retry
    })?;
    let body = if sequence == 1 {
        exact_fields(".tinkle.v1.InitConnectResponse", &response).map_err(|_| Failure::Invalid)?;
        p::InitConnectResponse::decode(response.as_slice())
            .map_err(|_| Failure::Invalid)?
            .payload
    } else {
        response.into()
    };
    exact_fields(".tinkle.v1.KeepAliveResponse", &body).map_err(|_| Failure::Invalid)?;
    if p::KeepAliveResponse::decode(body)
        .map_err(|_| Failure::Invalid)?
        .sequence
        != sequence
    {
        return Err(Failure::Invalid);
    }
    client
        .check_owner_read(Some(owner))
        .map_err(|_| Failure::Retry)?;
    Ok(())
}

pub(super) async fn heartbeat(client: &Client, active: &Registration, conn: Initiator) -> Failure {
    let mut sequence = 1u64;
    loop {
        sleep(crate::liveness::KEEP_ALIVE_INTERVAL).await;
        let Some(next) = sequence.checked_add(1) else {
            return Failure::Retry;
        };
        sequence = next;
        if !crate::enrollment::unexpired(active.expires) {
            return Failure::Denied;
        }
        if let Err(failure) = probe(client, &conn, active.owner, sequence).await {
            return failure;
        }
    }
}
