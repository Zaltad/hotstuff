use crate::config::Committee;
use bytes::Bytes;
use crypto::{Digest, PublicKey};
use tracing::{error, warn, debug};
use network::SimpleSender;
use store::Store;
use tokio::sync::mpsc::Receiver;
use std::time::Duration;

#[cfg(test)]
#[path = "tests/helper_tests.rs"]
pub mod helper_tests;

/// A task dedicated to help other authorities by replying to their batch requests.
pub struct Helper {
    /// The committee information.
    committee: Committee,
    /// The persistent storage.
    store: Store,
    /// Input channel to receive batch requests.
    rx_request: Receiver<(Vec<Digest>, PublicKey)>,
    /// A network sender to send the batches to the other mempools.
    network: SimpleSender,
}

impl Helper {
    pub fn spawn(
        committee: Committee,
        store: Store,
        rx_request: Receiver<(Vec<Digest>, PublicKey)>,
        delay: Duration
    ) {
        tokio::spawn(async move {
            Self {
                committee,
                store,
                rx_request,
                network: SimpleSender::new(delay),
            }
            .run()
            .await;
        });
    }

    async fn run(&mut self) {
        while let Some((digests, origin)) = self.rx_request.recv().await {
            // TODO [issue #7]: Do some accounting to prevent bad nodes from monopolizing our resources.

            // get the requestors address.
            let address = match self.committee.mempool_address(&origin) {
                Some(x) => x,
                None => {
                    warn!("Received batch request from unknown authority: {}", origin);
                    continue;
                }
            };

            // Reply to the request (the best we can).
            for digest in digests {
                match self.store.read(digest.to_vec(), false).await {
                    Ok(Some(data)) => {
                        debug!("Replying to sync request for batch {} from {}", digest, origin);
                        self.network.send(address, Bytes::from(data)).await
                    },
                    Ok(None) => debug!("Received sync request for unknown batch {} from {}", digest, origin),
                    Err(e) => error!("{}", e),
                }
            }
        }
    }
}
