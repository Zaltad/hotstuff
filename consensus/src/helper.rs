use crate::config::Committee;
use crate::consensus::{ConsensusMessage, frame};
use bytes::Bytes;
use crypto::{Digest, PublicKey, MacService};
use tracing::{debug, warn};
use network::SimpleSender;
use store::Store;
use tokio::sync::mpsc::Receiver;
use mempool::Mode;
use std::time::Duration;

#[cfg(test)]
#[path = "tests/helper_tests.rs"]
pub mod helper_tests;

/// A task dedicated to help other authorities by replying to their sync requests.
pub struct Helper {
    /// The committee information.
    committee: Committee,
    /// The persistent storage.
    store: Store,
    /// Input channel to receive sync requests.
    rx_requests: Receiver<(Digest, PublicKey)>,
    /// A network sender to reply to the sync requests.
    network: SimpleSender,
    macService: MacService,
    name: PublicKey,
    mode: Mode,
}

impl Helper {
    pub fn spawn(committee: Committee, store: Store, rx_requests: Receiver<(Digest, PublicKey)>, macService: MacService, name: PublicKey, mode: Mode, delay: Duration) {
        tokio::spawn(async move {
            Self {
                committee,
                store,
                rx_requests,
                network: SimpleSender::new(delay),
                macService,
                name,
                mode,
            }
            .run()
            .await;
        });
    }

    async fn run(&mut self) {
        while let Some((digest, origin)) = self.rx_requests.recv().await {
            // TODO [issue #58]: Do some accounting to prevent bad nodes from monopolizing our resources.

            // get the requestors address.
            let address = match self.committee.address(&origin) {
                Some(x) => x,
                None => {
                    warn!("Received sync request from unknown authority: {}", origin);
                    continue;
                }
            };

            // Reply to the request (if we can).
            if let Some(bytes) = self
                .store
                .read(digest.to_vec(), true)
                .await
                .expect("Failed to read from storage")
            {
                let block =
                    bincode::deserialize(&bytes).expect("Failed to deserialize our own block");
                let message = Bytes::from(bincode::serialize(&ConsensusMessage::SyncReply(block)).expect("Failed to serialize block"));
                let envelope = if self.mode == Mode::Normal {
                    message
                } else {
                    frame(&message, &self.macService, Some(&origin), self.name, Some(digest.0)).expect(&format!("Failed to seal message {} {}", digest, origin))
                };
                self.network.send(address, envelope).await;
                debug!("Replying to sync request for {} from {}", digest, origin);
            } else {
                debug!("Received sync request for unknown block {} from {}", digest, origin);
            }
        }
    }
}
