use std::time::Duration;

use crate::config::{Committee, Stake};
use crate::processor::SerializedBatchMessage;
use crypto::PublicKey;
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use network::{CancelHandler, SentHandler};
use tokio::{
    sync::mpsc::{Receiver, Sender},
    time::sleep,
};
use crypto::Digest;
use tracing::{warn, debug};

#[cfg(test)]
#[path = "tests/quorum_waiter_tests.rs"]
pub mod quorum_waiter_tests;

/// Extra batch dissemination time for the f last nodes (in ms).
const DISSEMINATION_DEADLINE: u64 = 500;
/// Bounds the queue handling the extra dissemination.
const DISSEMINATION_QUEUE_MAX: usize = 10_000;

#[derive(Debug)]
pub struct QuorumWaiterMessage {
    /// A serialized `MempoolMessage::Batch` message.
    pub batch: (SerializedBatchMessage, Digest),
    /// The cancel handlers to receive the acknowledgements of our broadcast.
    pub handlers: Vec<(PublicKey, CancelHandler)>,
    pub sentHandlers: Vec<SentHandler>,
}

/// The QuorumWaiter waits for 2f authorities to acknowledge reception of a batch.
pub struct QuorumWaiter {
    /// The committee information.
    committee: Committee,
    /// The stake of this authority.
    stake: Stake,
    /// Input Channel to receive commands.
    rx_message: Receiver<QuorumWaiterMessage>,
    /// Channel to deliver batches for which we have enough acknowledgements.
    tx_batch: Sender<(SerializedBatchMessage, Digest)>,
}

impl QuorumWaiter {
    /// Spawn a new QuorumWaiter.
    pub fn spawn(
        committee: Committee,
        stake: Stake,
        rx_message: Receiver<QuorumWaiterMessage>,
        tx_batch: Sender<(Vec<u8>, Digest)>,
    ) {
        tokio::spawn(async move {
            Self {
                committee,
                stake,
                rx_message,
                tx_batch,
            }
            .run()
            .await;
        });
    }

    /// Helper function. It waits for a future to complete and then delivers a value.
    async fn waiter(wait_for: CancelHandler, deliver: Stake) -> Stake {
        let _ = wait_for.await;
        deliver
    }

    // async fn empty_buffer()

    /// Main loop.
    async fn run(&mut self) {
        // Hold the dissemination handlers of the f slower nodes.
        let mut pending = FuturesUnordered::new();
        let mut pending_counter = 0;

        // while let Some(QuorumWaiterMessage { batch, handlers }) = self.rx_message.recv().await {
        loop {
            tokio::select! {
                Some(QuorumWaiterMessage { batch: (batch, digest), handlers, sentHandlers }) = self.rx_message.recv() => {
                    let mut wait_for_quorum: FuturesUnordered<_> = handlers
                        .into_iter()
                        .map(|(name, handler)| {
                            let stake = self.committee.stake(&name);
                            Self::waiter(handler, stake)
                        })
                        .collect();

                    // Wait for the first 2f nodes to send back an Ack. Then we consider the batch
                    // delivered and we send its digest to the consensus (that will include it into
                    // the dag). This should reduce the amount of synching.
                    let now = std::time::Instant::now();
                    let mut total_stake = self.stake;
                    while let Some(stake) = wait_for_quorum.next().await {
                        total_stake += stake;
                        if total_stake >= self.committee.quorum_threshold() {
                            crypto::metrics::addQuorumWait(now.elapsed());
                            self.tx_batch
                                .send((batch, digest.clone()))
                                .await
                                .expect("Failed to deliver batch");
                            break;
                        }
                    }
                    let mut allSent: FuturesUnordered<_> = sentHandlers.into_iter().collect();

                    // Give a bit of extra time to disseminate the batch to slower nodes rather than
                    // immediately dropping the handles.
                    // TODO: We should allocate resource per peer (not in total).
                    if pending_counter < DISSEMINATION_QUEUE_MAX {
                        pending.push(async move {
                            tokio::select! {
                                _ = async { tokio::join!(async {while let Some(_) = wait_for_quorum.next().await {}},
                                        async {while let Some(_) = allSent.next().await {}}) } => (),
                                () = sleep(Duration::from_millis(DISSEMINATION_DEADLINE)) => (),
                            }
                            (digest, wait_for_quorum.len(), allSent.len())
                        });
                        pending_counter += 1;
                    } else {
                        debug!("pending_counter >= DISSEMINATION_QUEUE_MAX");
                    }
                },
                Some((digest, waitForQuorum, allSent)) = pending.next() =>  {
                    if pending_counter > 0 {
                        pending_counter -= 1;
                    }
                    if waitForQuorum > 0 || allSent > 0 {
                        warn!("Dissemination for batch {:?} timed out after 500ms. {} allSent{}", digest, waitForQuorum, allSent);
                    }
                }
            }
        }
    }
}
