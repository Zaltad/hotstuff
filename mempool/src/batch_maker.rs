use crate::mempool::MempoolMessage;
use crate::quorum_waiter::QuorumWaiterMessage;
use bytes::Bytes;
// #[cfg(feature = "benchmark")]
use crypto::Digest;
use crypto::PublicKey;
// #[cfg(feature = "benchmark")]
use ed25519_dalek::{Digest as _, Sha512};
#[cfg(feature = "benchmark")]
use tracing::{info};
use network::ReliableSender;
// #[cfg(feature = "benchmark")]
use std::convert::TryInto as _;
use std::net::SocketAddr;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::time::{sleep, Duration, Instant};
use tracing::instrument;

#[cfg(test)]
#[path = "tests/batch_maker_tests.rs"]
pub mod batch_maker_tests;

pub type Transaction = Vec<u8>;
pub type Batch = Vec<Transaction>;

/// Assemble clients transactions into batches.
pub struct BatchMaker {
    /// The preferred batch size (in bytes).
    batch_size: usize,
    /// The maximum delay after which to seal the batch (in ms).
    max_batch_delay: u64,
    /// Channel to receive transactions from the network.
    rx_transaction: Receiver<Transaction>,
    /// Output channel to deliver sealed batches to the `QuorumWaiter`.
    tx_messageMempool: Sender<QuorumWaiterMessage>,
    tx_message: Sender<MempoolMessage>,
    /// The network addresses of the other mempools.
    mempool_addresses: Vec<(PublicKey, SocketAddr)>,
    /// Holds the current batch.
    current_batch: Batch,
    /// Holds the size of the current batch (in bytes).
    current_batch_size: usize,
    /// A network sender to broadcast the batches to the other mempools.
    network: ReliableSender,
    mempool: bool,
}

impl BatchMaker {
    pub fn spawn(
        batch_size: usize,
        max_batch_delay: u64,
        rx_transaction: Receiver<Transaction>,
        tx_messageMempool: Sender<QuorumWaiterMessage>,
        tx_message: Sender<MempoolMessage>,
        mempool_addresses: Vec<(PublicKey, SocketAddr)>,
        mempool: bool,
        delay: Duration
    ) {
        tokio::spawn(async move {
            Self {
                batch_size,
                max_batch_delay,
                rx_transaction,
                tx_messageMempool,
                tx_message,
                mempool_addresses,
                current_batch: Batch::with_capacity(batch_size * 2),
                current_batch_size: 0,
                network: ReliableSender::new(delay),
                mempool,
            }
            .run()
            .await;
        });
    }

    /// Main loop receiving incoming transactions and creating batches.
    async fn run(&mut self) {
        let timer = sleep(Duration::from_millis(self.max_batch_delay));
        tokio::pin!(timer);

        loop {
            tokio::select! {
                // Assemble client transactions into batches of preset size.
                Some(transaction) = self.rx_transaction.recv() => {
                    self.current_batch_size += transaction.len();
                    self.current_batch.push(transaction);
                    if self.current_batch_size >= self.batch_size {
                        self.seal().await;
                        timer.as_mut().reset(Instant::now() + Duration::from_millis(self.max_batch_delay));
                    }
                },

                // If the timer triggers, seal the batch even if it contains few transactions.
                () = &mut timer => {
                    if !self.current_batch.is_empty() {
                        self.seal().await;
                    }
                    timer.as_mut().reset(Instant::now() + Duration::from_millis(self.max_batch_delay));
                }
            }

            // Give the change to schedule other tasks.
            tokio::task::yield_now().await;
        }
    }

    /// Seal and broadcast the current batch.
    #[instrument(level = "trace", skip_all)]
    async fn seal(&mut self) {
        let now = std::time::Instant::now();
        #[cfg(feature = "benchmark")]
        let size = self.current_batch_size;

        // Look for sample txs (they all start with 0) and gather their txs id (the next 8 bytes).
        #[cfg(feature = "benchmark")]
        let tx_ids: Vec<_> = self
            .current_batch
            .iter()
            .filter(|tx| tx[0] == 0u8 && tx.len() > 8)
            .filter_map(|tx| tx[1..9].try_into().ok())
            .collect();

        // Serialize the batch.
        self.current_batch_size = 0;
        let batch: Vec<_> = self.current_batch.drain(..).collect();
        let message = MempoolMessage::Batch(batch); //TODO size

        if self.mempool {
            let serialized = bincode::serialize(&message).expect("Failed to serialize our own batch");

            // NOTE: This is one extra hash that is only needed to print the following log entries.
            let digest = Digest(
                Sha512::digest(&serialized).as_slice()[..32]
                    .try_into()
                    .unwrap(),
            );
            #[cfg(feature = "benchmark")]
            {
                for id in tx_ids {
                    // NOTE: This log entry is used to compute performance.
                    info!(
                        "Batch {:?} contains sample tx {}",
                        digest,
                        u64::from_be_bytes(id)
                    );
                }

                // NOTE: This log entry is used to compute performance.
                info!("Batch {:?} contains {} B", digest, size);
            }

            // Broadcast the batch through the network.
            let (names, addresses): (Vec<_>, _) = self.mempool_addresses.iter().cloned().unzip();
            let bytes = Bytes::from(serialized.clone());
            let (handlers, sentHandlers) = self.network.broadcast(addresses, bytes).await;

            // Send the batch through the deliver channel for further processing.
            self.tx_messageMempool
                .send(QuorumWaiterMessage {
                    batch: (serialized, digest),
                    handlers: names.into_iter().zip(handlers.into_iter()).collect(),
                    sentHandlers
                })
                .await
                .expect("Failed to deliver batch");
        } else {
            self.tx_message.send(message).await.expect("Failed to deliver batch");
        }
        crypto::metrics::addMempool(now.elapsed());
    }
}
