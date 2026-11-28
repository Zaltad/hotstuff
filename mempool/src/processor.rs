use crypto::Digest;
use ed25519_dalek::Digest as _;
use ed25519_dalek::Sha512;
use std::convert::TryInto;
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};

#[cfg(test)]
#[path = "tests/processor_tests.rs"]
pub mod processor_tests;

/// Indicates a serialized `MempoolMessage::Batch` message.
pub type SerializedBatchMessage = Vec<u8>;

/// Hashes and stores batches, it then outputs the batch's digest.
pub struct Processor;

impl Processor {
    pub fn spawn(
        // The persistent storage.
        store: Store,
        // Input channel to receive batches.
        mut rx_batch: Receiver<(SerializedBatchMessage, Digest)>,
        // Output channel to send out batches' digests.
        tx_digest: Option<Sender<Digest>>,
        txQueueRemove: Option<Sender<Digest>>,
    ) {
        tokio::spawn(async move {
            while let Some((batch, digest)) = rx_batch.recv().await {
                let now = std::time::Instant::now();
                // Hash the batch.
                // let digest = Digest(Sha512::digest(&batch).as_slice()[..32].try_into().unwrap());

                // payload.signature.verify(&digest, &author)?;
                // Store the batch.
                store.write(digest.to_vec(), batch, false).await;
                if let Some(tx) = &txQueueRemove {
                    let _ = tx.send(digest.clone()).await;
                }

                if let Some(txDigest) = &tx_digest {
                    txDigest.send(digest).await.expect("Failed to send digest");
                }
                crypto::metrics::addMempool(now.elapsed());
            }
        });
    }
}
