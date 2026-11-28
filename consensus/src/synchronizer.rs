#![deny(unused_must_use)]
use crate::config::Committee;
use crate::consensus::{ConsensusMessage, frame, CHANNEL_CAPACITY};
use crate::error::ConsensusResult;
use crate::messages::Block;
use bytes::Bytes;
use crypto::Hash as _;
use crypto::{Digest, PublicKey, MacService};
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use tracing::{debug, error};
use network::SimpleSender;
use std::collections::{HashMap, HashSet};
use std::time::{SystemTime, UNIX_EPOCH};
use store::Store;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::time::{sleep, Duration, Instant};
use tokio::sync::oneshot;
use mempool::Mode;
use std::convert::TryInto;

#[cfg(test)]
#[path = "tests/synchronizer_tests.rs"]
pub mod synchronizer_tests;

const TIMER_ACCURACY: u64 = 5_000;
const SYNC_GRACE_PERIOD: u64 = 500;

pub struct Synchronizer {
    store: Store,
    inner_channel: Sender<(Block, Digest, PublicKey)>,
    txQueueRemove: Sender<Digest>,
    mode: Mode,
}

impl Synchronizer {
    pub fn new(
        name: PublicKey,
        committee: Committee,
        store: Store,
        tx_loopback: Sender<((Block, Digest), PublicKey)>,
        sync_retry_delay: u64,
        macService: MacService,
        mut rxPendingQuery: Receiver<(Digest, oneshot::Sender<bool>)>,
        mut rxQueued: Receiver<Digest>,
        mode: Mode,
        grace: bool,
        delay: Duration
    ) -> Self {
        let mut network = SimpleSender::new(delay);
        let (tx_inner, mut rx_inner): (_, Receiver<(Block, Digest, PublicKey)>) = channel(CHANNEL_CAPACITY);
        let (txDelayed, mut rxDelayed) = channel(CHANNEL_CAPACITY);
        let (txQueueRemove, mut rxQueueRemove) = channel(CHANNEL_CAPACITY);

        let store_copy = store.clone();
        tokio::spawn(async move {
            let mut waiting = FuturesUnordered::new();
            let mut pending = HashSet::new();
            let mut requests = HashMap::new();
            let mut queued: HashSet<Digest> = HashSet::new();

            let timer = sleep(Duration::from_millis(TIMER_ACCURACY));
            tokio::pin!(timer);
            loop {
                tokio::select! {
                    Some((block, digest, sender)) = rx_inner.recv() => {
                        requests.remove(&digest);
                        if pending.insert(digest.clone()) {
                            let parent = block.parent().clone();
                            let author = block.author;
                            let fut = Self::waiter(store_copy.clone(), parent.clone(), (block, digest, sender));
                            waiting.push(fut);

                            if !requests.contains_key(&parent) && !pending.contains(&parent) {
                                let now = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .expect("Failed to measure time")
                                    .as_millis();
                                requests.insert(parent.clone(), now);

                                if queued.contains(&parent) {
                                    debug!("Block {} already known upstream, skipping sync request", parent);
                                } else if grace { //mode == Mode::Speculor
                                    let tx = txDelayed.clone();
                                    let p = parent.clone();
                                    tokio::spawn(async move {
                                        sleep(Duration::from_millis(SYNC_GRACE_PERIOD)).await;
                                        let _ = tx.send((p, author)).await;
                                    });
                                } else {
                                    debug!("Requesting sync for block {}", parent);
                                    Self::requestSync(&mut network, &committee, &macService, name, mode, author, parent).await;
                                }
                            }
                        }
                    },
                    Some((parent, author)) = rxDelayed.recv() => {
                        if requests.contains_key(&parent) && !queued.contains(&parent) {
                            debug!("Grace period expired. Requesting sync for block {}", parent);
                            Self::requestSync(&mut network, &committee, &macService, name, mode, author, parent).await;
                        } else {
                            debug!("Got block {} during grace period", parent);
                        }
                    },
                    Some(result) = waiting.next() => match result {
                        Ok((block, digest, sender)) => {
                            let _ = pending.remove(&digest);
                            if let Some(sentAt) = requests.remove(block.parent()) {
                                let now = SystemTime::now().duration_since(UNIX_EPOCH).expect("Failed to measure time").as_millis();
                                debug!("Sync for block {} resolved after {}ms", block.parent(), now - sentAt);
                                crypto::metrics::addSync(Duration::from_millis((now - sentAt).try_into().unwrap()));
                            }
                            if let Err(e) = tx_loopback.send(((block, digest), sender)).await {
                                panic!("Failed to send message through core channel: {}", e);
                            }
                        },
                        Err(e) => error!("{}", e)
                    },
                    () = &mut timer => {
                        // This implements the 'perfect point to point link' abstraction.
                        for (digest, timestamp) in &requests {
                            if queued.contains(digest) {
                                continue;
                            }
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .expect("Failed to measure time")
                                .as_millis();
                            if timestamp + (sync_retry_delay as u128) < now {
                                debug!("Requesting sync for block {} (retry)", digest);
                                let addresses = committee
                                    .broadcast_addresses(&name)
                                    .into_iter()
                                    .map(|(_, x)| x)
                                    .collect();
                                let message = Bytes::from(bincode::serialize(&ConsensusMessage::SyncRequest(digest.clone(), name)).expect("Failed to serialize envelope"));

                                let envelope = if mode == Mode::Normal {
                                    message
                                } else {
                                    frame(&message, &macService, None, name, None).expect("Failed to seal message")
                                };

                                network.broadcast(addresses, envelope).await;
                            }
                        }
                        timer.as_mut().reset(Instant::now() + Duration::from_millis(TIMER_ACCURACY));
                    },
                    Some((digest, reply)) = rxPendingQuery.recv() => {
                        let _ = reply.send(requests.contains_key(&digest));
                    },
                    Some(digest) = rxQueued.recv() => { queued.insert(digest); },
                    Some(digest) = rxQueueRemove.recv() => { queued.remove(&digest); },
                }
            }
        });
        Self {
            store,
            inner_channel: tx_inner,
            txQueueRemove,
            mode,
        }
    }

    async fn waiter(mut store: Store, wait_on: Digest, deliver: (Block, Digest, PublicKey)) -> ConsensusResult<(Block, Digest, PublicKey)> {
        let _ = store.notify_read(wait_on.to_vec(), true).await?;
        Ok(deliver)
    }

    pub async fn notifyStored(&self, digest: Digest) {
        if let Err(e) = self.txQueueRemove.send(digest).await {
            error!("Failed to send digest to synchronizer removal channel: {}", e);
        }
    }

    pub async fn get_parent_block(&self, block: Block, digest: Digest, sender: Option<PublicKey>) -> ConsensusResult<Option<((Block, Digest), Block)>> {
        if block.qc.isGenesis() {
            let genesis = Block::genesis();
            let digest = genesis.digest(self.mode == Mode::Speculor);
            return Ok(Some(((genesis, digest), block)));
        }
        let parent = block.parent();
        match self.store.read(parent.to_vec(), true).await? {
            Some(bytes) => Ok(Some(((bincode::deserialize(&bytes)?, parent.clone()), block))),
            None => {
                assert!(sender.is_some());
                if let Err(e) = self.inner_channel.send((block, digest, sender.unwrap())).await {
                    panic!("Failed to send request to synchronizer: {}", e);
                }
                Ok(None)
            }
        }
    }

    pub async fn get_ancestors(
        &self,
        block: Block,
        digest: Digest,
        sender: PublicKey
    ) -> ConsensusResult<Option<(((Block, Digest), Block), (Block, Digest), (Block, Digest))>> {
        let ((b2, d2), block) = match self.get_parent_block(block, digest, Some(sender)).await? {
            Some(b) => b,
            None => return Ok(None),
        };
        let ((b1, d1), b2) = self
            .get_parent_block(b2, d2.clone(), None)
            .await?
            .expect("We should have all ancestors of delivered blocks");
        let ((b0, d0), b1) = self
            .get_parent_block(b1, d1.clone(), None)
            .await?
            .expect("We should have all ancestors of delivered blocks");
        Ok(Some((((b0, d0), block), (b1, d1), (b2, d2))))
    }

    async fn requestSync(network: &mut SimpleSender, committee: &Committee, macService: &MacService, name: PublicKey, mode: Mode, author: PublicKey, parent: Digest) {
        let address = committee
            .address(&author)
            .expect("Author of valid block is not in the committee");
        let message = Bytes::from(bincode::serialize(&ConsensusMessage::SyncRequest(parent, name)).expect("Failed to serialize sync request"));
        let envelope = if mode == Mode::Normal {
            message
        } else {
            frame(&message, macService, None, name, None).expect("Failed to seal message")
        };
        if author != name {
            network.send(address, envelope).await;
        } else {
            let addresses = committee
                .broadcast_addresses(&name)
                .into_iter()
                .map(|(_, x)| x)
                .collect();
            network.broadcast(addresses, envelope).await;
        }
    }
}
