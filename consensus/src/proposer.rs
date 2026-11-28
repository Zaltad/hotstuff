#![deny(unused_must_use)]
use crate::config::{Committee, Stake};
use crate::consensus::{ConsensusMessage, Round, frame};
use crate::messages::{Block, QC, TC, Transaction};
use bytes::Bytes;
use crypto::{Digest, PublicKey, SignatureService, MacService, Hash};
use futures::stream::futures_unordered::FuturesUnordered;
use futures::stream::StreamExt as _;
use tracing::{debug, info, warn, instrument};
use network::{CancelHandler, ReliableSender, SentHandler};
use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use tokio::sync::mpsc::{Receiver, Sender};
use tokio::time::{Duration, sleep};
use mempool::MempoolMessage;
// use ed25519_dalek::Sha512;
#[cfg(feature = "benchmark")]
use ed25519_dalek::{Digest as _, Sha512};
#[cfg(feature = "benchmark")]
use std::convert::TryInto as _;
use tracing::Instrument;
use mempool::Mode;
use store::Store;
use crate::speculor::Speculor;
use crate::core::Core;

#[derive(Debug)]
pub enum ProposerMessage {
    Make(Round, QC, Option<TC>),
    Cleanup(Vec<Digest>),
    // Cleanup(Vec<Transaction>),
    RebundleMempool(Digest),
    Rebundle(Digest),
}

pub struct Proposer {
    name: PublicKey,
    committee: Committee,
    signature_service: SignatureService,
    macService: MacService,
    rx_mempoolMempool: Receiver<Digest>,
    rx_mempool: Receiver<MempoolMessage>,
    rx_message: Receiver<ProposerMessage>,
    tx_loopback: Sender<((Block, Digest), PublicKey)>, //sender
    bufferMempool: HashSet<Digest>,
    buffer: VecDeque<MempoolMessage>,
    network: ReliableSender,
    mode: Mode,
    mempool: bool,
    store: Store,
}

impl Proposer {
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        signature_service: SignatureService,
        macService: MacService,
        rx_mempoolMempool: Receiver<Digest>,
        rx_mempool: Receiver<MempoolMessage>,
        rx_message: Receiver<ProposerMessage>,
        tx_loopback: Sender<((Block, Digest), PublicKey)>,
        mode: Mode,
        mempool: bool,
        store: Store,
        delay: Duration
    ) {
        tokio::spawn(async move {
            Self {
                name,
                committee,
                signature_service,
                macService,
                rx_mempoolMempool,
                rx_mempool,
                rx_message,
                tx_loopback,
                bufferMempool: HashSet::new(),
                buffer: VecDeque::new(),
                network: ReliableSender::new(delay),
                mode,
                mempool,
                store,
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

    #[instrument(level = "trace", skip_all)]
    async fn make_block(&mut self, round: Round, qc: QC, tc: Option<TC>) {
        let mut payload: Vec<Digest> = Vec::new();
        let mut txs: Vec<Transaction> = Vec::new();
        let now = std::time::Instant::now();
        if self.mempool {
            payload = self.bufferMempool.drain().collect();
            if payload.is_empty() {
                if let Some(digest) = self.rx_mempoolMempool.recv().await { //curiuos, how often it occurs
                    payload = vec![digest];
                }
            }
        } else {
            let mut size = 0;
            while let Some(MempoolMessage::Batch(batch)) = self.buffer.front() {
                let batchSize: usize = batch.iter().map(|tx| tx.len()).sum();
                if !txs.is_empty() && size + batchSize > 500_000 { //batch_size
                    debug!("self.buffer.len() {}", self.buffer.len());
                    break;
                }
                size += batchSize;
                if let Some(MempoolMessage::Batch(batch)) = self.buffer.pop_front() {
                    txs.extend(batch);
                }
            }
            if txs.is_empty() {
                if let Some(digest) = self.rx_mempool.recv().await {
                    txs = match digest {
                        MempoolMessage::Batch(batch) => batch,
                        _ => Vec::new(),
                    };
                }
            }
        }
        // Generate a new block.
        let (block, digest) = async {
            Block::new(
                qc,
                tc,
                self.name,
                round,
                /* payload */ payload,
                txs,
                self.signature_service.clone(),
                self.mode,
            ).await
        }.instrument(tracing::trace_span!("build_block")).await;
        #[cfg(feature = "benchmark")]
        {
            if !self.mempool {
                let size = block.txs.iter().map(|x| x.len()).sum::<usize>();
                // Look for sample txs (they all start with 0) and gather their txs id (the next 8 bytes).
                let tx_ids: Vec<_> = block
                    .txs
                    .iter()
                    .filter(|tx| tx[0] == 0u8 && tx.len() > 8)
                    .filter_map(|tx| tx[1..9].try_into().ok())
                    .collect();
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
        }

        if !block.payload.is_empty() || !block.txs.is_empty() {
            info!("Created {}", block);

            #[cfg(feature = "benchmark")]
            if self.mempool {
                for x in &block.payload {
                    // NOTE: This log entry is used to compute performance.
                    info!("Created {} -> {:?}", block, x);
                }
            } else {
                info!("Created {} -> {:?}", block, &digest);
            }
        }
        debug!("Created {}: {:?}", digest, block);

        // Broadcast our new block.
        debug!("Broadcasting {}: {:?}", digest, block);
        let (names, addresses): (Vec<_>, Vec<_>) = self
            .committee
            .broadcast_addresses(&self.name)
            .iter()
            .cloned()
            .unzip();
        let (handles, sentHandlers) = async {
            if self.mode == Mode::Normal {
                let message = bincode::serialize(&ConsensusMessage::Propose(block.clone()))
                    .expect("Failed to serialize block");
                self
                    .network
                    .broadcast(addresses, Bytes::from(message))
                    .await
            } else {
            self.sealAndSendToMany(&ConsensusMessage::Propose(block.clone()), self.committee.broadcast_addresses(&self.name), digest.clone()).await
            }
        }.instrument(tracing::trace_span!("broadcast_block")).await;
        Core::store_block(&self.store, &block, digest.clone(), false).await;

        // Send our block to the core for processing.
        async {
            self.tx_loopback
                .send(((block, digest.clone()), self.name))
                .await
                .expect("Failed to send block");
        }.instrument(tracing::trace_span!("loopback_send")).await;

        // Control system: Wait for 2f+1 nodes to acknowledge our block before continuing.
        let mut wait_for_quorum: FuturesUnordered<_> = names
            .into_iter()
            .zip(handles.into_iter())
            .map(|(name, handler)| {
                let stake = self.committee.stake(&name);
                Self::waiter(handler, stake)
            })
            .collect();

        async {
            let waitNow = std::time::Instant::now();
            let mut total_stake = self.committee.stake(&self.name);
            while let Some(stake) = wait_for_quorum.next().await {
                total_stake += stake;
                if total_stake >= self.committee.quorum_threshold() {
                    crypto::metrics::addPropose(now.elapsed());
                    crypto::metrics::addQuorumWait(waitNow.elapsed());
                    break;
                }
            }
        }.instrument(tracing::trace_span!("wait_quorum")).await;
        let mut allSent: FuturesUnordered<_> = sentHandlers.into_iter().collect();
        tokio::spawn(async move {
            tokio::select! {
                _ = async { tokio::join!(async {while let Some(_) = wait_for_quorum.next().await {}},
                        async {while let Some(_) = allSent.next().await {}}) } => (),
                () = sleep(Duration::from_millis(500)) => (),
            }
            if !wait_for_quorum.is_empty() || !allSent.is_empty() {
                warn!("Dissemination for digest {:?} timed out after 500ms. {} allSent{}", digest, wait_for_quorum.len(), allSent.len());
            } else {
                debug!("Dissemination for digest {:?} finished completely.", digest);
            }
        });
    }

    #[instrument(level = "trace", skip_all)]
    async fn sealAndSendToMany(&mut self, message: &ConsensusMessage, recipients: Vec<(PublicKey, SocketAddr)>, digest: Digest) -> (Vec<CancelHandler>, Vec<SentHandler>) {
        let mut handles = Vec::with_capacity(recipients.len());
        let mut sentHandlers = Vec::with_capacity(recipients.len());
        let bytes = Bytes::from(bincode::serialize(message).expect("Failed to serialize envelope"));
        let envelopes = recipients.into_iter().map(|(recipientName, address)| (address, frame(&bytes, &self.macService, Some(&recipientName), self.name, Some(digest.0)).unwrap())).collect::<Vec<_>>();
        for (address, envelope) in envelopes {
            let (handle, sentHandler) = self.network.send(address, envelope).await;
            handles.push(handle);
            sentHandlers.push(sentHandler);
        }
        (handles, sentHandlers)
    }

    async fn run(&mut self) {
        loop {
            tokio::select! {
                Some(digest) = self.rx_mempoolMempool.recv() => {
                    //if self.buffer.len() < 155 {
                        self.bufferMempool.insert(digest);
                    //}
                },
                Some(digest) = self.rx_mempool.recv() => {
                    self.buffer.push_back(digest);
                },
                Some(message) = self.rx_message.recv() => match message {
                    ProposerMessage::Make(round, qc, tc) => self.make_block(round, qc, tc).await,
                    ProposerMessage::Cleanup(digests) => { //self.mempool
                        for x in &digests {
                            self.bufferMempool.remove(x);
                        }
                    }
                    ProposerMessage::RebundleMempool(digest) => {
                        let block = Speculor::getBlock(&self.store, &digest, false).await;
                        let digests = block.payload;
                        for x in digests {
                            self.bufferMempool.insert(x);
                        }
                    },
                    ProposerMessage::Rebundle(digest) => {
                        let block = Speculor::getBlock(&self.store, &digest, false).await;
                        let digests = block.txs;
                        self.buffer.push_front(MempoolMessage::Batch(digests));
                    }
                }
            }
        }
    }
}
