use crate::config::{Committee, Parameters};
use crate::core::Core;
use crate::speculor::Speculor;
use crate::error::ConsensusError;
use crate::helper::Helper;
use crate::leader::LeaderElector;
use crate::mempool::MempoolDriver;
use crate::messages::{Block, Timeout, Vote, TC};
use crate::proposer::Proposer;
use crate::synchronizer::Synchronizer;
use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use crypto::{Digest, PublicKey, SignatureService, MacService};
use futures::SinkExt as _;
use tracing::{info, warn};
use mempool::{ConsensusMempoolMessage, MempoolMessage};
use network::{MessageHandler, Receiver as NetworkReceiver, Writer};
use serde::{Deserialize, Serialize};
use std::error::Error;
use store::Store;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use std::convert::TryInto;
use tokio::sync::oneshot;
use crypto::Hash as _;
use tracing::instrument;
use bytes::BytesMut;
use ed25519_dalek::{Digest as _, Sha512};
use mempool::Mode;
use std::time::Duration;

#[cfg(test)]
#[path = "tests/consensus_tests.rs"]
pub mod consensus_tests;

/// The default channel capacity for each channel of the consensus.
pub const CHANNEL_CAPACITY: usize = 1_000;

/// The consensus round number.
pub type Round = u64;

#[derive(Serialize, Deserialize, Debug)]
pub enum ConsensusMessage {
    Propose(Block),
    ProposeDigest(Block, Digest, PublicKey),
    SyncReply(Block),
    SyncReplyDigest(Block, Digest, PublicKey),
    Vote(Vote),
    Timeout(Timeout),
    TC(TC),
    SyncRequest(Digest, PublicKey),
}

#[instrument(level = "trace", skip_all)]
pub fn frame(payload: &[u8], macService: &MacService, peerOpt: Option<&PublicKey>, sender: PublicKey, digestOpt: Option<[u8; 32]>) -> Result<Bytes, ConsensusError> {
    let mac = if let Some(peer) = peerOpt {
        let digest = digestOpt.unwrap_or_else(|| Digest(
            Sha512::digest(payload).as_slice()[..32]
                .try_into()
                .unwrap(),
        ).0);
        Some(macService.tag(peer, &digest).ok_or(ConsensusError::MissingMacKey(*peer))?)
    } else {
        None
    };
    let mut buf = BytesMut::with_capacity(1 + payload.len() + 64);
    buf.put_u8(mac.is_some() as u8);
    if let Some(tag) = mac {
        buf.extend_from_slice(&sender.0);
        buf.extend_from_slice(&tag);
    }
    buf.extend_from_slice(payload);
    Ok(buf.freeze())
}

#[instrument(level = "trace", skip_all)]
fn unframe(bytes: Bytes) -> Option<(Bytes, Option<(PublicKey, [u8; 32])>)> {
    let flag = *bytes.first()?;
    if flag == 0 {
        return Some((bytes.slice(1..), None));
    }
    let senderBytes: &[u8; 32] = bytes.get(1..33)?.try_into().ok()?;
    let sender = PublicKey(*senderBytes);
    let tag: &[u8; 32] = bytes.get(33..65)?.try_into().ok()?;
    let payload = bytes.slice(65..);
    Some((payload, Some((sender, *tag))))
}

impl ConsensusMessage {
    pub fn requiresMac(&self) -> bool {
        matches!(self, ConsensusMessage::Propose(_) | ConsensusMessage::SyncReply(_) | ConsensusMessage::Vote(_) | ConsensusMessage::Timeout(_))
    }
}

pub struct Consensus;

impl Consensus {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        parameters: Parameters,
        signature_service: SignatureService,
        macService: MacService,
        store: Store,
        rx_mempoolMempool: Receiver<Digest>,
        rx_mempool: Receiver<MempoolMessage>,
        tx_mempool: Sender<ConsensusMempoolMessage>,
        tx_commit: Sender<Block>,
        mempoolStore: Store,
        faulty: bool,
        mode: Mode,
        delay: Duration,
    ) {
        // NOTE: This log entry is used to compute performance.
        parameters.log(&committee, &name);

        let (tx_consensus, rx_consensus) = channel(CHANNEL_CAPACITY);
        let (tx_loopback, rx_loopback) = channel(CHANNEL_CAPACITY);
        let (tx_proposer, rx_proposer) = channel(CHANNEL_CAPACITY);
        let (tx_helper, rx_helper) = channel(CHANNEL_CAPACITY);
        let (txPendingQuery, rxPendingQuery) = channel(CHANNEL_CAPACITY);
        let (txQueued, rxQueued) = channel(CHANNEL_CAPACITY);

        // Spawn the network receiver.
        let mut address = committee
            .address(&name)
            .expect("Our public key is not in the committee");
        address.set_ip("0.0.0.0".parse().unwrap());
        NetworkReceiver::spawn(
            address,
            /* handler */
            ConsensusReceiverHandler {
                tx_consensus,
                tx_helper,
                macService: macService.clone(),
                txPendingQuery: txPendingQuery.clone(),
                txQueued: txQueued.clone(),
                mode,
                faulty,
            },
        );
        info!(
            "Node {} listening to consensus messages on {}",
            name, address
        );

        // Make the leader election module.
        let leader_elector = LeaderElector::new(committee.clone());

        // Make the mempool driver.
        let mempool_driver = MempoolDriver::new(mempoolStore.clone(), tx_mempool, tx_loopback.clone());

        // Make the synchronizer.
        let synchronizer = Synchronizer::new(
            name,
            committee.clone(),
            store.clone(),
            tx_loopback.clone(),
            parameters.sync_retry_delay,
            macService.clone(),
            rxPendingQuery,
            rxQueued,
            mode,
            parameters.grace,
            delay
        );

        // Spawn the consensus core.
        let mempool = parameters.mempool;
        if mode == Mode::Speculor && !faulty {
            Speculor::spawn(
                name,
                committee.clone(),
                signature_service.clone(),
                macService.clone(),
                store.clone(),
                leader_elector,
                mempool_driver,
                synchronizer,
                parameters,
                /* rx_message */ rx_consensus,
                rx_loopback,
                tx_proposer,
                tx_commit,
                mempool,
                delay
            );
        } else {
            Core::spawn(
                name,
                committee.clone(),
                signature_service.clone(),
                macService.clone(),
                store.clone(),
                leader_elector,
                mempool_driver,
                synchronizer,
                parameters,
                /* rx_message */ rx_consensus,
                rx_loopback,
                tx_proposer,
                tx_commit,
                faulty,
                mempool,
                mode,
                delay
            );
        }

        // Spawn the block proposer.
        Proposer::spawn(
            name,
            committee.clone(),
            signature_service,
            macService.clone(),
            rx_mempoolMempool,
            rx_mempool,
            /* rx_message */ rx_proposer,
            tx_loopback,
            mode,
            mempool,
            store.clone(),
            delay
        );

        // Spawn the helper module.
        Helper::spawn(committee, store, /* rx_requests */ rx_helper, macService.clone(), name, mode, delay);
    }
}

/// Defines how the network receiver handles incoming primary messages.
#[derive(Clone)]
struct ConsensusReceiverHandler {
    tx_consensus: Sender<ConsensusMessage>,
    tx_helper: Sender<(Digest, PublicKey)>,
    macService: MacService,
    txPendingQuery: Sender<(Digest, oneshot::Sender<bool>)>,
    txQueued: Sender<Digest>,
    mode: Mode,
    faulty: bool,
}

struct NetworkDispatchGuard {
    start: std::time::Instant,
    excluded: std::time::Duration,
}

impl Drop for NetworkDispatchGuard {
    fn drop(&mut self) {
        crypto::metrics::addNetwork(self.start.elapsed().saturating_sub(self.excluded));
    }
}

#[async_trait]
impl MessageHandler for ConsensusReceiverHandler {
    #[instrument(level = "trace", skip_all)]
    async fn dispatch(&self, writer: &mut Writer, serialized: Bytes) -> Result<(), Box<dyn Error>> {
        // let mut guard = NetworkDispatchGuard {
        //     start: std::time::Instant::now(),
        //     excluded: std::time::Duration::ZERO,
        // };
        let mut payload: Bytes = Bytes::default();
        let mut sender: Option<(PublicKey, [u8; 32])> = None;
        let message: ConsensusMessage = if self.mode == Mode::Normal {
            bincode::deserialize(&serialized).map_err(ConsensusError::SerializationError)?
        } else {
            (payload, sender) = match unframe(serialized) {
                Some(ok) => ok,
                None => return Ok(()),
            };
            bincode::deserialize(&payload).map_err(ConsensusError::SerializationError)?
        };

        if (self.mode == Mode::Speculor && !self.faulty) && message.requiresMac() && sender.is_none() {
            warn!("sender.is_none()");
            return Ok(());
        }

        match message {
        // Deserialize and parse the message.
            message @ (ConsensusMessage::Propose(..) | ConsensusMessage::SyncReply(..)) => {
                let now = std::time::Instant::now();
                // Reply with an ACK.
                let _ = writer.send(Bytes::from("Ack")).await;
                crypto::metrics::addNetwork(now.elapsed());
                match &message {
                    ConsensusMessage::Propose(block) | ConsensusMessage::SyncReply(block) => {
                        assert!(block.txs.is_empty() || block.payload.is_empty(), "!txs.is_empty() && !payload.is_empty()");
                        let digest = block.digest(self.mode == Mode::Speculor);
                        let mut author = block.author;
                        if self.mode == Mode::Speculor && !self.faulty {
                            if let Some((sender, tag)) = sender {
                                if !self.macService.verify(&sender, &digest.0, &tag) {
                                    warn!("!self.macService.verify");
                                    return Ok(());
                                }
                                if sender != block.author {
                                    if matches!(message, ConsensusMessage::Propose(_)) {
                                        warn!("Dropping Propose {}: mac sender {} != block author {}",digest, sender, block.author);
                                        return Ok(());
                                    }
                                    //Not sent directly by its author - only acceptable if it's a relayed reply to a SyncRequest we actually issued.
                                    let (txReply, rxReply) = oneshot::channel();
                                    let expected = match self.txPendingQuery.send((digest.clone(), txReply)).await {
                                        Ok(()) => rxReply.await.unwrap_or(false),
                                        Err(_) => false,
                                    };
                                    if !expected {
                                        log::warn!("Dropping block {}: sender {} != author {} and no matching sync request", digest, sender, block.author);
                                        return Ok(());
                                    }
                                }
                                author = sender;
                            }
                        }
                        let _ = self.txQueued.send(digest.clone()).await;

                        // Pass the message to the consensus core.
                        self.tx_consensus
                            .send(match message {
                                ConsensusMessage::Propose(block) => ConsensusMessage::ProposeDigest(block, digest, author),
                                ConsensusMessage::SyncReply(block) => ConsensusMessage::SyncReplyDigest(block, digest, author),
                                _ => message,
                            })
                            .await
                            .expect("Failed to consensus message")
                    },
                    _ => { },
                }
            },
            message => {
                if self.mode == Mode::Speculor && !self.faulty {
                    if let Some((sender, tag)) = sender {
                        let digest = Digest(
                            Sha512::digest(&payload).as_slice()[..32]
                                .try_into()
                                .unwrap(),
                        );
                        if !self.macService.verify(&sender, &digest.0, &tag) {
                            warn!("!self.macService.verify");
                            return Ok(());
                        }
                        match &message {
                            ConsensusMessage::Vote(vote) => {
                                if sender != vote.author {
                                    warn!("Dropping Vote {}: mac sender {} != vote author {}",digest, sender, vote.author);
                                    return Ok(());
                                }
                            },
                            _ => {}
                        }
                    }
                }

                match message {
                    ConsensusMessage::SyncRequest(missing, origin) => self
                        .tx_helper
                        .send((missing, origin))
                        .await
                        .expect("Failed to send consensus message"),
                    message => self
                        .tx_consensus
                        .send(message)
                        .await
                        .expect("Failed to consensus message"),
                }
            },
        }
        Ok(())
    }
}
