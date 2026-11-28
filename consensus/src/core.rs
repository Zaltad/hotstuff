#![deny(unused_must_use)]
use crate::aggregator::Aggregator;
use crate::config::{Committee, Parameters};
use crate::consensus::{ConsensusMessage, Round};
use crate::speculor::{createEnvelope, sealAndSendToMany};
use crate::error::{ConsensusError, ConsensusResult};
use crate::leader::LeaderElector;
use crate::mempool::MempoolDriver;
use crate::messages::{Block, Timeout, Vote, QC, TC, LightBlock};
use crate::proposer::ProposerMessage;
use crate::synchronizer::Synchronizer;
use crate::timer::Timer;
use async_recursion::async_recursion;
use bytes::Bytes;
use crypto::Hash as _;
use crypto::{PublicKey, SignatureService, Digest, MacService};
use tracing::{debug, error, info, warn, instrument};
use network::SimpleSender;
use std::cmp::max;
use std::collections::VecDeque;
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};
use rand::Rng;
use std::convert::TryInto as _;
use ed25519_dalek::{Digest as _, Sha512};
use mempool::Mode;
use std::time::Duration;

#[cfg(test)]
#[path = "tests/core_tests.rs"]
pub mod core_tests;

pub struct Core {
    name: PublicKey,
    committee: Committee,
    store: Store,
    signature_service: SignatureService,
    macService: MacService,
    leader_elector: LeaderElector,
    mempool_driver: MempoolDriver,
    synchronizer: Synchronizer,
    rx_message: Receiver<ConsensusMessage>,
    rx_loopback: Receiver<((Block, Digest), PublicKey)>,
    tx_proposer: Sender<ProposerMessage>,
    tx_commit: Sender<Block>,
    round: Round,
    last_voted_round: Round,
    preferred_round: Round,
    last_committed_round: Round,
    high_qc: QC,
    timer: Timer,
    parameters: Parameters,
    aggregator: Aggregator,
    network: SimpleSender,
    faulty: bool,
    mempool: bool,
    mode: Mode,
}

impl Core {
    #[allow(clippy::too_many_arguments)]
    pub fn spawn(
        name: PublicKey,
        committee: Committee,
        signature_service: SignatureService,
        macService: MacService,
        store: Store,
        leader_elector: LeaderElector,
        mempool_driver: MempoolDriver,
        synchronizer: Synchronizer,
        parameters: Parameters,
        rx_message: Receiver<ConsensusMessage>,
        rx_loopback: Receiver<((Block, Digest), PublicKey)>,
        tx_proposer: Sender<ProposerMessage>,
        tx_commit: Sender<Block>,
        faulty: bool,
        mempool: bool,
        mode: Mode,
        delay: Duration
    ) {
        tokio::spawn(async move {
            Self {
                name,
                committee: committee.clone(),
                signature_service,
                macService,
                store,
                leader_elector,
                mempool_driver,
                synchronizer,
                rx_message,
                rx_loopback,
                tx_proposer,
                tx_commit,
                round: 1,
                last_voted_round: 0,
                preferred_round: 0,
                last_committed_round: 0,
                high_qc: QC::genesis(),
                timer: Timer::new(parameters.timeout_delay),
                parameters,
                aggregator: Aggregator::new(committee),
                network: SimpleSender::new(delay),
                faulty,
                mempool,
                mode,
            }
            .run()
            .await
        });
    }

    #[instrument(level = "trace", skip_all)]
    pub async fn store_block(store: &Store, block: &Block, digest: Digest, permanent: bool) {
        let mut key = digest.to_vec();
        if !permanent {
            key.push(0x01);
        }
        let value = bincode::serialize(block).expect("Failed to serialize block");
        store.write(key, value, true).await;
    }

    fn increase_last_voted_round(&mut self, target: Round) {
        self.last_voted_round = max(self.last_voted_round, target);
    }

    fn update_preferred_round(&mut self, b1: &Block) {
        if self.preferred_round < b1.round {
            self.preferred_round = b1.round;
        }
    }

    async fn make_vote(&mut self, block: &Block, digest: Digest) -> Option<Vote> {
        // Check if we can vote for this block.
        let safety_rule_1 = block.round > self.last_voted_round;
        // let mut safety_rule_2 = block.qc.round + 1 == block.round;
        // if let Some(ref tc) = block.tc {
        //     let mut can_extend = tc.round + 1 == block.round;
        //     can_extend &= block.qc.round >= *tc.high_qc_rounds().iter().max().expect("Empty TC");
        //     safety_rule_2 |= can_extend;
        // }
        // if !(safety_rule_1 && safety_rule_2) {
        //     return None;
        // }
        let safety_rule_2 = block.qc.round >= self.preferred_round;
        if !(safety_rule_1 && safety_rule_2) {
            return None;
        }

        // Ensure we won't vote for contradicting blocks.
        self.increase_last_voted_round(block.round);
        // TODO [issue #15]: Write to storage preferred_round and last_voted_round.
        Some(Vote::new(&LightBlock::from(block, digest), self.name, self.signature_service.clone(), self.corrupt(0.5)).await)
    }

    async fn commit(&mut self, block: Block, digest: Digest) -> ConsensusResult<()> {
        if self.last_committed_round >= block.round {
            return Ok(());
        }

        // Ensure we commit the entire chain. This is needed after view-change.
        let mut to_commit = VecDeque::new();
        let round = block.round;
        to_commit.push_back((block, digest));
        while self.last_committed_round + 1 < to_commit.front().unwrap().0.round {
            let (block, digest) = to_commit.pop_front().unwrap();
            let (ancestor, block) = self
                .synchronizer
                .get_parent_block(block, digest.clone(), None)
                .await?
                .expect("We should have all the ancestors by now");
            to_commit.push_front((block, digest));
            to_commit.push_front(ancestor);
        }

        // Save the last committed block.
        self.last_committed_round = round;

        // Send all the newly committed blocks to the node's application layer.
        while let Some((block, digest)) = to_commit.pop_front() {
            if !block.payload.is_empty() || !block.txs.is_empty() {
                info!("Committed {}", block);

                #[cfg(feature = "benchmark")]
                if self.mempool {
                    for x in &block.payload {
                        // NOTE: This log entry is used to compute performance.
                        info!("Committed {} -> {:?}", block, x);
                    }
                } else {
                    info!("Committed {} -> {:?}", block, &digest);
                }
            }
            debug!("Committed {}: {:?}", digest, block);
            if let Err(e) = self.tx_commit.send(block).await {
                warn!("Failed to send block through the commit channel: {}", e);
            }
        }
        Ok(())
    }

    fn update_high_qc(&mut self, qc: &QC) {
        if qc.round > self.high_qc.round {
            self.high_qc = qc.clone();
        }
    }

    async fn local_timeout_round(&mut self) -> ConsensusResult<()> {
        warn!("Timeout reached for round {}", self.round);

        // Increase the last voted round.
        self.increase_last_voted_round(self.round);

        // Make a timeout message.
        let (timeout, _) = Timeout::new(
            if self.corrupt(0.5) {
                self.high_qc.clone().corruptSignature()
            } else {
                self.high_qc.clone()
            },
            self.round,
            self.name,
            self.signature_service.clone(),
        )
        .await;
        debug!("Created {:?}", timeout);

        // Reset the timer.
        self.timer.reset();

        // Broadcast the timeout message.
        debug!("Broadcasting {:?}", timeout);
        if self.mode == Mode::Speculor && self.faulty {
            sealAndSendToMany(&ConsensusMessage::Timeout(timeout.clone()), self.committee.broadcast_addresses(&self.name), &self.macService, self.name, &mut self.network).await;
        } else {
            let addresses = self
                .committee
                .broadcast_addresses(&self.name)
                .into_iter()
                .map(|(_, x)| x)
                .collect();
            let message = bincode::serialize(&ConsensusMessage::Timeout(timeout.clone()))
                .expect("Failed to serialize timeout message");
            self.network
                .broadcast(addresses, Bytes::from(message))
                .await;
        }

        // Process our message.
        self.handle_timeout(&timeout).await
    }

    #[async_recursion]
    async fn handle_vote(&mut self, vote: &Vote) -> ConsensusResult<()> {
        debug!("Processing {:?}", vote);
        if vote.round < self.round {
            return Ok(());
        }
        debug!("Verify {:?}", vote);

        // Ensure the vote is well formed.
        vote.verify(&self.committee, self.parameters.verify)?;

        // Add the new vote to our aggregator and see if we have a quorum.
        if let Some(qc) = self.aggregator.add_vote(vote.clone())? {
            debug!("Assembled {:?}", qc);

            // Process the QC.
            self.process_qc(&qc).await;

            // Make a new block if we are the next leader.
            if self.name == self.leader_elector.get_leader(self.round) {
                self.generate_proposal(None).await;
            }
        }
        Ok(())
    }

    async fn handle_timeout(&mut self, timeout: &Timeout) -> ConsensusResult<()> {
        debug!("Processing {:?}", timeout);
        if timeout.round < self.round {
            return Ok(());
        }

        // Ensure the timeout is well formed.
        timeout.verifyConditional(&self.committee, if self.faulty {
            false
        } else {
            true
        })?;

        // Process the QC embedded in the timeout.
        self.process_qc(&timeout.high_qc).await;

        // Add the new vote to our aggregator and see if we have a quorum.
        if let Some(tc) = self.aggregator.add_timeout(timeout.clone())? {
            warn!("Assembled {:?}", tc);

            // Try to advance the round.
            self.advance_round(tc.round).await;

            // Broadcast the TC.
            debug!("Broadcasting {:?}", tc);
            if self.mode == Mode::Speculor && self.faulty {
                sealAndSendToMany(&ConsensusMessage::TC(tc.clone()), self.committee.broadcast_addresses(&self.name), &self.macService, self.name, &mut self.network).await;
            } else {
                let addresses = self
                    .committee
                    .broadcast_addresses(&self.name)
                    .into_iter()
                    .map(|(_, x)| x)
                    .collect();
                let message = bincode::serialize(&ConsensusMessage::TC(tc.clone()))
                    .expect("Failed to serialize timeout certificate");
                self.network
                    .broadcast(addresses, Bytes::from(message))
                    .await;
            }

            // Make a new block if we are the next leader.
            if self.name == self.leader_elector.get_leader(self.round) {
                self.generate_proposal(Some(tc)).await;
            }
        }
        Ok(())
    }

    #[async_recursion]
    async fn advance_round(&mut self, round: Round) {
        if round < self.round {
            return;
        }
        // Reset the timer and advance round.
        self.timer.reset();
        self.round = round + 1;
        debug!("Moved to round {}", self.round);

        // Cleanup the vote aggregator.
        self.aggregator.cleanup(&self.round);
    }

    #[async_recursion]
    async fn generate_proposal(&mut self, tc: Option<TC>) {
        self.tx_proposer
            .send(ProposerMessage::Make(self.round, if self.corrupt(0.5) {
                self.high_qc.clone().corruptSignature()
            } else {
                self.high_qc.clone()
            }, tc))
            .await
            .expect("Failed to send message to proposer");
    }

    async fn cleanup_proposer(&mut self, b0: &Block, b1: &Block, b2: &Block, block: &Block) {
        let digests = b0
            .payload
            .iter()
            .cloned()
            .chain(b1.payload.iter().cloned())
            .chain(b2.payload.iter().cloned())
            .chain(block.payload.iter().cloned())
            .collect();
        self.tx_proposer
            .send(ProposerMessage::Cleanup(digests))
            .await
            .expect("Failed to send message to proposer");
    }

    async fn process_qc(&mut self, qc: &QC) {
        self.advance_round(qc.round).await;
        self.update_high_qc(qc);
    }

    #[async_recursion]
    async fn process_block(&mut self, block: Block, sender: PublicKey, digest: Digest) -> ConsensusResult<()> {
        debug!("Processing {:?} {}: {:?}", block.author != sender, digest, block);

        // Let's see if we have the last three ancestors of the block, that is:
        //      b0 <- |qc0; b1| <- |qc1; block| / b0 <- |qc0; b1| <- |qc1; b2| <- |qc2; block|
        // If we don't, the synchronizer asks for them to other nodes. It will
        // then ensure we process all three ancestors in the correct order, and
        // finally make us resume processing this block.
        let (((b0, d0), block), (b1, _), (b2, _)) = match self.synchronizer.get_ancestors(block, digest.clone(), sender).await? {
            Some(ancestors) => ancestors,
            None => {
                debug!("Processing of {} suspended: missing parent", digest);
                return Ok(());
            }
        };

        // Store the block only if we have already processed all its ancestors.
        Core::store_block(&self.store, &block, digest.clone(), true).await;

        if self.mempool {
            self.cleanup_proposer(&b0, &b1, &b2, &block).await;
        }

        // Check if we can commit the head of the 3-chain.
        // Note that we commit blocks only if we have all its ancestors.
        let mut commit_rule = b0.round + 1 == b1.round;
        commit_rule &= b1.round + 1 == b2.round;
        if commit_rule {
            if self.mempool {
                self.mempool_driver.cleanup(b0.round).await;
            }
            self.commit(b0, d0).await?;
        }
        self.update_preferred_round(&b1);

        // Ensure the block's round is as expected.
        // This check is important: it prevents bad leaders from producing blocks
        // far in the future that may cause overflow on the round number.
        if block.round != self.round {
            return Ok(());
        }

        // See if we can vote for this block.
        if let Some(vote) = self.make_vote(&block, digest).await {
            debug!("Created {:?}", vote);
            let next_leader = self.leader_elector.get_leader(self.round + 1);
            if next_leader == self.name {
                self.handle_vote(&vote).await?;
            } else {
                debug!("Sending {:?} to {}", vote, next_leader);
                let address = self
                    .committee
                    .address(&next_leader)
                    .expect("The next leader is not in the committee");
                let message = if self.mode == Mode::Speculor && self.faulty {
                    createEnvelope(ConsensusMessage::Vote(vote), &next_leader, &self.macService, self.name)
                } else {
                    Bytes::from(bincode::serialize(&ConsensusMessage::Vote(vote))
                        .expect("Failed to serialize vote"))
                };

                self.network.send(address, message).await;
            }
        }
        Ok(())
    }

    async fn handle_proposal(&mut self, block: Block, sender: PublicKey, digest: Digest) -> ConsensusResult<()> {
        // Ensure the block proposer is the right leader for the round.
        ensure!(
            block.author == self.leader_elector.get_leader(block.round),
            ConsensusError::WrongLeader {
                digest,
                leader: block.author,
                round: block.round
            }
        );

        // Check the block is correctly formed.
        block.verify(&self.committee, self.parameters.verify, &digest)?;

        // Process the QC. This may allow us to advance round.
        self.process_qc(&block.qc).await;

        // Process the TC (if any). This may also allow us to advance round.
        if let Some(ref tc) = block.tc {
            self.advance_round(tc.round).await;
        }

        // Let's see if we have the block's data. If we don't, the mempool
        // will get it and then make us resume processing this block.
        if self.mempool && !self.mempool_driver.verify(block.clone(), digest.clone(), sender).await? {
            debug!("Processing of {} suspended: missing payload", digest);
            return Ok(());
        }

        // All check pass, we can process this block.
        self.process_block(block, sender, digest).await
    }

    async fn handle_tc(&mut self, tc: TC) -> ConsensusResult<()> {
        tc.verifyConditional(&self.committee, if self.faulty {
            false
        } else {
            true
        })?;
        if tc.round < self.round {
            return Ok(());
        }
        self.advance_round(tc.round).await;
        if self.name == self.leader_elector.get_leader(self.round) {
            self.generate_proposal(Some(tc)).await;
        }
        Ok(())
    }

    fn corrupt(&self, probability: f64) -> bool {
        self.faulty && rand::thread_rng().gen_bool(probability)
    }

    pub async fn run(&mut self) {
        // Upon booting, generate the very first block (if we are the leader).
        // Also, schedule a timer in case we don't hear from the leader.
        self.timer.reset();
        if self.name == self.leader_elector.get_leader(self.round) {
            self.generate_proposal(None).await;
        }

        // This is the main loop: it processes incoming blocks and votes,
        // and receive timeout notifications from our Timeout Manager.
        loop {
            let step: u64;
            let result = tokio::select! {
                Some(message) = self.rx_message.recv() => {
                    let now = std::time::Instant::now();
                    let res = match message {
                        ConsensusMessage::ProposeDigest(block, digest, sender) => self.handle_proposal(block, sender, digest).await,
                        ConsensusMessage::SyncReplyDigest(block, digest, sender) => self.handle_proposal(block, sender, digest).await,
                        ConsensusMessage::Vote(vote) => self.handle_vote(&vote).await,
                        ConsensusMessage::Timeout(timeout) => self.handle_timeout(&timeout).await,
                        ConsensusMessage::TC(tc) => self.handle_tc(tc).await,
                        _ => panic!("Unexpected protocol message")
                    };
                    step = now.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    res
                },
                Some(((block, digest), sender)) = self.rx_loopback.recv() => {
                    let now = std::time::Instant::now();
                    let res = self.process_block(block, sender, digest).await;
                    step = now.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    res
                },
                () = &mut self.timer => {
                    let now = std::time::Instant::now();
                    let res = self.local_timeout_round().await;
                    step = now.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    res
                },
            };
            crypto::metrics::addConsensusNs(step);
            match result {
                Ok(()) => (),
                Err(ConsensusError::StoreError(e)) => error!("{}", e),
                Err(ConsensusError::SerializationError(e)) => error!("Store corrupted. {}", e),
                Err(e) => warn!("{}", e),
            }
        }
    }
}
