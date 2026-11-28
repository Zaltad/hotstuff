#![deny(unused_must_use)]
use crate::aggregator::Aggregator;
use crate::config::{Committee, Parameters};
use crate::consensus::{ConsensusMessage, Round, frame};
use crate::error::{ConsensusError, ConsensusResult};
use crate::leader::LeaderElector;
use crate::mempool::MempoolDriver;
use crate::messages::{Block, Timeout, Vote, QC, TC, ToVerify, Verifiable, Verified, Status, Dependent, LightBlock, LightQC};
use crate::proposer::ProposerMessage;
use crate::synchronizer::Synchronizer;
use crate::timer::Timer;
use async_recursion::async_recursion;
use bytes::Bytes;
use crypto::Hash as _;
use crypto::{PublicKey, SignatureService, Signature, Digest, MacService};
use tracing::{debug, error, info, warn, instrument};
use network::SimpleSender;
use std::cmp::max;
use std::collections::VecDeque;
use store::Store;
use tokio::sync::mpsc::{Receiver, Sender};
use flume;
use std::collections::{HashMap, HashSet, BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::mem;
use std::net::SocketAddr;
#[cfg(feature = "benchmark")]
use std::convert::TryInto as _;
use ed25519_dalek::{Digest as _, Sha512};
use std::time::{Duration, Instant};
use crate::core::Core;

#[cfg(test)]
#[path = "tests/core_tests.rs"]
pub mod core_tests;

type RoundBlock = (Round, Digest);

pub struct Speculor {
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
    mempool: bool,
    genesis: Digest,
    verifyCh: flume::Sender<ToVerify>,
    verifiedTx: flume::Sender<Verified>,
    verifiedRx: flume::Receiver<Verified>,

    bLock: (RoundBlock, RoundBlock),
    bLocks: BTreeMap<Round, HashSet<(RoundBlock, RoundBlock)>>,
    commits: BTreeMap<Round, HashSet<(Digest, RoundBlock)>>, //, child block
    votes: BTreeMap<Round, BTreeMap<Round, HashSet<Digest>>>, //round, qc.round
    lastVoted: BTreeMap<Round, Digest>,
    highQcs: BTreeMap<Round, HashSet<Digest>>,
    verification: HashMap<Round, HashMap<Dependent, Status>>,
    obligations: HashMap<Dependent, VecDeque<(Round, Dependent, Option<LightQC>)>>, //children, 1st level

    blacklist: HashSet<PublicKey>,
    voted: BTreeMap<Round, HashSet<Digest>>,
    proposed: BTreeSet<Round>,
    outstanding: u64,
    blame: HashMap<PublicKey, HashSet<PublicKey>>,
    // parentLinks: HashMap<Digest, (Round, Digest)> //blockDigest->(parentRound, parentDigest)
    single: bool,
    specVote: Option<RoundBlock>,
    specLock: Option<(RoundBlock, RoundBlock)>,
}

impl Speculor {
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
        rx_loopback: Receiver<((Block, Digest), PublicKey)>, //sender
        tx_proposer: Sender<ProposerMessage>,
        tx_commit: Sender<Block>,
        mempool: bool,
        delay: Duration
    ) {
        let single = parameters.single;
        let verifyCh = spawnVerifyPool(parameters.vrf_threads, single);
        let (verifiedTx, verifiedRx) = flume::unbounded::<Verified>();
        let mut verification = HashMap::new();
        verification.entry(0).or_insert_with(HashMap::new).insert(Dependent::QC(LightQC::from(&QC::genesis())), Status::Valid);
        let genesis = Block::genesis();
        verification.entry(0).or_insert_with(HashMap::new).insert(Dependent::Block(genesis.digest(true)), Status::Chain);
        let mut voted = BTreeMap::new();
        voted.insert(0, HashSet::from([genesis.digest(true)]));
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
                verifyCh,
                verifiedTx,
                verifiedRx,
                verification,
                blacklist: HashSet::new(),
                highQcs: BTreeMap::new(),
                lastVoted: BTreeMap::new(),
                bLocks: BTreeMap::new(),
                votes: BTreeMap::new(),
                commits: BTreeMap::new(),
                bLock: ((genesis.round, genesis.digest(true)), (genesis.round, genesis.digest(true))),
                obligations: HashMap::new(),
                voted,
                proposed: BTreeSet::new(),
                mempool,
                genesis: QC::genesis().digestVotes(),
                outstanding: 0,
                blame: HashMap::new(),
                // parentLinks: HashMap::new(),
                single,
                specVote: None,
                specLock: None,
            }
            .run()
            .await
        });
    }

    #[instrument(level = "trace", skip_all)]
    async fn store_block(&self, block: &Block, digest: Digest) {
        Core::store_block(&self.store, block, digest.clone(), true).await; //TODO
        self.synchronizer.notifyStored(digest).await;
    }

    #[instrument(level = "trace", skip_all)]
    async fn storeQc(&mut self, qc: &QC) {
        let key = qc.digestVotes().to_vec();
        let value = bincode::serialize(qc).expect("Failed to serialize QC");
        self.store.write(key, value, true).await;
    }

    #[instrument(level = "trace", skip_all)]
    pub async fn getBlock(store: &Store, digest: &Digest, permanent: bool) -> Block {
        let mut key = digest.to_vec();
        if !permanent {
            key.push(0x01);
        }
        let bytes = store.read(key, true).await.expect("store.read").expect(format!("We should have {}", digest).as_str());
        bincode::deserialize(&bytes).expect("Failed to deserialize block")
    }

    #[instrument(level = "trace", skip_all)]
    async fn getQc(&self, digest: &Digest) -> QC {
        if *digest == self.genesis {
            return QC::genesis();
        }
        let bytes = self.store.read(digest.to_vec(), true).await.expect("store.read").expect(format!("We should have {}", digest).as_str());
        bincode::deserialize(&bytes).expect("Failed to deserialize QC")
    }

    fn increase_last_voted_round(&mut self, target: Round, blockOpt: Option<&Digest>) {
        if let Some(block) = blockOpt {
            self.lastVoted.insert(target, block.clone());
        }
        self.last_voted_round = max(self.last_voted_round, target);
    }

    fn update_preferred_round(&mut self, b1: &LightBlock, child: RoundBlock) {
        //can be considered only if after committed
        if b1.round > self.last_committed_round {
            //tip and lock are not known to be invalid
            if self.getVerification(&b1.round, &Dependent::Block(b1.digest.clone())) != Some(&Status::Invalid) &&
                self.getVerification(&child.0, &Dependent::Block(child.1.clone())) != Some(&Status::Invalid) {
                if self.single {
                    if self.preferred_round < b1.round {
                        self.specLock = Some(((b1.round, b1.digest.clone()), child)); //max, speculative lock (but not speculative, because has chain)
                    }
                } else {
                    let mut bLock = ((b1.round, b1.digest.clone()), child);
                    if self.preferred_round < b1.round {
                        self.preferred_round = b1.round;
                        mem::swap(&mut self.bLock, &mut bLock);
                    }
                    self.insertbLocks(bLock.0.0, bLock);
                }
            }
        }
    }

    fn safetyRule2(&self, block: &LightBlock) -> bool {
        let mut safety_rule_2 = block.qc.round + 1 == block.round; //QC from previous round
        if let Some(ref tc) = block.tc {
            let mut can_extend = tc.round + 1 == block.round; //TC from previous round
            // can_extend &= block.qc.round >= *tc.high_qc_rounds().iter().max().expect("Empty TC"); //QC >= TC highqc round
            safety_rule_2 |= can_extend;
        }
        safety_rule_2
    }

    async fn make_vote(&mut self, block: &LightBlock) -> ConsensusResult<Option<Vote>> {
        // Check if we can vote for this block.
        let safety_rule_1 = block.round > self.last_voted_round;
        if !(safety_rule_1 && self.safetyRule2(block)) {
            return Ok(None);
        }
        let safety_rule_2 = block.qc.round >= self.preferred_round;
        if !(safety_rule_1 && safety_rule_2) { //OK if =lockQC (ext)
            return Ok(None);
        }
        //don't vote for same round
        if self.voted.contains_key(&block.round) || self.round > block.round {
            return Ok(None);
        }

        // Ensure we won't vote for contradicting blocks.
        if self.parameters.one_ahead {
            // info!("BehindV {}", self.inspectUnverifiedChain(block.qc.round, self.qcParent(&LightQC::from(&block.qc))));
            // info!("VoteQueue {}", self.undeterminedCastVotes());
            self.waitForVerifications(Some(&block.qc), false).await?; //verify parent Chain
            if self.getVerification(&block.qc.round, &Dependent::Block(self.qcParent(&LightQC::from(&block.qc)))) == Some(&Status::Invalid) ||
                self.getVerification(&block.round, &Dependent::Block(block.digest.clone())) == Some(&Status::Invalid) {
                return Ok(None); //TODO should not include to delayed votes
            }
        }
        self.increase_last_voted_round(block.round, Some(&block.digest));
        self.voted.entry(block.round).or_insert_with(HashSet::new).insert(block.digest.clone());
        // TODO [issue #15]: Write to storage preferred_round and last_voted_round.
        if self.single {
            self.specVote = Some((block.round, block.digest.clone()));
        }
        Ok(Some(Vote::new(block, self.name, self.signature_service.clone(), false).await))
    }

    #[instrument(level = "trace", skip_all)]
    async fn commit(&mut self, blockHeaders: RoundBlock, child: RoundBlock, insert: bool) -> ConsensusResult<()> {
        let (round, digest) = blockHeaders;
        if self.last_committed_round >= round {
            return Ok(());
        }
        //Check if block to commit and child block chains are valid
        match (self.getVerification(&round, &Dependent::Block(digest.clone())), self.getVerification(&child.0, &Dependent::Block(child.1.clone()))) {
            (Some(&Status::Invalid), _) | (_, Some(&Status::Invalid)) => { return Ok(()); },
            (Some(&Status::Chain), Some(&Status::Chain)) => { }
            _ => {
                if insert {
                    self.insertCommits(round, digest, child);
                }
                return Ok(());
            },
        }

        // Ensure we commit the entire chain. This is needed after view-change.
        let mut to_commit = VecDeque::new();
        let block = Speculor::getBlock(&self.store, &digest, true).await;
        to_commit.push_back((block, digest));
        while self.last_committed_round + 1 < to_commit.front().unwrap().0.round { //sync parent.parent (self.last_committed_round + 1)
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
        self.verification.retain(|k, _| k >= &round); //keep committed Chain
        self.bLocks.retain(|k, _| k > &round);
        self.highQcs.retain(|k, _| k > &round);
        self.lastVoted.retain(|k, _| k > &round);
        self.votes.retain(|k, _| k > &round);
        self.voted.retain(|k, _| k > &round);
        self.commits.retain(|k, _| k > &round);
        // self.proposed.retain(|k| k > &round);
        self.aggregator.votes_aggregators.retain(|k, _| k > &round);
        // self.obligations
        Ok(())
    }

    async fn update_high_qc(&mut self, qc: &QC) {
        if qc.round > self.last_committed_round {
            //qc is not invalid and parent is not invalid
            if !self.isQcInvalid(qc) {
                self.storeQc(qc).await; //TODO
                let mut highQc = qc.clone();
                if highQc.round > self.high_qc.round {
                    mem::swap(&mut self.high_qc, &mut highQc);
                }
                self.insertHighQcs(highQc.round, highQc);
            }
        }
    }

    async fn local_timeout_round(&mut self) -> ConsensusResult<()> {
        warn!("Timeout reached for round {}", self.round);
        let round = self.round;
        //remove last voted (won't consider votes below) and votes candidates
        self.lastVoted.retain(|k, _| k > &round);
        self.votes.retain(|k, _| k > &round);

        // Increase the last voted round.
        self.waitForVerifications(None, true).await?; //TODO median

        // Make a timeout message.
        let (timeout, digest) = Timeout::new(
            self.high_qc.clone(),
            self.round,
            self.name,
            self.signature_service.clone(),
        )
        .await;
        self.increase_last_voted_round(self.round, Some(&digest));
        debug!("Created {:?}", timeout);

        // Reset the timer.
        self.timer.reset();

        // Broadcast the timeout message.
        debug!("Broadcasting {:?}", timeout);
        sealAndSendToMany(&ConsensusMessage::Timeout(timeout.clone()), self.committee.broadcast_addresses(&self.name), &self.macService, self.name, &mut self.network).await;

        // Process our message.
        self.handle_timeout(&timeout).await
    }

    async fn handle_vote(&mut self, vote: &Vote) -> ConsensusResult<()> {
        debug!("Processing {:?} {}", vote, if self.committee.authorities.get(&vote.author).unwrap().faulty { "(F)" } else { "" });
        if vote.round < self.round { //don't process old votes
            return Ok(());
        }

        // Ensure the vote is well formed.
        let validOpt = vote.verifyBlacklisted(&self.committee, self.blacklist.contains(&vote.author))?;
        if validOpt == Some(false) {
            self.verifiedVote(&vote, false).await?; //to blacklist
            return Ok(());
        }

        // Add the new vote to our aggregator and see if we have a quorum.
        let qcOpt = self.aggregator.add_vote(vote.clone())?;
        if validOpt.is_none() {
            if !self.parameters.bulk_verify {
                if let Some(qcMaker) = self.aggregator.votes_aggregators.get(&vote.round).and_then(|a| a.get(&vote.digest())) {
                    //no QC or last missing vote (don't verify extra after QC is assembled)
                    if qcMaker.qc.is_none() || qcOpt.is_some() {
                        self.sendToVerify(Verifiable::Vote(vote.clone())).await;
                    }
                }
            }
        } else {
            self.verifiedVote(&vote, true).await?;
        }
        if let Some(qc) = qcOpt {
            debug!("Assembled {:?}", qc);
            if self.parameters.bulk_verify {
                self.sendToVerify(Verifiable::QC(qc.clone())).await;
            }
            // info!("BehindL {}", self.inspectUnverifiedChain(qc.round, self.qcParent(&LightQC::from(&qc))));
            // let (parentValid, grandparentValid) = self.parentAndGrandparentValid(&qc);
            // info!("parentValid={}", parentValid);
            // info!("grandparentValid={:?}", grandparentValid);
            // self.waitForVerifications(Some(&qc)).await?; //wait until parent verified before proposing (or all). Could be a case that not received? Then all, including qc

            // Process the QC.
            self.process_qc(&qc).await;

            // Make a new block if we are the next leader.
            //Proposal for round of assembled qc + 1
            if self.name == self.leader_elector.get_leader(qc.round + 1) { //self.round
                self.generate_proposal(None, Some(qc)).await;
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
        if timeout.verify(&self.committee)? == Some(false) {
            self.blacklist(timeout.author.clone(), Some(timeout.round));
            return Ok(());
        }

        // Add the new vote to our aggregator and see if we have a quorum.
        let tcOpt = self.aggregator.add_timeout(timeout.clone())?;
        let qc = &timeout.high_qc;
        if !qc.isGenesis() {
            if let Some(valid) = qc.verifyNoThrow(&self.committee, true)? { //TODO qc can be "assembled" by evil and sent as timeout - blacklist
                self.verifiedQc(qc.clone(), valid).await?;
            }
        }

        // Process the QC embedded in the timeout.
        self.process_qc(qc).await; //TODO need to sync qc ancestor
        if let Some(tc) = tcOpt {
            warn!("Assembled {:?}", tc);

            // Try to advance the round.
            self.advance_round(tc.round, None).await;

            // Broadcast the TC.
            debug!("Broadcasting {:?}", tc);
            sealAndSendToMany(&ConsensusMessage::TC(tc.clone()), self.committee.broadcast_addresses(&self.name), &self.macService, self.name, &mut self.network).await;

            // Make a new block if we are the next leader.
            if self.name == self.leader_elector.get_leader(self.round) { //self.round
                self.waitForVerifications(None, false).await?; //verify every unverified item before proposing when initiated by TC
                self.generate_proposal(Some(tc), None).await;
            }
        }
        Ok(())
    }

    async fn advance_round(&mut self, round: Round, qcOpt: Option<&QC>) {
        if round < self.round {
            return;
        }
        if let Some(qc) = qcOpt {
            //can advance if QC is valid and parent block chain is valid
            let qcHeaders = LightQC::from(qc);
            if !(self.getVerification(&qc.round, &Dependent::Block(self.qcParent(&qcHeaders))) == Some(&Status::Chain) &&
                self.getVerification(&qc.round, &Dependent::QC(qcHeaders)) == Some(&Status::Valid)) {
                return;
            }
        }
        // Reset the timer and advance round.
        self.timer.reset();
        self.round = round + 1;
        debug!("Moved to round {} {:?}", self.round, qcOpt);

        // Cleanup the vote aggregator.
        self.aggregator.cleanup(&self.round);
        self.lastVoted.retain(|k, _| k >= &round);
        self.votes.retain(|k, _| k >= &round);
    }

    async fn generate_proposal(&mut self, tc: Option<TC>, highQcOpt: Option<QC>) {
        let round = max(tc.as_ref().map_or(0, |x| x.round), highQcOpt.as_ref().map_or(0, |x| x.round)) + 1; //self.round
        if self.proposed.get(&round).is_some() || self.round > round { //TODO and not sent timeout?
            return;
        }
        self.tx_proposer
            .send(ProposerMessage::Make(round, if let Some(highQc) = highQcOpt {
                highQc
            } else {
                // if self.high_qc.round < round {
                    self.high_qc.clone()
                // } else {
                //     if let Some(digest) = self.highQcs.range(..round).next_back().and_then(|(_, qcs)| qcs.iter().next().cloned()) {
                //         self.getQc(&digest).await
                //     } else {
                //         QC::genesis()
                //     }
                // }
            }, tc))
            .await
            .expect("Failed to send message to proposer");
        self.proposed.insert(round);
    }

    // async fn cleanup_proposer(&mut self, b0: &Block, b1: &Block, block: &Block) {
    //     let digests = b0
    //         .payload
    //         .iter()
    //         .cloned()
    //         .chain(b1.payload.iter().cloned())
    //         .chain(block.payload.iter().cloned())
    //         .collect();
    //     self.tx_proposer
    //         .send(ProposerMessage::Cleanup(digests))
    //         .await
    //         .expect("Failed to send message to proposer");
    // }

    async fn process_qc(&mut self, qc: &QC) {
        self.advance_round(qc.round, Some(qc)).await; //jump to round if see QC
        self.update_high_qc(qc).await;
    }

    async fn process_block(&mut self, block: Block, sender: PublicKey, digest: Digest) -> ConsensusResult<()> {
        debug!("Processing sync{:?} {}: {:?} {}", block.author != sender, digest, block, if self.committee.authorities.get(&block.author).unwrap().faulty { "(F)" } else { "" });

        let qcHeaders = LightQC::from(&block.qc);
        let parent = Dependent::Block(self.qcParent(&qcHeaders));
        let blockHeaders = LightBlock::from(&block, digest.clone());
        let dependent = Dependent::Block(digest.clone());
        if self.name == sender {
            let qc = Dependent::QC(qcHeaders.clone());
            let status = self.getVerification(&block.qc.round, &qc);
            match status {
                Some(Status::Pending) | None | Some(Status::Valid) | Some(Status::Chain) => {
                    if status != Some(&Status::Valid) { //==Pending
                        self.addObligations(qc, block.round, dependent.clone(), Some(qcHeaders.clone()));
                    }
                    //update=false, depends on parent (checked later), Valid to trigger update (own block is presumably valid, QC or invalid parent might invalidate it, otherwise it will turn to Chain)
                    self.setVerification(block.round, dependent.clone(), Some(Status::Valid), Some(qcHeaders.clone()), false).await?;
                },
                Some(Status::Invalid) => { self.setVerification(block.round, dependent.clone(), Some(Status::Invalid), None, true).await?; },
            }
        }
        // Let's see if we have the last three ancestors of the block, that is:
        //      b0 <- |qc0; b1| <- |qc1; block| / b0 <- |qc0; b1| <- |qc1; b2| <- |qc2; block|
        // If we don't, the synchronizer asks for them to other nodes. It will
        // then ensure we process all three ancestors in the correct order, and
        // finally make us resume processing this block.
        let round = block.round;
        let parentStatus = self.getVerification(&block.qc.round, &parent);
        let (((b0, d0), block), (b1, d1), (b2, _)) = match self.synchronizer.get_ancestors(block, digest.clone(), sender).await? {
            Some(ancestors) => ancestors,
            None => {
                debug!("Processing of {} suspended: missing parent", digest);
                if parentStatus != Some(&Status::Chain) { //won't resolve obligation in the future
                    self.addObligations(parent, round, dependent, Some(qcHeaders));
                } else {
                    debug!("parentStatus {:?}->{:?} r{} ({:?})", parent, dependent, round, qcHeaders);
                }
                return Ok(());
            }
        };
        match self.getVerification(&block.qc.round, &parent) {
            Some(&Status::Invalid) => { self.setVerification(block.round, dependent.clone(), Some(Status::Invalid), None, true).await?; },
            None | Some(&Status::Valid) | Some(&Status::Pending) => { //Valid - not Chain yet
                self.addObligations(parent, block.round, dependent.clone(), Some(qcHeaders));
            },
            Some(&Status::Chain) => { //won't trigger through obligation, otherwise QC will trigger update or block will be verified
                debug!("Some(&Status::Chain) {}: {:?}", digest, block);
                //own && block.author == self.name &&
                if self.getVerification(&block.round, &dependent) == Some(&Status::Valid) && self.getVerification(&block.qc.round, &Dependent::QC(qcHeaders.clone())) == Some(&Status::Valid) {
                    debug!("Some(Status::Valid) {}: {:?}", digest, block);
                    self.setVerification(block.round, dependent.clone(), Some(Status::Valid), Some(qcHeaders), true).await?;
                }
            },
        }

        // Store the block only if we have already processed all its ancestors.
        self.store_block(&block, digest.clone()).await;

        // self.cleanup_proposer(&b0, &b1, block).await;

        // Check if we can commit the head of the 3-chain.
        // Note that we commit blocks only if we have all its ancestors.
        let mut commit_rule = b0.round + 1 == b1.round;
        commit_rule &= b1.round + 1 == b2.round;
        if commit_rule {
            // self.mempool_driver.cleanup(b0.round).await; //&b0, &b1, &b2, &block TODO why it's OK to cleanup?
            self.commit((b0.round, d0), (block.round, digest.clone()), true).await?;
        }
        if self.single {
            self.waitForSpeculation().await?;
        }
        self.update_preferred_round(&LightBlock::from(&b1, d1), (block.round, digest)); //lockQC b0 b1= b2

        // Ensure the block's round is as expected.
        // This check is important: it prevents bad leaders from producing blocks
        // far in the future that may cause overflow on the round number.
        if block.round < self.round { //TODO why it's only checked here, not earlier?
            return Ok(());
        }
        if sender != block.author { //vote only for author's block.
            return Ok(());
        }

        // See if we can vote for this block.
        if self.getVerification(&block.round, &dependent) == Some(&Status::Invalid) {
            return Ok(());
        }
        if self.vote(&blockHeaders).await? {
        } else if !self.single {
            self.insertVotes(blockHeaders);
        }
        Ok(())
    }

    #[async_recursion]
    async fn vote(&mut self, block: &LightBlock) -> ConsensusResult<bool> {
        if let Some(vote) = self.make_vote(block).await? {
            debug!("Created {:?}", vote);
            let next_leader = self.leader_elector.get_leader(block.round + 1); //self.round (=block.round)
            if next_leader == self.name {
                self.handle_vote(&vote).await?;
            } else {
                debug!("Sending {:?} to {}", vote, next_leader);
                let address = self
                    .committee
                    .address(&next_leader)
                    .expect("The next leader is not in the committee");
                self.network.send(address, createEnvelope(ConsensusMessage::Vote(vote), &next_leader, &self.macService, self.name)).await;
            }
            return Ok(true);
        }
        Ok(false)
    }

    async fn handle_proposal(&mut self, block: Block, sender: PublicKey, digest: Digest) -> ConsensusResult<()> {
        let blockHeaders = LightBlock::from(&block, digest.clone());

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
        //QC contains a conflicting vote with our vote history
        let contradict = self.isContradicting(&block.qc);
        let blacklisted = self.blacklist.contains(&block.author);
        if !self.safetyRule2(&blockHeaders) {
            return Ok(());
        }
        if self.single {
            block.signature.verify(&digest, &block.author, true)?;
        }
        match block.verifyBlacklisted(&self.committee, blacklisted, &digest, self.single)? {
            Some((author, qc)) => { self.verifiedBlock(blockHeaders.clone(), author, qc, sender).await?; },
            None => { },
        }
        let dependent = Dependent::Block(digest.clone());
        if !blacklisted && self.getVerification(&block.round, &dependent).is_none() {
            self.sendToVerify(Verifiable::Block(blockHeaders, contradict, sender)).await;
            if contradict {
                self.setVerification(block.round, dependent, Some(Status::Invalid), None, true).await?;
                return Ok(());
            } else {
                self.setVerification(block.round, dependent, Some(Status::Pending), None, false).await?;
            }
        }

        // Process the QC. This may allow us to advance round.
        self.process_qc(&block.qc).await;

        // Process the TC (if any). This may also allow us to advance round.
        if let Some(ref tc) = block.tc {
            self.advance_round(tc.round, None).await;
        }

        // Let's see if we have the block's data. If we don't, the mempool
        // will get it and then make us resume processing this block.
        // let parentDigest = self.qcParent(&LightQC::from(&block.qc));
        // self.parentLinks.insert(digest.clone(), (block.qc.round, parentDigest));
        // self.highestReceivedRound = max(self.highestReceivedRound, block.round);
        if self.mempool && !self.mempool_driver.verify(block.clone(), digest.clone(), sender).await? {
            debug!("Processing of {} suspended: missing payload", digest);
            return Ok(());
        }

        // All check pass, we can process this block.
        self.process_block(block, sender, digest).await
    }

    async fn handle_tc(&mut self, tc: TC) -> ConsensusResult<()> {
        tc.verifyConditional(&self.committee, true)?;
        if tc.round < self.round {
            return Ok(());
        }
        self.advance_round(tc.round, None).await;
        if self.name == self.leader_elector.get_leader(self.round) { //
            self.waitForVerifications(None, false).await?;
            self.generate_proposal(Some(tc), None).await;
        }
        Ok(())
    }

    pub async fn run(&mut self) {
        // Upon booting, generate the very first block (if we are the leader).
        // Also, schedule a timer in case we don't hear from the leader.
        self.timer.reset();
        if self.name == self.leader_elector.get_leader(self.round) {
            self.generate_proposal(None, Some(self.high_qc.clone())).await;
        }

        // This is the main loop: it processes incoming blocks and votes,
        // and receive timeout notifications from our Timeout Manager.
        let mut i = 0;
        let started = Instant::now();
        let mut obligationsDumped = false;
        loop {
            if i % 100 == 0 {
                debug!("self.high_qc {:?}", self.high_qc);
                debug!("self.bLock {:?}", self.bLock);
                debug!("self.preferred_round {}", self.preferred_round);
                debug!("self.last_voted_round {}", self.last_voted_round);
                debug!("self.bLocks {} {}", self.bLocks.len(), self.bLocks.values().map(HashSet::len).sum::<usize>());
                debug!("self.commits {} {}", self.commits.len(), self.commits.values().map(HashSet::len).sum::<usize>());
                debug!("self.votes {} {}", self.votes.len(), self.votes.values().map(BTreeMap::len).sum::<usize>());
                debug!("self.lastVoted {}", self.lastVoted.len());
                debug!("self.highQcs {} {}", self.highQcs.len(), self.highQcs.values().map(HashSet::len).sum::<usize>());
                debug!("self.verification {} {}", self.verification.len(), self.verification.values().map(HashMap::len).sum::<usize>());
                debug!("self.obligations {} {}", self.obligations.len(), self.obligations.values().map(VecDeque::len).sum::<usize>());
                debug!("self.voted {} {}", self.voted.len(), self.voted.values().map(HashSet::len).sum::<usize>());
                debug!("self.proposed {}", self.proposed.len());
                debug!("self.aggregator.votes_aggregators {} {}", self.aggregator.votes_aggregators.len(), self.aggregator.votes_aggregators.values().map(HashMap::len).sum::<usize>());
            }
            i += 1;
            if !obligationsDumped && started.elapsed() >= Duration::from_secs(270) {
                debug!("self.last_committed_round {}", self.last_committed_round);
                for (parent, queue) in &self.obligations {
                    for (round, child, qc) in queue {
                        debug!("obligationsDumped {:?}->{:?} r{} ({:?})", parent, child, round, qc);
                    }
                }
                obligationsDumped = true;
            }
            let step: u64;
            let result = tokio::select! {
                msg = self.verifiedRx.recv_async() => {
                    let now = Instant::now();
                    let res = match msg {
                        Ok(verified) => { self.dispatchVerified(verified).await },
                        Err(e) => {
                            error!("RecvError {}", e);
                            Ok(())
                        }
                    };
                    step = now.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    res
                },
                Some(message) = self.rx_message.recv() => {
                    let now = Instant::now();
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
                    let now = Instant::now();
                    let res = self.process_block(block, sender, digest).await;
                    step = now.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                    res
                },
                () = &mut self.timer => {
                    let now = Instant::now();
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

    async fn verifiedVote(&mut self, vote: &Vote, valid: bool) -> ConsensusResult<()> {
        let digest = vote.digest();
        let determined = self.aggregator.verifiedVote(vote, valid);
        debug!("determined {}={:?} {}", determined, vote, if self.committee.authorities.get(&vote.author).unwrap().faulty { "(F)" } else { "" });
        if determined {
            if let Some(qcMaker) = self.aggregator.votes_aggregators.get(&vote.round).and_then(|a| a.get(&digest)) {
                if let Some(qc) = qcMaker.qc.clone() {
                    self.setVerification(vote.round, Dependent::QC(LightQC::from(&qc)), Some(qcMaker.status.clone()), None, true).await?;
                }
            }
        }
        if !valid {
            self.blacklist(vote.author, Some(vote.round));
        }
        Ok(())
    }

    async fn verifiedBlock(&mut self, block: LightBlock, author: bool, qc: Option<bool>, sender: PublicKey) -> ConsensusResult<()> {
        let mut statusOpt = Some(Status::Invalid);
        if author {
            if self.isContradicting(&block.qc) {
                self.blacklist(block.author, Some(block.qc.round));
            } else if qc == Some(true) {
                statusOpt = Some(Status::Valid);
            }
        } else if block.author == sender { //can reliably blacklist if block with invalid signature was sent directly by author (meaning it passed MAC verification)
            self.blacklist(block.author, Some(block.round));
        }
        let digest = block.digest;
        let qcHeaders = LightQC::from(&block.qc);
        if let Some(valid) = qc {
            self.setVerification(block.qc.round, Dependent::QC(qcHeaders.clone()), Some(Status::from(valid)), None, true).await?;
            //can reliably apply penalty only to QC assembled by block's author. Otherwise, honest node can use unverified QC
            if !valid && author && block.author == self.leader_elector.get_leader(block.qc.round + 1) {
                self.sendToVerify(Verifiable::Forgery((block.qc.clone(), block.author))).await;
            }
        }
        self.setVerification(block.round, Dependent::Block(digest), statusOpt, Some(qcHeaders), true).await?;
        Ok(())
    }

    async fn verifiedQc(&mut self, qc: QC, valid: bool) -> ConsensusResult<()> {
        self.setVerification(qc.round, Dependent::QC(LightQC::from(&qc)), Some(Status::from(valid)), None, true).await?;
        Ok(())
    }

    fn insertbLocks(&mut self, round: Round, (block, child): (RoundBlock, RoundBlock)) {
        self.bLocks.entry(round).or_insert_with(HashSet::new).insert((block, child));
    }

    fn insertHighQcs(&mut self, round: Round, qc: QC) {
        let digest = qc.digestVotes();
        debug!("insertHighQcs {} {:?}", digest, qc);
        self.highQcs.entry(round).or_insert_with(HashSet::new).insert(digest);
    }

    fn insertCommits(&mut self, round: Round, block: Digest, child: (Round, Digest)) {
        self.commits.entry(round).or_insert_with(HashSet::new).insert((block, child));
    }

    fn insertVotes(&mut self, block: LightBlock) {
        self.votes.entry(block.round).or_insert_with(BTreeMap::new).entry(block.qc.round).or_insert_with(HashSet::new).insert(block.digest);
    }

    fn addObligations(&mut self, parent: Dependent, round: Round, child: Dependent, qc: Option<LightQC>) {
        debug!("addObligations {:?}->{:?} r{} ({:?})", parent, child, round, qc);
        if let Some(q) = &qc {
            if q.round <= self.last_committed_round {
                debug!("last_committed_round {:?}->{:?} r{} ({:?})", parent, child, round, qc);
            }
        } else if let Dependent::QC(q) = &parent {
            if q.round <= self.last_committed_round {
                debug!("last_committed_round {:?}->{:?} r{} ({:?})", parent, child, round, qc);
            }
        }
        self.obligations.entry(parent).or_insert_with(VecDeque::new).push_back((round, child, qc));
    }

    fn getVerification(&self, round: &Round, dependent: &Dependent) -> Option<&Status> {
        self.verification.get(round).and_then(|v| v.get(dependent))
    }

    fn qcParent(&self, qc: &LightQC) -> Digest {
        if qc.isGenesis() {
            return Block::genesis().digest(true);
        }
        qc.hash.clone()
    }

    async fn notify(&mut self, work: &mut VecDeque<(Round, Dependent, Option<Status>, Option<LightQC>, bool)>, dependent: &Dependent, status: Option<Status>) -> ConsensusResult<()> { //status is None or Invalid
        if let Some(mut children) = self.obligations.remove(&dependent) {
            while let Some((round, child, qc)) = children.pop_front() {
                debug!("notify status{:?} {:?}->{:?} r{} ({:?})", status, dependent, child, round, qc);
                if status == Some(Status::Invalid) {
                    match &child {
                        Dependent::Block(_) => {
                            // if let Some(blocks) = self.bLocks.get_mut(&round) {
                            //     blocks.remove(digest);
                            // }
                            // if self.lastVoted.get(&block.round) == Some(&block) {
                            //     self.lastVoted.remove(&block.round);
                            // }
                        },
                        Dependent::QC(qc) => {
                            assert!(false, "never will happen");
                            if let Some(qcs) = self.highQcs.get_mut(&qc.round) {
                                qcs.remove(&qc.digest);
                            }
                        }
                    }
                }
                work.push_back((round, child, status.clone(), qc, false));
            }
        }
        Ok(())
    }

    async fn setVerification(&mut self, round: Round, dependent: Dependent, status: Option<Status>, qcOpt: Option<LightQC>, update: bool) -> ConsensusResult<()> { //TODO remove update
        fn setVerification(verification: &mut HashMap<Round, HashMap<Dependent, Status>>, round: Round, dependent: Dependent, status: Status) -> Option<Status> {
            debug!("{:?}={:?} r={}", status, dependent, round);
            verification.entry(round).or_insert_with(HashMap::new).insert(dependent, status)
        }

        let mut work = VecDeque::new();
        work.push_back((round, dependent, status, qcOpt, update));
        while let Some((round, dependent, status, qcOpt, update)) = work.pop_front() {
            let current = self.getVerification(&round, &dependent).cloned();
            if current == Some(Status::Invalid) || current == Some(Status::Chain) {
                continue;
            }
            match status {
                Some(Status::Pending) => {
                    setVerification(&mut self.verification, round, dependent, Status::Pending);
                    continue;
                },
                Some(Status::Invalid) => {
                    let old = setVerification(&mut self.verification, round, dependent.clone(), Status::Invalid);
                    match &dependent {
                        Dependent::Block(digest) => {
                            if old != Some(Status::Invalid) && self.proposed.get(&round).is_some() {
                                if self.mempool {
                                    self.tx_proposer.send(ProposerMessage::RebundleMempool(digest.clone())).await.expect("Failed to send message to proposer");
                                } else {
                                    self.tx_proposer.send(ProposerMessage::Rebundle(digest.clone())).await.expect("Failed to send message to proposer");
                                }
                            }
                        },
                        _ => {}
                    }
                    self.notify(&mut work, &dependent, Some(Status::Invalid)).await?;
                },
                Some(Status::Valid) | Some(Status::Chain) | None => {
                    match &dependent {
                        Dependent::Block(_) => {
                            //old none/pending/chain/valid
                            // if old != Some(Status::Valid) { // != Pending/Chain
                            //     return Ok(());
                            // }
                            if status == Some(Status::Valid) {
                                setVerification(&mut self.verification, round, dependent.clone(), Status::Valid);
                            }
                            let qc = qcOpt.unwrap(); //
                            let r = qc.round;
                            let parent = self.getVerification(&r, &Dependent::Block(self.qcParent(&qc)));
                            if (current == Some(Status::Valid) || status == Some(Status::Valid)) && self.getVerification(&r, &Dependent::QC(qc)) == Some(&Status::Valid) && parent == Some(&Status::Chain) {
                                setVerification(&mut self.verification, round, dependent.clone(), Status::Chain);
                                self.notify(&mut work, &dependent, None).await?;
                                self.advance_round(r, None).await;
                            }
                        },
                        qc => {
                            assert_eq!(status, Some(Status::Valid));
                            setVerification(&mut self.verification, round, dependent.clone(), Status::Valid);
                            self.notify(&mut work, qc, None).await?;
                        }
                    }
                }
            }
        }
        if update {
            self.nextHighQc().await;
            self.tryCommit().await?;

            self.nextbLock();
            self.nextLastVoted(); //before nextVote
            if let Some(vote) = self.nextVote().await {
                self.vote(&vote).await?;
            }
        }
        Ok(())
    }

    fn nextbLock(&mut self) {
        let mut trace = false;
        //lock should not be invalid, as well as grandchild
        while self.getVerification(&self.bLock.0.0, &Dependent::Block(self.bLock.0.1.clone())) == Some(&Status::Invalid) ||
            self.getVerification(&self.bLock.1.0, &Dependent::Block(self.bLock.1.1.clone())) == Some(&Status::Invalid) {
            let Some(mut entry) = self.bLocks.last_entry() else {
                let genesis = Block::genesis();
                self.bLock = ((genesis.round, genesis.digest(true)), (genesis.round, genesis.digest(true)));
                self.preferred_round = self.last_committed_round;
                return;
            };
            if let Some(block) = entry.get_mut().iter().next().cloned() {
                entry.get_mut().remove(&block);
                self.preferred_round = block.0.0;
                self.bLock = block;
            }
            if entry.get().is_empty() {
                entry.remove();
            }
            trace = true;
        }
        if trace {
            debug!("nextbLock {:?}", self.bLock);
        }
    }

    fn isQcInvalid(&self, qc: &QC) -> bool {
        let qcHeaders = LightQC::from(qc);
        self.getVerification(&qc.round, &Dependent::Block(self.qcParent(&qcHeaders))) == Some(&Status::Invalid) ||
            self.getVerification(&qc.round, &Dependent::QC(qcHeaders)) == Some(&Status::Invalid)
    }

    async fn nextHighQc(&mut self) {
        let mut trace = false;
        while self.isQcInvalid(&self.high_qc) {
            let mut digestOpt = None;
            let Some(mut entry) = self.highQcs.last_entry() else {
                self.high_qc = QC::genesis();
                return;
            };
            if let Some(qc) = entry.get_mut().iter().next().cloned() {
                entry.get_mut().remove(&qc);
                digestOpt = Some(qc);
            }
            if entry.get().is_empty() {
                entry.remove();
            }
            if let Some(digest) = digestOpt {
                self.high_qc = self.getQc(&digest).await;
            }
            trace = true;
        }
        if trace {
            debug!("nextHighQc {:?}", self.high_qc);
        }
    }

    fn nextLastVoted(&mut self) {
        while let Some(entry) = self.lastVoted.last_entry() {
            let round = *(entry.key());
            let digest = entry.get().clone();
            if self.getVerification(&round, &Dependent::Block(digest)) == Some(&Status::Invalid) {
                self.lastVoted.remove(&round);
                self.last_voted_round = self.lastVoted.last_entry().map(|v| *(v.key())).unwrap_or(self.round - 1);
            } else {
                break;
            }
        }
    }

    async fn tryCommit(&mut self) -> ConsensusResult<()> {
        while let Some((r, b)) = self.commits.first_key_value() {
            let (round, blockOpt) = (r.clone(), b.iter().next().cloned());
            let Some(block) = blockOpt else {
                self.commits.remove(&round);
                continue;
            };
            let child = &block.1;
            match (self.getVerification(&round, &Dependent::Block(block.0.clone())).cloned(), self.getVerification(&child.0, &Dependent::Block(child.1.clone()))) {
                (Some(Status::Invalid), _) | (_, Some(Status::Invalid)) => {
                    if let Some(blocks) = self.commits.get_mut(&round) {
                        blocks.remove(&block);
                    }
                }
                (Some(Status::Chain), Some(Status::Chain)) => {
                    if let Some(blocks) = self.commits.get_mut(&round) {
                        blocks.remove(&block);
                    }
                    self.commit((round, block.0), block.1, false).await?;
                },
                _ => { return Ok(()); },
            }
        }
        Ok(())
    }

    async fn nextVote(&mut self) -> Option<LightBlock> { //>last_voted_round,>=preferred_round
        let mut blockOpt = None;
        let mut empty = Vec::new();
        for (round, b) in self.votes.range_mut((Excluded(self.last_voted_round), Unbounded)).rev() {
            for (preferredRound, blocks) in b.range_mut((Included(self.preferred_round), Unbounded)).rev() {
                let mut remove = Vec::new();
                for block in blocks.iter() {
                    if self.verification.get(round).and_then(|v| v.get(&Dependent::Block(block.clone()))) == Some(&Status::Invalid) ||
                        self.voted.contains_key(&round) || self.round > *round { //getVerification
                        remove.push(block.clone());
                    } else {
                        blockOpt = Some(block.clone());
                        remove.push(block.clone());
                        break;
                    }
                }
                for block in &remove {
                    blocks.remove(block);
                }
                if blocks.is_empty() {
                    empty.push((*round, *preferredRound));
                }
                if blockOpt.is_some() {
                    break;
                }
            }
            if blockOpt.is_some() {
                break;
            }
        }
        for (round, preferredRound) in empty {
            let mut outer = false;
            if let Some(inner) = self.votes.get_mut(&round) {
                inner.remove(&preferredRound);
                outer = inner.is_empty();
            }
            if outer {
                self.votes.remove(&round);
            }
        }
        if let Some(digest) = blockOpt.clone() {
            Some(LightBlock::from(&Speculor::getBlock(&self.store, &digest, true).await, digest))
        } else {
            None
        }
    }

    fn blacklist(&mut self, name: PublicKey, round: Option<Round>) {
        if self.blacklist.insert(name) {
            warn!("Blacklisted {} {:?}", name, round);
        }
    }

    async fn sendToVerify(&mut self, verifiable: Verifiable) {
        self.outstanding += 1;
        if let Err(e) = self.verifyCh.send_async(ToVerify { verifiable, notify: self.verifiedTx.clone() }).await {
            error!("SendError {}", e);
            self.outstanding -= 1;
        }
    }

    async fn dispatchVerified(&mut self, verified: Verified) -> ConsensusResult<()> {
        self.outstanding -= 1;
        match verified {
            Verified::Vote { vote, valid } => self.verifiedVote(&vote, valid).await?,
            Verified::QC { qc, valid } => self.verifiedQc(qc, valid).await?,
            Verified::Block { block, author, qc, sender } => self.verifiedBlock(block, author, qc, sender).await?,
            Verified::Forgery { author, valid, invalid } => {
                let blamedVoters = self.blame.entry(author).or_insert_with(HashSet::new);
                for voter in invalid {
                    if !blamedVoters.insert(voter) {
                        self.blacklist(author, None);
                        break;
                    }
                }
                if !self.committee.forgeryThreshold(&valid) {
                    self.blacklist(author, None);
                }
            },
        }
        Ok(())
    }

    #[instrument(level = "trace", skip_all)]
    async fn waitForVerifications(&mut self, qcOpt: Option<&QC>, highQc: bool) -> ConsensusResult<()> {
        //have parent block fully verified before voting
        //high QC parent block must be valid as well as QC
        while self.outstanding > 0 && (if !highQc {
            !qcOpt.is_some_and(|qc| matches!(self.getVerification(&qc.round, &Dependent::Block(self.qcParent(&LightQC::from(qc)))), Some(&Status::Invalid) | Some(&Status::Chain)))
        } else { !(matches!(self.getVerification(&self.high_qc.round, &Dependent::Block(self.qcParent(&LightQC::from(&self.high_qc)))), Some(&Status::Chain) | Some(&Status::Valid) | None) &&
            self.getVerification(&self.high_qc.round, &Dependent::QC(LightQC::from(&self.high_qc))) == Some(&Status::Valid)) }) {
            let now = Instant::now();
            let res = self.verifiedRx.recv_async().await;
            crypto::metrics::addSpeculation(now.elapsed());
            match res {
                Ok(verified) => self.dispatchVerified(verified).await?,
                Err(e) => {
                    error!("RecvError {}", e);
                    break;
                },
            }
        }
        // if self.single {
        //     self.settleSpeculation().await;
        // }
        Ok(())
    }

    async fn waitForSpeculation(&mut self) -> ConsensusResult<()> {
        self.settleSpeculation().await;
        while self.outstanding > 0 && (self.specVote.is_some() || self.specLock.is_some()) {
            let now = Instant::now();
            let res = self.verifiedRx.recv_async().await;
            crypto::metrics::addSpeculation(now.elapsed());
            match res {
                Ok(verified) => {
                    self.dispatchVerified(verified).await?;
                    self.settleSpeculation().await;
                },
                Err(e) => {
                    error!("RecvError {}", e);
                    break;
                },
            }
        }
        if self.specVote.is_some() {
            error!("Speculative vote {:?} unresolved with nothing left to verify", self.specVote);
            self.specVote = None;
        }
        Ok(())
    }

    async fn settleSpeculation(&mut self) {
        if !self.single {
            return;
        }
        if let Some((b1, child)) = self.specLock.clone() {
            if !(b1.0 > self.last_committed_round && self.preferred_round < b1.0) {
                self.specLock = None;
            } else {
                match self.getVerification(&child.0, &Dependent::Block(child.1.clone())).cloned() {
                    Some(Status::Chain) => {
                        self.preferred_round = b1.0;
                        self.bLock = (b1, child);
                        self.specLock = None;
                        debug!("bLock {:?}", self.bLock);
                    },
                    Some(Status::Invalid) => { self.specLock = None; },
                    _ => {},
                }
            }
        }
        if let Some((round, digest)) = self.specVote.clone() {
            if !(round > self.last_committed_round) {
                self.specVote = None;
            } else {
                match self.getVerification(&round, &Dependent::Block(digest)).cloned() {
                    Some(Status::Chain) => { self.specVote = None; },
                    Some(Status::Invalid) => {
                        self.specVote = None;
                        self.nextLastVoted();
                    },
                    _ => {},
                }
            }
        }
    }

    fn isContradicting(&self, qc: &QC) -> bool {
        qc.round > self.last_committed_round && qc.votes.contains_key(&self.name) && !self.voted.get(&qc.round).is_some_and(|v| v.contains(&self.qcParent(&LightQC::from(qc))))
    }

    // fn inspectUnverifiedChain(&self, startRound: Round, startDigest: Digest) -> u64 { //(Vec<(Round, Digest, Option<Status>)>, Round)
    //     // let mut unverified = Vec::new();
    //     let mut unverified = 0;
    //     let mut currRound = startRound;
    //     let mut currDigest = startDigest;
    //     loop {
    //         if currRound <= self.last_committed_round {
    //             break;
    //         }
    //         let status = self.getVerification(&currRound, &Dependent::Block(currDigest.clone())).cloned();
    //         if matches!(status, Some(Status::Chain) | Some(Status::Invalid)) {
    //             break;
    //         }
    //         // unverified.push((currRound, currDigest.clone(), status));
    //         unverified += 1;
    //         if let Some(&(parentRound, ref parentDigest)) = self.parentLinks.get(&currDigest) {
    //             currRound = parentRound;
    //             currDigest = parentDigest.clone();
    //         } else {
    //             // currRound = self.last_committed_round;
    //             break;
    //         }
    //     }
    //     unverified//, currRound)
    // }
    //
    // fn undeterminedCastVotes(&self) -> usize {
    //     self.voted.iter().map(|(round, digests)| {
    //         digests.iter().filter(|d| !matches!(self.getVerification(round, &Dependent::Block((*d).clone())), Some(Status::Chain) | Some(Status::Invalid))).count()
    //     })
    //     .sum()
    // }
    //
    // fn parentAndGrandparentValid(&self, qc: &QC) -> (bool, Option<bool>) {
    //     let parentDigest = self.qcParent(&LightQC::from(qc));
    //     let atLeastValid = |round: Round, digest: &Digest| {
    //         matches!(self.getVerification(&round, &Dependent::Block(digest.clone())),Some(Status::Valid) | Some(Status::Chain))
    //     };
    //     let parent = atLeastValid(qc.round, &parentDigest);
    //     let grandparent = self
    //         .parentLinks
    //         .get(&parentDigest)
    //         .map(|(round, digest)| atLeastValid(*round, digest));
    //     (parent, grandparent)
    // }
}

pub fn createEnvelope(message: ConsensusMessage, peer: &PublicKey, macService: &MacService, name: PublicKey) -> Bytes {
    let bytes = Bytes::from(bincode::serialize(&message).expect("Failed to serialize envelope"));
    frame(&bytes, macService, Some(peer), name, None).expect("Failed to seal message")
}

pub async fn sealAndSendToMany(message: &ConsensusMessage, recipients: Vec<(PublicKey, SocketAddr)>, macService: &MacService, name: PublicKey, network: &mut SimpleSender) {
    let serialized = bincode::serialize(message).expect("Failed to serialize envelope");
    if message.requiresMac() {
        let digest = Digest(Sha512::digest(&serialized).as_slice()[..32].try_into().unwrap());
        let bytes = Bytes::from(serialized);
        for (recipientName, address) in recipients {
            let envelope = frame(&bytes, &macService, Some(&recipientName), name, Some(digest.0)).expect("Failed to seal message");
            network.send(address, envelope).await;
        }
    } else {
        let bytes = Bytes::from(serialized);
        let envelope = frame(&bytes, &macService, None, name, None).expect("Failed to seal message");
        for (_, address) in recipients {
            network.send(address, envelope.clone()).await;
        }
    }
}

fn spawnVerifyPool(vrf_threads: u64, single: bool) -> flume::Sender<ToVerify> {
    let (tx, rx) = flume::unbounded::<ToVerify>();
    for _ in 0..vrf_threads {
        let rx = rx.clone();
        std::thread::spawn(move || {
            while let Ok(job) = rx.recv() {
                if rx.len() > 10 {
                    debug!("rx.len() {}", rx.len());
                }
                match job.verifiable {
                    Verifiable::Vote(vote) => {
                        debug!("Verify {:?}", vote);
                        let valid= vote.signature.verify(&vote.digest(), &vote.author, true).is_ok(); //block (digest, round)
                        if let Err(e) = job.notify.send(Verified::Vote { vote, valid }) { error!("SendError {}", e); }
                    },
                    Verifiable::Block(block, contradict, sender) => {
                        debug!("Verify {:?}", block);
                        let author= if !single {
                            block.signature.verify(&block.digest, &block.author, true).is_ok()
                        } else { true };
                        let qc = if contradict { //must verify as it could be optimistically adopted as high qc, without knowing that author is invalid
                            Some(false)
                        } else {
                            Some(Signature::verify_batch(&block.qc.digest(), &block.qc.votes, true).is_ok())
                        };
                        if let Err(e) = job.notify.send(Verified::Block { block, author, qc, sender }) { error!("SendError {}", e); }
                    },
                    Verifiable::QC(qc) => {
                        debug!("Verify {:?}", qc);
                        let valid = Signature::verify_batch(&qc.digest(), &qc.votes, true).is_ok();
                        if let Err(e) = job.notify.send(Verified::QC { qc, valid }) { error!("SendError {}", e); }
                    },
                    Verifiable::Forgery((qc, author)) => {
                        debug!("Forgery {:?}", qc);
                        let mut valid = Vec::new();
                        let mut invalid = Vec::new();
                        let digest = qc.digest();
                        for (author, signature) in &qc.votes {
                            if signature.verify(&digest, author, true).is_ok() {
                                valid.push(author.clone());
                            } else {
                                invalid.push(author.clone());
                            }
                        }
                        if let Err(e) = job.notify.send(Verified::Forgery { author, valid, invalid }) { error!("SendError {}", e); }
                    }
                }
            }
        });
    }
    tx
}
