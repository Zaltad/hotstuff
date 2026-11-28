#![deny(unused_must_use)]
use crate::config::{Committee, Stake};
use crate::consensus::Round;
use crate::error::{ConsensusError, ConsensusResult};
use crate::messages::{Status, Timeout, Vote, QC, TC};
use crypto::Hash as _;
use crypto::{Digest, PublicKey, Signature};
use std::collections::{BTreeMap, HashMap, HashSet};

#[cfg(test)]
#[path = "tests/aggregator_tests.rs"]
pub mod aggregator_tests;

pub struct Aggregator {
    committee: Committee,
    pub votes_aggregators: HashMap<Round, HashMap<Digest, Box<QCMaker>>>, //vote.digest
    timeouts_aggregators: HashMap<Round, Box<TCMaker>>,
}

impl Aggregator {
    pub fn new(committee: Committee) -> Self {
        Self {
            committee,
            votes_aggregators: HashMap::new(),
            timeouts_aggregators: HashMap::new(),
        }
    }

    pub fn add_vote(&mut self, vote: Vote) -> ConsensusResult<Option<QC>> {
        // TODO [issue #7]: A bad node may make us run out of memory by sending many votes
        // with different round numbers or different digests.

        // Add the new vote to our aggregator and see if we have a QC.
        self.votes_aggregators
            .entry(vote.round)
            .or_insert_with(HashMap::new)
            .entry(vote.digest())
            .or_insert_with(|| Box::new(QCMaker::new()))
            .append(vote, &self.committee)
    }

    pub fn add_timeout(&mut self, timeout: Timeout) -> ConsensusResult<Option<TC>> {
        // TODO: A bad node may make us run out of memory by sending many timeouts
        // with different round numbers.

        // Add the new timeout to our aggregator and see if we have a TC.
        self.timeouts_aggregators
            .entry(timeout.round)
            .or_insert_with(|| Box::new(TCMaker::new()))
            .append(timeout, &self.committee)
    }

    pub fn cleanup(&mut self, round: &Round) {
        // self.votes_aggregators.retain(|k, _| k >= round);
        self.timeouts_aggregators.retain(|k, _| k >= round);
    }

    pub fn verifiedVote(&mut self, vote: &Vote, valid: bool) -> bool {
        self.votes_aggregators.entry(vote.round).or_insert_with(HashMap::new).entry(vote.digest()).or_insert_with(|| Box::new(QCMaker::new())).verifiedVote(vote, valid, &self.committee)
    }
}

pub struct QCMaker {
    weight: Stake,
    // votes: Vec<(PublicKey, Signature)>,
    votes: BTreeMap<PublicKey, Signature>,
    used: HashSet<PublicKey>,
    pub qc: Option<QC>,
    pending: HashSet<PublicKey>,
    pub status: Status,
}

impl QCMaker {
    pub fn new() -> Self {
        Self {
            weight: 0,
            votes: BTreeMap::new(),
            used: HashSet::new(),
            qc: None,
            //votes included to qc with unknown outcome. Votes can be both added and removed, used are add-only.
            pending: HashSet::new(),
            status: Status::Pending,
        }
    }

    /// Try to append a signature to a (partial) quorum.
    pub fn append(&mut self, vote: Vote, committee: &Committee) -> ConsensusResult<Option<QC>> {
        let author = vote.author;

        // Ensure it is the first time this authority votes.
        ensure!(
            self.used.insert(author),
            ConsensusError::AuthorityReuse(author, format!("QC{}", vote.digest()))
        );

        self.votes.insert(author, vote.signature);
        self.weight += committee.stake(&author);
        if self.qc.is_none() {
            self.pending.insert(author);
        }
        if self.weight >= committee.quorum_threshold() {
            self.weight = 0; // Ensures QC is only made once.
            let qc = QC {
                hash: vote.hash.clone(),
                round: vote.round,
                votes: self.votes.clone(),
            };
            self.qc = Some(qc.clone());
            return Ok(Some(qc));
        }
        Ok(None)
    }

    pub fn verifiedVote(&mut self, vote: &Vote, valid: bool, committee: &Committee) -> bool {
        self.pending.remove(&vote.author);
        if !valid {
            //may be not added to qc (if blacklisted, immediately verified and invalid), so no need to decrease weight
            if self.qc.is_none() && self.votes.contains_key(&vote.author) {
                self.weight -= committee.stake(&vote.author);
                self.votes.remove(&vote.author);
            } else if let Some(qc) = &self.qc {
                if qc.votes.contains_key(&vote.author) && self.status != Status::Invalid {
                    self.status = Status::Invalid;
                    return true
                }
            }
        } else if self.qc.is_some() && self.pending.is_empty() && self.status == Status::Pending {
            self.status = Status::Valid;
            return true
        }
        false
    }
}

struct TCMaker {
    weight: Stake,
    votes: Vec<(PublicKey, Signature, Round)>,
    used: HashSet<PublicKey>,
}

impl TCMaker {
    pub fn new() -> Self {
        Self {
            weight: 0,
            votes: Vec::new(),
            used: HashSet::new(),
        }
    }

    /// Try to append a signature to a (partial) quorum.
    pub fn append(
        &mut self,
        timeout: Timeout,
        committee: &Committee,
    ) -> ConsensusResult<Option<TC>> {
        let author = timeout.author;

        // Ensure it is the first time this authority votes.
        ensure!(
            self.used.insert(author),
            ConsensusError::AuthorityReuse(author, format!("TC{}", timeout.round))
        );

        // Add the timeout to the accumulator.
        self.votes
            .push((author, timeout.signature, timeout.high_qc.round));
        self.weight += committee.stake(&author);
        if self.weight >= committee.quorum_threshold() {
            self.weight = 0; // Ensures TC is only created once.
            return Ok(Some(TC {
                round: timeout.round,
                votes: self.votes.clone(),
            }));
        }
        Ok(None)
    }
}
