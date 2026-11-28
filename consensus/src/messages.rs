#![deny(unused_must_use)]
use crate::config::Committee;
use crate::consensus::Round;
use crate::error::{ConsensusError, ConsensusResult};
use crypto::{Digest, Hash, PublicKey, Signature, SignatureService};
use ed25519_dalek::Digest as _;
use ed25519_dalek::Sha512;
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, BTreeMap};
use std::convert::TryInto;
use std::fmt;
use flume;
use mempool::Mode;

pub type Transaction = Vec<u8>;

#[cfg(test)]
#[path = "tests/messages_tests.rs"]
pub mod messages_tests;

#[derive(Serialize, Deserialize, Default, Clone, Hash, PartialEq, Eq)]
pub struct Block {
    pub qc: QC,
    pub tc: Option<TC>,
    pub author: PublicKey,
    pub round: Round,
    pub payload: Vec<Digest>,
    pub txs: Vec<Transaction>,
    pub signature: Signature,
}

#[derive(Serialize, Deserialize, Default, Clone, Hash, PartialEq, Eq)]
pub struct LightBlock {
    pub qc: QC,
    pub tc: Option<TC>,
    pub author: PublicKey,
    pub round: Round,
    pub signature: Signature, //?
    pub digest: Digest,
}

impl LightBlock {
    pub fn genesis() -> Self {
        LightBlock::default()
    }

    pub fn from(block: &Block, digest: Digest) -> Self {
        LightBlock {
            qc: block.qc.clone(),
            tc: block.tc.clone(),
            author: block.author,
            round: block.round,
            signature: block.signature.clone(),
            digest,
        }
    }
}

impl fmt::Debug for LightBlock {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(
            f,
            // "{}: B({}, {}, {:?}, {})",
            "d={}: B(a={}, r={}, qc={:?}, tc={:?})",
            self.digest,
            self.author,
            self.round,
            self.qc,
            self.tc,
            // self.payload.iter().map(|x| x.len()).sum::<usize>(),
        )
    }
}

impl Block {
    pub async fn new(
        qc: QC,
        tc: Option<TC>,
        author: PublicKey,
        round: Round,
        payload: Vec<Digest>,
        txs: Vec<Transaction>,
        mut signature_service: SignatureService,
        mode: Mode,
    ) -> (Self, Digest) {
        let block = Self {
            qc,
            tc,
            author,
            round,
            payload,
            txs,
            signature: Signature::default(),
        };
        let digest = block.digest(mode == Mode::Speculor);
        let signature = signature_service.request_signature(digest.clone()).await;
        (Self { signature, ..block }, digest)
    }

    pub fn genesis() -> Self {
        Block::default()
    }

    pub fn parent(&self) -> &Digest { //parent block digest
        &self.qc.hash
    }

    pub fn verify(&self, committee: &Committee, verify: bool, digest: &Digest) -> ConsensusResult<()> {
        // Ensure the authority has voting rights.
        let voting_rights = committee.stake(&self.author);
        ensure!(
            voting_rights > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        self.signature.verify(digest, &self.author, verify)?;

        // Check the embedded QC.
        if self.qc != QC::genesis() {
            self.qc.verify(committee, verify)?;
        }

        // Check the TC embedded in the block (if any).
        if let Some(ref tc) = self.tc {
            tc.verifyConditional(committee, verify)?;
        }
        Ok(())
    }

    //SPECULOR
    pub fn verifyBlacklisted(&self, committee: &Committee, blacklisted: bool, digest: &Digest, single: bool) -> ConsensusResult<Option<(bool, Option<bool>)>> {
        // Ensure the authority has voting rights.
        let voting_rights = committee.stake(&self.author);
        ensure!(
            voting_rights > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        if blacklisted && !single && self.signature.verify(digest, &self.author, true).is_err() {
           return Ok(Some((false, None)));
        }

        // Check the embedded QC.
        if !self.qc.isGenesis() {
            let qcOpt = self.qc.verifyNoThrow(committee, blacklisted)?;
            if blacklisted {
                if let Some(false) = qcOpt {
                    return Ok(Some((true, Some(false))));
                }
            }
        }

        // Check the TC embedded in the block (if any).
        if let Some(ref tc) = self.tc {
            tc.verifyConditional(committee, true)?;
        }
        if blacklisted {
            Ok(Some((true, Some(true))))
        } else {
            Ok(None)
        }
    }

    //qc.round, tc not included
    pub fn digest(&self, votes: bool) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(self.author.0);
        hasher.update(self.round.to_le_bytes());
        for x in &self.payload {
            hasher.update(x);
        }
        for x in &self.txs {
            hasher.update(x);
        }
        //if block doesn't hash QC votes, it leaves QC contents unrestricted
        // (we don't know for sure if QC received with the block isn't forged, no deterministic validation as it may create many different versions of same block)
        if votes {
            for (author, signature) in &self.qc.votes {
                hasher.update(author.0);
                hasher.update(signature.flatten());
            }
        }
        hasher.update(&self.qc.hash);
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

// impl Hash for Block {
//
// }

impl fmt::Debug for Block {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(
            f,
            // "{}: B({}, {}, {:?}, {})",
            "B(a={}, r={}, qc={:?}, p={}, tc={:?})",
            // self.digest(),
            self.author,
            self.round,
            self.qc,
            self.payload.iter().map(|x| x.size()).sum::<usize>() + self.txs.iter().map(|x| x.len()).sum::<usize>(),
            self.tc,
        )
    }
}

impl fmt::Display for Block {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "B{}", self.round)
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Vote { //(hash, round)
    pub hash: Digest, //digest block
    pub round: Round,
    pub author: PublicKey,
    pub signature: Signature,
}

impl Vote {
    pub async fn new(
        block: &LightBlock,
        author: PublicKey,
        mut signature_service: SignatureService,
        faulty: bool,
    ) -> Self {
        let vote = Self {
            hash: block.digest.clone(),
            round: block.round,
            author,
            signature: Signature::default(),
        };
        let signature = if faulty {
            vote.signature
        } else {
            signature_service.request_signature(vote.digest()).await
        };
        Self { signature, ..vote }
    }

    pub fn verify(&self, committee: &Committee, verify: bool) -> ConsensusResult<()> {
        // Ensure the authority has voting rights.
        ensure!(
            committee.stake(&self.author) > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        self.signature.verify(&self.digest(), &self.author, verify)?;
        Ok(())
    }

    //SPECULOR
    pub fn verifyBlacklisted(&self, committee: &Committee, blacklisted: bool) -> ConsensusResult<Option<bool>> {
        // Ensure the authority has voting rights.
        ensure!(
            committee.stake(&self.author) > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        if blacklisted {
            return Ok(Some(self.signature.verify(&self.digest(), &self.author, true).is_ok()));
        }
        Ok(None)
    }
}

impl Hash for Vote {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(&self.hash);
        hasher.update(self.round.to_le_bytes());
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

impl fmt::Debug for Vote {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "V(a={}, r={}, h={})", self.author, self.round, self.hash)
    }
}

#[derive(Clone, Serialize, Deserialize, Default, Hash, PartialEq, Eq)]
pub struct LightQC {
    pub hash: Digest,
    pub round: Round,
    pub digest: Digest,
}

impl LightQC {
    pub fn isGenesis(&self) -> bool {
        let genesis = QC::genesis();
        self.hash == genesis.hash && self.round == genesis.round
    }
}

impl From<&QC> for LightQC {
    fn from(qc: &QC) -> Self {
        LightQC {
            hash: qc.hash.clone(),
            round: qc.round,
            digest: qc.digestVotes(),
        }
    }
}

impl fmt::Debug for LightQC {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "QC(h={}, r={})", self.hash, self.round)
    }
}

#[derive(Clone, Serialize, Deserialize, Default, Hash, PartialEq, Eq)]
pub struct QC {
    pub hash: Digest, //digest block = vote.hash
    pub round: Round,
    // pub votes: Vec<(PublicKey, Signature)>,
    pub votes: BTreeMap<PublicKey, Signature>,
}

impl QC {
    pub fn corruptSignature(mut self) -> Self {
        if let Some(mut entry) = self.votes.first_entry() {
            entry.insert(Signature::default());
        }
        self
    }

    pub fn genesis() -> Self {
        QC::default()
    }

    pub fn timeout(&self) -> bool {
        self.hash == Digest::default() && self.round != 0
    }

    pub fn verify(&self, committee: &Committee, verify: bool) -> ConsensusResult<()> {
        // Ensure the QC has a quorum.
        let mut weight = 0;
        let mut used = HashSet::new();
        for (name, _) in self.votes.iter() {
            ensure!(!used.contains(name), ConsensusError::AuthorityReuse(*name, format!("QC{}", self.digest())));
            let voting_rights = committee.stake(name);
            ensure!(voting_rights > 0, ConsensusError::UnknownAuthority(*name));
            used.insert(*name);
            weight += voting_rights;
        }
        ensure!(
            weight >= committee.quorum_threshold(),
            ConsensusError::QCRequiresQuorum
        );

        // Check the signatures.
        Signature::verify_batch(&self.digest(), &self.votes, verify).map_err(ConsensusError::from)
    }

    //SPECULOR
    pub fn verifyNoThrow(&self, committee: &Committee, verify: bool) -> ConsensusResult<Option<bool>> {
        // Ensure the QC has a quorum.
        let mut weight = 0;
        let mut used = HashSet::new();
        for (name, _) in self.votes.iter() {
            ensure!(!used.contains(name), ConsensusError::AuthorityReuse(*name, format!("QC{}", self.digest())));
            let voting_rights = committee.stake(name);
            ensure!(voting_rights > 0, ConsensusError::UnknownAuthority(*name));
            used.insert(*name);
            weight += voting_rights;
        }
        ensure!(
            weight >= committee.quorum_threshold(),
            ConsensusError::QCRequiresQuorum
        );

        // Check the signatures.
        if verify {
            return Ok(Some(Signature::verify_batch(&self.digest(), &self.votes, true).map_err(ConsensusError::from).is_ok()));
        }
        Ok(None)
    }

    pub fn isGenesis(&self) -> bool {
        let genesis = QC::genesis();
        self.hash == genesis.hash && self.round == genesis.round
    }

    pub fn digestVotes(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(&self.hash);
        hasher.update(self.round.to_le_bytes());
        for (author, signature) in &self.votes {
            hasher.update(author.0);
            hasher.update(signature.flatten());
        }
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

impl Hash for QC {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(&self.hash);
        hasher.update(self.round.to_le_bytes());
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

impl fmt::Debug for QC {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "QC(h={}, r={})", self.hash, self.round)
    }
}

// impl PartialEq for QC {
//     fn eq(&self, other: &Self) -> bool {
//         self.hash == other.hash && self.round == other.round
//     }
// }

#[derive(Clone, Serialize, Deserialize)]
pub struct Timeout {
    pub high_qc: QC,
    pub round: Round,
    pub author: PublicKey,
    pub signature: Signature,
}

impl Timeout {
    pub async fn new(
        high_qc: QC,
        round: Round,
        author: PublicKey,
        mut signature_service: SignatureService,
    ) -> (Self, Digest) {
        let timeout = Self {
            high_qc,
            round,
            author,
            signature: Signature::default(),
        };
        let digest = timeout.digest();
        let signature = signature_service.request_signature(digest.clone()).await;
        (Self {
            signature,
            ..timeout
        }, digest)
    }

    pub fn verifyConditional(&self, committee: &Committee, verify: bool) -> ConsensusResult<()> {
        // Ensure the authority has voting rights.
        ensure!(
            committee.stake(&self.author) > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        self.signature.verify(&self.digest(), &self.author, verify)?;

        // Check the embedded QC.
        if self.high_qc != QC::genesis() {
            self.high_qc.verify(committee, verify)?;
        }
        Ok(())
    }

    //SPECULOR
    pub fn verify(&self, committee: &Committee) -> ConsensusResult<Option<bool>> {
        // Ensure the authority has voting rights.
        ensure!(
            committee.stake(&self.author) > 0,
            ConsensusError::UnknownAuthority(self.author)
        );

        // Check the signature.
        Ok(Some(self.signature.verify(&self.digest(), &self.author, true).is_ok()))

        // Check the embedded QC.
        // if !self.high_qc.isGenesis() {
        //     self.high_qc.verify(committee, verify)?;
        // }
    }
}

impl Hash for Timeout {
    fn digest(&self) -> Digest {
        let mut hasher = Sha512::new();
        hasher.update(self.round.to_le_bytes());
        hasher.update(self.high_qc.round.to_le_bytes());
        Digest(hasher.finalize().as_slice()[..32].try_into().unwrap())
    }
}

impl fmt::Debug for Timeout {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "TV(a={}, r={}, qc={:?})", self.author, self.round, self.high_qc)
    }
}

#[derive(Clone, Serialize, Deserialize, Hash, PartialEq, Eq)]
pub struct TC {
    pub round: Round,
    pub votes: Vec<(PublicKey, Signature, Round)>,
}

impl TC {
    pub fn verifyConditional(&self, committee: &Committee, verify: bool) -> ConsensusResult<()> {
        // Ensure the QC has a quorum.
        let mut weight = 0;
        let mut used = HashSet::new();
        for (name, _, _) in self.votes.iter() {
            ensure!(!used.contains(name), ConsensusError::AuthorityReuse(*name, format!("TC{}", self.round)));
            let voting_rights = committee.stake(name);
            ensure!(voting_rights > 0, ConsensusError::UnknownAuthority(*name));
            used.insert(*name);
            weight += voting_rights;
        }
        ensure!(
            weight >= committee.quorum_threshold(),
            ConsensusError::TCRequiresQuorum
        );

        // Check the signatures.
        for (author, signature, high_qc_round) in &self.votes {
            let mut hasher = Sha512::new();
            hasher.update(self.round.to_le_bytes());
            hasher.update(high_qc_round.to_le_bytes());
            let digest = Digest(hasher.finalize().as_slice()[..32].try_into().unwrap());
            signature.verify(&digest, author, verify)?;
        }
        Ok(())
    }

    pub fn high_qc_rounds(&self) -> Vec<Round> {
        self.votes.iter().map(|(_, _, r)| r).cloned().collect()
    }
}

impl fmt::Debug for TC {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "TC(r={}, qc={:?})", self.round, self.high_qc_rounds())
    }
}

pub enum Verifiable {
    Vote(Vote),
    Block(LightBlock, bool, PublicKey), //contradict
    QC(QC),
    Forgery((QC, PublicKey)),
}

pub enum Verified {
    Vote {
        vote: Vote,
        valid: bool,
    },
    Block {
        block: LightBlock,
        author: bool,
        qc: Option<bool>,
        sender: PublicKey
    },
    QC {
        qc: QC,
        valid: bool,
    },
    Forgery {
        author: PublicKey,
        valid: Vec<PublicKey>,
        invalid: Vec<PublicKey>
    },
}

pub struct ToVerify {
    pub verifiable: Verifiable,
    pub notify: flume::Sender<Verified>,
}

#[derive(PartialEq, Eq, Clone, Debug)]
pub enum Status {
    Pending,
    Valid,
    Invalid,
    Chain //Block
}

impl From<bool> for Status {
    fn from(value: bool) -> Self {
        if value { Status::Valid } else { Status::Invalid }
    }
}

#[derive(Hash, PartialEq, Eq, Clone)]
pub enum Dependent {
    Block(Digest),
    QC(LightQC),
}

impl fmt::Debug for Dependent {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        match self {
            Dependent::Block(digest) => write!(f, "B(d={})", digest),
            Dependent::QC(qc) => write!(f, "QC(h={}, r={})", qc.hash, qc.round),
        }
    }
}