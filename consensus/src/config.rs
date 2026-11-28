use crypto::PublicKey;
use tracing::info;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;

pub type Stake = u32;

#[derive(Serialize, Deserialize)]
pub struct Parameters {
    pub timeout_delay: u64,
    pub sync_retry_delay: u64,
    pub verify: bool,
    pub vrf_threads: u64,
    pub mempool: bool,
    pub speculor: bool,
    pub inmemory: bool,
    pub bulk_verify: bool,
    pub block_store: bool,
    pub grace: bool,
    pub one_ahead: bool,
    pub single: bool,
}

impl Default for Parameters {
    fn default() -> Self {
        Self {
            timeout_delay: 5_000,
            sync_retry_delay: 10_000,
            verify: true,
            vrf_threads: 2,
            mempool: true,
            speculor: true,
            inmemory: false,
            bulk_verify: true,
            block_store: false,
            grace: false,
            one_ahead: false,
            single: false,
        }
    }
}

impl Parameters {
    pub fn log(&self, committee: &Committee, name: &PublicKey) {
        // NOTE: These log entries are used to compute performance.
        info!("Timeout delay set to {} rounds", self.timeout_delay);
        info!("Sync retry delay set to {} ms", self.sync_retry_delay);
        info!("verify {}", self.verify);
        info!("vrf_threads {}", self.vrf_threads);
        info!("mempool {}", self.mempool);
        info!("speculor {}", self.speculor);
        info!("inMemory {}", self.inmemory);
        info!("bulk_verify {}", self.bulk_verify);
        info!("block_store {}", self.block_store);
        info!("grace {}", self.grace);
        info!("oneAhead {}", self.one_ahead);
        info!("single {}", self.single);
        if let Some(faulty) = committee.faulty(&name) {
            info!("faulty {}", faulty);
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Authority {
    pub stake: Stake,
    pub address: SocketAddr,
    pub faulty: bool,
    pub name: PublicKey,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct Committee {
    pub authorities: HashMap<PublicKey, Authority>,
    pub order: Vec<PublicKey>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct CommitteeOrder {
    pub authorities: Vec<Authority>,
}

impl Committee {
    pub fn new(info: Vec<(PublicKey, Stake, SocketAddr, bool)>) -> Self {
        let order = info.iter().map(|(name, _, _, _)| name.clone()).collect();
        Self {
            authorities: info
                .into_iter()
                .map(|(name, stake, address, faulty)| {
                    let authority = Authority { stake, address, faulty, name };
                    (name, authority)
                })
                .collect(),
            order
        }
    }

    pub fn size(&self) -> usize {
        self.authorities.len()
    }

    pub fn stake(&self, name: &PublicKey) -> Stake {
        self.authorities.get(name).map_or_else(|| 0, |x| x.stake)
    }

    fn totalVotes(&self) -> Stake {
        self.authorities.values().map(|x| x.stake).sum()
    }

    pub fn quorum_threshold(&self) -> Stake {
        // If N = 3f + 1 + k (0 <= k < 3)
        // then (2 N + 3) / 3 = 2f + 1 + (2k + 2)/3 = 2f + 1 + k = N - f
        let total_votes: Stake = self.totalVotes();
        2 * total_votes / 3 + 1
    }

    pub fn forgeryThreshold(&self, valid: &Vec<PublicKey>) -> bool {
        let totalVotes: Stake = self.totalVotes();
        //2 * (N - f) - N = N - 2f = (N - f) - f
        2 * self.quorum_threshold() - totalVotes <= valid.iter().map(|x| self.stake(x)).sum()
    }

    pub fn address(&self, name: &PublicKey) -> Option<SocketAddr> {
        self.authorities.get(name).map(|x| x.address)
    }

    pub fn authority(&self, name: &PublicKey) -> Option<&Authority> {
        self.authorities.get(name)
    }

    pub fn faulty(&self, name: &PublicKey) -> Option<bool> {
        self.authority(name).map(|x| x.faulty)
    }

    pub fn broadcast_addresses(&self, myself: &PublicKey) -> Vec<(PublicKey, SocketAddr)> {
        self.authorities
            .iter()
            .filter(|(name, _)| name != &myself)
            .map(|(name, x)| (*name, x.address))
            .collect()
    }
}
