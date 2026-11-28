use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

static NETWORK_NS: AtomicU64 = AtomicU64::new(0);
static CONSENSUS_NS: AtomicU64 = AtomicU64::new(0);
static MAC_NS: AtomicU64 = AtomicU64::new(0);
static SIGNATURE_NS: AtomicU64 = AtomicU64::new(0);
static MEMPOOL_NS: AtomicU64 = AtomicU64::new(0);
static SPECULATION_NS: AtomicU64 = AtomicU64::new(0);
static DB_NS: AtomicU64 = AtomicU64::new(0);
static SYNC_NS: AtomicU64 = AtomicU64::new(0);
static PROPOSE_NS: AtomicU64 = AtomicU64::new(0);
static QUORUM_WAIT_NS: AtomicU64 = AtomicU64::new(0);
static SPEC_WAIT_NS: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone, Copy, Default)]
pub struct MetricsSnapshot {
    pub networkNs: u64,
    pub consensusNs: u64,
    pub macNs: u64,
    pub sigNs: u64,
    pub mempoolNs: u64,
    pub speculationNs: u64,
    pub dbNs: u64,
    pub syncNs: u64,
    pub proposeNs: u64,
    pub quorumWaitNs: u64,
    pub specWaitNs: u64,
}

#[inline]
fn toNs(d: Duration) -> u64 {
    d.as_nanos().min(u64::MAX as u128) as u64
}

#[inline]
pub fn addNetwork(d: Duration) {
    NETWORK_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addNetworkNs(ns: u64) {
    NETWORK_NS.fetch_add(ns, Ordering::Relaxed);
}

#[inline]
pub fn addConsensus(d: Duration) {
    CONSENSUS_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addConsensusNs(ns: u64) {
    CONSENSUS_NS.fetch_add(ns, Ordering::Relaxed);
}

#[inline]
pub fn addMac(d: Duration) {
    MAC_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addSignature(d: Duration) {
    SIGNATURE_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addMempool(d: Duration) {
    MEMPOOL_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addSpeculation(d: Duration) {
    SPECULATION_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addSpeculationNs(ns: u64) {
    SPECULATION_NS.fetch_add(ns, Ordering::Relaxed);
}

#[inline]
pub fn addDb(d: Duration) {
    DB_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addSync(d: Duration) {
    SYNC_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addPropose(d: Duration) {
    PROPOSE_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addQuorumWait(d: Duration) {
    QUORUM_WAIT_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

#[inline]
pub fn addSpecWait(d: Duration) {
    SPEC_WAIT_NS.fetch_add(toNs(d), Ordering::Relaxed);
}

pub fn snapshot() -> MetricsSnapshot {
    MetricsSnapshot {
        networkNs: NETWORK_NS.load(Ordering::Relaxed),
        consensusNs: CONSENSUS_NS.load(Ordering::Relaxed),
        macNs: MAC_NS.load(Ordering::Relaxed),
        sigNs: SIGNATURE_NS.load(Ordering::Relaxed),
        mempoolNs: MEMPOOL_NS.load(Ordering::Relaxed),
        speculationNs: SPECULATION_NS.load(Ordering::Relaxed),
        dbNs: DB_NS.load(Ordering::Relaxed),
        syncNs: SYNC_NS.load(Ordering::Relaxed),
        proposeNs: PROPOSE_NS.load(Ordering::Relaxed),
        quorumWaitNs: QUORUM_WAIT_NS.load(Ordering::Relaxed),
        specWaitNs: SPEC_WAIT_NS.load(Ordering::Relaxed),
    }
}
