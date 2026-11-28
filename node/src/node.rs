use crate::config::Export as _;
use crate::config::{Committee, ConfigError, Parameters, Secret, MacKeys};
use consensus::{Block, Consensus, Committee as CommitteeOrder};
use crypto::{MacService, SignatureService};
use tracing::info;
use mempool::Mempool;
use store::Store;
use tokio::sync::mpsc::{channel, Receiver};
use mempool::Mode;

/// The default channel capacity for this module.
pub const CHANNEL_CAPACITY: usize = 1_000;

pub struct Node {
    pub commit: Receiver<Block>,
}

impl Node {
    pub async fn new(
        committee_file: &str,
        key_file: &str,
        macKeysFile: &str,
        store_path: &str,
        parameters: Option<String>,
    ) -> Result<Self, ConfigError> {
        let (tx_commit, rx_commit) = channel(CHANNEL_CAPACITY);
        let (tx_consensus_to_mempool, rx_consensus_to_mempool) = channel(CHANNEL_CAPACITY);
        let (tx_mempool_to_consensus, rx_mempool_to_consensus) = channel(CHANNEL_CAPACITY);
        let (txMempoolToConsensus, rxMempoolToConsensus) = channel(CHANNEL_CAPACITY);

        // Read the committee and secret key from file.
        let committee = Committee::read(committee_file)?;
        let committeeOrder = CommitteeOrder::new(committee.consensus.authorities.into_iter().map(|authority| (authority.name, authority.stake, authority.address, authority.faulty)).collect());
        let secret = Secret::read(key_file)?;
        let macKeys = MacKeys::read(macKeysFile)?;
        let name = secret.name;
        let secret_key = secret.secret;

        // Load default parameters if none are specified.
        let parameters = match parameters {
            Some(filename) => Parameters::read(&filename)?,
            None => Parameters::default(),
        };
        let networkDelayMs = parameters.mempool.getNetworkDelay();

        // Make the data store.
        let store = Store::new(store_path, parameters.consensus.inmemory).expect("Failed to create store");
        let blockStore = store.clone();

        // Run the signature service.
        let signature_service = SignatureService::new(secret_key);
        let macService = MacService::new(macKeys.clone());
        let faulty = committeeOrder.faulty(&name).unwrap_or(false);
        let speculor = parameters.consensus.speculor;
        let mode = if speculor { Mode::Speculor } else { Mode::Normal};

        // Make a new mempool.
        Mempool::spawn(
            name,
            committee.mempool,
            parameters.mempool,
            store.clone(),
            rx_consensus_to_mempool,
            tx_mempool_to_consensus,
            txMempoolToConsensus,
            mode,
        );

        // Run the consensus core.
        Consensus::spawn(
            name,
            committeeOrder,
            parameters.consensus,
            signature_service,
            macService,
            blockStore,
            rx_mempool_to_consensus,
            rxMempoolToConsensus,
            tx_consensus_to_mempool,
            tx_commit,
            store,
            faulty,
            mode,
            networkDelayMs
        );

        info!("Node {} successfully booted", name);
        Ok(Self { commit: rx_commit })
    }

    pub fn print_key_file(filename: &str) -> Result<(), ConfigError> {
        Secret::new().write(filename)
    }

    pub async fn analyze_block(&mut self) {
        while let Some(_block) = self.commit.recv().await {
            // This is where we can further process committed block.
        }
    }
}
