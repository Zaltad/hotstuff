mod config;
mod node;

use crate::config::Export as _;
use crate::config::{Committee, Secret, ConfigError};
use crate::node::Node;
use clap::{Parser, Subcommand};
use consensus::CommitteeOrder as ConsensusCommittee;
// use env_logger::Env;
use futures::future::join_all;
use tracing::{error, info};
use mempool::Committee as MempoolCommittee;
use std::fs;
use tokio::task::JoinHandle;
use std::error::Error;
use tracing::Level;
use tracing_subscriber::fmt::format::FmtSpan;
use consensus::Authority;

#[derive(Parser)]
#[clap(author, version, about, long_about = None)]
struct Cli {
    /// Turn debugging information on.
    #[clap(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
    /// The command to execute.
    #[clap(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Generate a new keypair.
    Keys {
        /// The file where to print the new key pair.
        #[clap(short, long, value_parser, value_name = "FILE")]
        filename: String,
    },
    MacKeys {
        #[clap(short, long, value_parser, value_name = "FILE", multiple = true)]
        keys: Vec<String>,
        #[clap(short, long, value_parser, value_name = "PATH", default_value = ".")]
        output: String,
    },
    /// Run a single node.
    Run {
        /// The file containing the node keys.
        #[clap(short, long, value_parser, value_name = "FILE")]
        keys: String,
        /// The file containing committee information.
        #[clap(short, long, value_parser, value_name = "FILE")]
        committee: String,
        #[clap(short = 'm', long, value_parser, value_name = "FILE")]
        macKeys: String,
        /// Optional file containing the node parameters.
        #[clap(short, long, value_parser, value_name = "FILE")]
        parameters: Option<String>,
        /// The path where to create the data store.
        #[clap(short, long, value_parser, value_name = "PATH")]
        store: String,
    },
    /// Deploy a local testbed with the specified number of nodes.
    Deploy {
        #[clap(short, long, value_parser = clap::value_parser!(u16).range(4..))]
        nodes: u16,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let cli = Cli::parse();

    let log_level = match cli.verbose {
        0 => Level::ERROR,//"error",
        1 => Level::WARN,//"warn",
        2 => Level::INFO,//"info",
        3 => Level::DEBUG,//"debug",
        _ => Level::TRACE,//"trace",
    };
    let subscriber = tracing_subscriber::fmt()
        .compact()
        .with_file(false)
        .with_line_number(false)
        .with_thread_ids(true)
        .with_target(true)
        .with_max_level(log_level)
        .with_ansi(false)
        .with_span_events(FmtSpan::CLOSE)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber)?;
    // let mut logger = env_logger::Builder::from_env(Env::default().default_filter_or(log_level));
    // #[cfg(feature = "benchmark")]
    // logger.format_timestamp_millis();
    // logger.init();

    match cli.command {
        Command::Keys { filename } => {
            if let Err(e) = Node::print_key_file(&filename) {
                error!("{}", e);
            }
        }
        Command::MacKeys { keys, output } => {
            if let Err(e) = generateMacKeyFiles(&keys, &output) {
                error!("{}", e);
            }
        }
        Command::Run {
            keys,
            committee,
            parameters,
            store,
            macKeys,
        } => match Node::new(&committee, &keys, &macKeys, &store, parameters).await {
            Ok(mut node) => {
                // let now = std::time::Instant::now();
                let mut sigterm = tokio::signal::unix::signal(
                    tokio::signal::unix::SignalKind::terminate(),
                )?;
                tokio::select! {
                    res = tokio::spawn(async move { node.analyze_block().await; }) => {
                        res.expect("Failed to analyze committed blocks");
                    }
                    _ = sigterm.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
                let s = crypto::metrics::snapshot();
                info!(
                    "METRICS_BREAKDOWN networkNs={} consensusNs={} macNs={} sigNs={} mempoolNs={} speculationNs={} dbNs={} syncNs={} proposeNs={} quorumWaitNs={} specWaitNs={}",
                    s.networkNs,
                    s.consensusNs,
                    s.macNs,
                    s.sigNs,
                    s.mempoolNs,
                    s.speculationNs,
                    s.dbNs,
                    s.syncNs,
                    s.proposeNs,
                    s.quorumWaitNs,
                    s.specWaitNs
                );
                let _ = std::io::Write::flush(&mut std::io::stderr());
                std::process::exit(0);
            }
            Err(e) => error!("{}", e),
        },
        Command::Deploy { nodes } => match deploy_testbed(nodes) {
            Ok(handles) => {
                let _ = join_all(handles).await;
            }
            Err(e) => error!("Failed to deploy testbed: {}", e),
        },
    }
    Ok(())
}

fn deploy_testbed(nodes: u16) -> Result<Vec<JoinHandle<()>>, Box<dyn std::error::Error>> {
    let keys: Vec<_> = (0..nodes).map(|_| Secret::new()).collect();
    let names: Vec<_> = keys.iter().map(|k| k.name).collect();

    // Print the committee file.
    let mempool_committee = MempoolCommittee::new(
        keys.iter()
            .enumerate()
            .map(|(i, key)| {
                let name = key.name;
                let stake = 1;
                let front = format!("127.0.0.1:{}", 25_000 + i).parse().unwrap();
                let mempool = format!("127.0.0.1:{}", 25_100 + i).parse().unwrap();
                (name, stake, front, mempool)
            })
            .collect(),
    );
    let consensus_committee = ConsensusCommittee { //ConsensusCommittee::new(
        authorities: keys.iter()
            .enumerate()
            .map(|(i, key)| {
                let name = key.name;
                let stake = 1;
                let addresses = format!("127.0.0.1:{}", 25_200 + i).parse().unwrap();
                // (name, stake, addresses, false)
                Authority { name, stake, address: addresses, faulty: false }
            })
            .collect(),
        //);
    };
    let committee_file = "committee.json";
    let _ = fs::remove_file(committee_file);
    Committee {
        mempool: mempool_committee,
        consensus: consensus_committee,
    }
    .write(committee_file)?;
    let macMaps = config::generatePairwiseMacKeys(&names);

    // Write the key files and spawn all nodes.
    keys.iter().zip(macMaps.into_iter())
        .enumerate()
        .map(|(i, (keypair, macMap))| {
            let key_file = format!("node_{}.json", i);
            let _ = fs::remove_file(&key_file);
            keypair.write(&key_file)?;
            let macFile = format!("mac_{}.json", i);
            let _ = fs::remove_file(&macFile);
            macMap.write(&macFile)?;

            let store_path = format!("db_{}", i);
            let _ = fs::remove_dir_all(&store_path);

            Ok(tokio::spawn(async move {
                match Node::new(committee_file, &key_file, &macFile, &store_path, None).await {
                    Ok(mut node) => {
                        // Sink the commit channel.
                        while node.commit.recv().await.is_some() {}
                    }
                    Err(e) => error!("{}", e),
                }
            }))
        })
        .collect::<Result<_, Box<dyn std::error::Error>>>()
}

fn generateMacKeyFiles(keyFiles: &[String], outputDir: &str) -> Result<(), ConfigError> {
    let names: Vec<_> = keyFiles.iter().map(|f| Secret::read(f).map(|s| s.name)).collect::<Result<_, _>>()?;
    for (i, map) in config::generatePairwiseMacKeys(&names).into_iter().enumerate() {
        map.write(&format!("{}/.mac-{}.json", outputDir, i))?;
    }
    Ok(())
}
