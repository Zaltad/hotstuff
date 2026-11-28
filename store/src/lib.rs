use std::collections::{HashMap, VecDeque, HashSet};
use std::time::Instant;
use tokio::sync::mpsc::{channel, Sender};
use tokio::sync::oneshot;
use tracing::instrument;
use crypto::Digest;
use rocksdb::{DBCompressionType, Options, ReadOptions};
use rocksdb::BlockBasedOptions;

#[cfg(test)]
#[path = "tests/store_tests.rs"]
pub mod store_tests;

pub type StoreError = rocksdb::Error;
type StoreResult<T> = Result<T, StoreError>;

type Key = Vec<u8>;
type Value = Vec<u8>;

pub enum StoreCommand {
    Write(Key, Value),
    Read(Key, oneshot::Sender<StoreResult<Option<Value>>>),
    Exist(Vec<Digest>, oneshot::Sender<Vec<Digest>>),
    NotifyRead(Key, oneshot::Sender<StoreResult<Value>>),
}

#[derive(Clone)]
pub struct Store {
    channel: Sender<StoreCommand>,
}

impl Store {
    pub fn new(path: &str, inMemory: bool) -> StoreResult<Self> {
        let db = if inMemory {
            let mut options = Options::default();
            options.create_if_missing(true);

            options.set_allow_mmap_reads(true); //options.allow_mmap_reads = true;

            let mut opts = BlockBasedOptions::default(); //BlockBasedTableOptions table_options;
            opts.set_bloom_filter(10.0, true); //table_options.filter_policy.reset(NewBloomFilterPolicy(10, true));
            opts.disable_cache(); //table_options.no_block_cache = true;
            opts.set_block_restart_interval(4); //table_options.block_restart_interval = 4;
            options.set_block_based_table_factory(&opts); //options.table_factory.reset(NewBlockBasedTableFactory(table_options));

            options.set_compression_type(DBCompressionType::None); //options.compression = rocksdb::CompressionType::kNoCompression;

            options.set_level_zero_file_num_compaction_trigger(1); //options.level0_file_num_compaction_trigger = 1;
            // options.set_max_background_flushes(8); //options.max_background_flushes = 8;
            // options.set_max_background_compactions(8); //options.max_background_compactions = 8;
            options.set_max_background_jobs(8);
            options.set_max_subcompactions(4); //options.max_subcompactions = 4;

            options.set_max_open_files(-1); //options.max_open_files = -1;
            rocksdb::DB::open(&options, path)?
        } else { rocksdb::DB::open_default(path)? };
        let mut ro = ReadOptions::default();
        ro.set_verify_checksums(false);
        let mut obligations = HashMap::<_, VecDeque<oneshot::Sender<_>>>::new();
        let mut present = HashSet::new(); //in-memory cache, can be bloom filter to avoid read from disk
        let (tx, mut rx) = channel(100);
        std::thread::spawn(move || {
            while let Some(command) = rx.blocking_recv() {
                match command {
                    StoreCommand::Write(key, value) => {
                        let now = Instant::now();
                        let _ = db.put(&key, &value);
                        crypto::metrics::addDb(now.elapsed());
                        if let Some(mut senders) = obligations.remove(&key) {
                            while let Some(s) = senders.pop_front() {
                                let _ = s.send(Ok(value.clone()));
                            }
                        }
                        present.insert(key);
                    }
                    StoreCommand::Read(key, sender) => {
                        let now = Instant::now();
                        let response = if inMemory { db.get_opt(&key, &ro) } else { db.get(&key) };
                        crypto::metrics::addDb(now.elapsed());
                        let _ = sender.send(response);
                    }
                    StoreCommand::Exist(key, sender) => {
                        let now = Instant::now();
                        let response = key.into_iter().filter(|key| !present.contains(&key.to_vec())).collect();
                        crypto::metrics::addDb(now.elapsed());
                        let _ = sender.send(response);
                    }
                    StoreCommand::NotifyRead(key, sender) => {
                        let now = Instant::now();
                        let response = if inMemory { db.get_opt(&key, &ro) } else { db.get(&key) };
                        crypto::metrics::addDb(now.elapsed());
                        match response {
                            Ok(None) => obligations
                                .entry(key)
                                .or_insert_with(VecDeque::new)
                                .push_back(sender),
                            _ => {
                                let _ = sender.send(response.map(|x| x.unwrap()));
                            }
                        }
                    }
                }
            }
        });
        Ok(Self { channel: tx })
    }

    pub async fn write(&self, key: Key, value: Value, _block: bool) {
        if let Err(e) = self.channel.send(StoreCommand::Write(key, value)).await {
            panic!("Failed to send Write command to store: {}", e);
        }
    }

    #[instrument(level = "trace", skip_all)]
    pub async fn read(&self, key: Key, _block: bool) -> StoreResult<Option<Value>> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self.channel.send(StoreCommand::Read(key, sender)).await {
            panic!("Failed to send Read command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to Read command from store")
    }

    pub async fn exist(&self, key: Vec<Digest>) -> Vec<Digest> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self.channel.send(StoreCommand::Exist(key, sender)).await {
            panic!("Failed to send Exist command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to Exist command from store")
    }

    pub async fn notify_read(&mut self, key: Key, _block: bool) -> StoreResult<Value> {
        let (sender, receiver) = oneshot::channel();
        if let Err(e) = self
            .channel
            .send(StoreCommand::NotifyRead(key, sender))
            .await
        {
            panic!("Failed to send NotifyRead command to store: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive reply to NotifyRead command from store")
    }
}
