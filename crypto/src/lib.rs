pub mod metrics;

// Copyright(C) Facebook, Inc. and its affiliates.
use ed25519_dalek as dalek;
use ed25519_dalek::ed25519;
use ed25519_dalek::Signer as _;
use rand::rngs::OsRng;
use rand::{CryptoRng, RngCore};
use serde::{de, ser, Deserialize, Serialize};
use std::array::TryFromSliceError;
use std::convert::{TryFrom, TryInto};
use std::fmt;
use tokio::sync::mpsc::{channel, Sender};
use tokio::sync::oneshot;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::collections::HashMap;
use tracing::{trace};
use std::time::{Instant};

#[cfg(test)]
#[path = "tests/crypto_tests.rs"]
pub mod crypto_tests;

pub type CryptoError = ed25519::Error;

type HmacSha256 = Hmac<Sha256>;

pub const MAC_KEY_LENGTH: usize = 32;
pub const MAC_TAG_LENGTH: usize = 32;
pub type MacKey = [u8; MAC_KEY_LENGTH];
pub type MacTag = [u8; MAC_TAG_LENGTH];

#[derive(Serialize, Deserialize, Clone)]
pub struct PairMacKey {
    pub sharedSecret: Vec<u8>,
}

impl PairMacKey {
    pub fn new() -> Self {
        let mut key = vec![0u8; 32];
        OsRng.fill_bytes(&mut key);
        Self { sharedSecret: key }
    }

    pub fn sign(&self, message: &[u8]) -> [u8; 32] {
        let macStart = Instant::now();
        let mut mac = HmacSha256::new_from_slice(&self.sharedSecret).expect("HMAC can take key of any size");
        mac.update(message);
        let result = mac.finalize();
        let res = result.into_bytes().into();
        metrics::addMac(macStart.elapsed());
        res
    }

    pub fn verify(&self, message: &[u8], signature: &[u8]) -> bool {
        let macStart = Instant::now();
        let mut mac = HmacSha256::new_from_slice(&self.sharedSecret).expect("HMAC can take key of any size");
        mac.update(message);
        let ok = mac.verify_slice(signature).is_ok();
        metrics::addMac(macStart.elapsed());
        ok
    }
}

#[derive(Clone)]
pub struct MacService {
    keys: HashMap<PublicKey, PairMacKey>,
}

impl MacService {
    pub fn new(keys: HashMap<PublicKey, PairMacKey>) -> Self {
        Self { keys }
    }

    pub fn tag(&self, peer: &PublicKey, bytes: &[u8]) -> Option<[u8; 32]> {
        self.keys.get(peer).map(|key| key.sign(bytes))
    }

    pub fn verify(&self, peer: &PublicKey, bytes: &[u8], tag: &[u8]) -> bool {
        match self.keys.get(peer) {
            Some(key) => key.verify(bytes, tag),
            None => false,
        }
    }
}

/// Represents a hash digest (32 bytes).
#[derive(Hash, PartialEq, Default, Eq, Clone, Deserialize, Serialize, Ord, PartialOrd)]
pub struct Digest(pub [u8; 32]);

impl Digest {
    pub fn to_vec(&self) -> Vec<u8> {
        self.0.to_vec()
    }

    pub fn size(&self) -> usize {
        self.0.len()
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "{}", base64::encode(&self.0))
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "{}", base64::encode(&self.0).get(0..16).unwrap())
    }
}

impl AsRef<[u8]> for Digest {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

impl TryFrom<&[u8]> for Digest {
    type Error = TryFromSliceError;
    fn try_from(item: &[u8]) -> Result<Self, Self::Error> {
        Ok(Digest(item.try_into()?))
    }
}

/// This trait is implemented by all messages that can be hashed.
pub trait Hash {
    fn digest(&self) -> Digest;
}

/// Represents a public key (in bytes).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Ord, PartialOrd, Default)]
pub struct PublicKey(pub [u8; 32]);

impl PublicKey {
    pub fn encode_base64(&self) -> String {
        base64::encode(&self.0[..])
    }

    pub fn decode_base64(s: &str) -> Result<Self, base64::DecodeError> {
        let bytes = base64::decode(s)?;
        let array = bytes[..32]
            .try_into()
            .map_err(|_| base64::DecodeError::InvalidLength)?;
        Ok(Self(array))
    }
}

impl fmt::Debug for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "{}", self.encode_base64())
    }
}

impl fmt::Display for PublicKey {
    fn fmt(&self, f: &mut fmt::Formatter) -> Result<(), fmt::Error> {
        write!(f, "{}", self.encode_base64().get(0..16).unwrap())
    }
}

impl Serialize for PublicKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: ser::Serializer,
    {
        serializer.serialize_str(&self.encode_base64())
    }
}

impl<'de> Deserialize<'de> for PublicKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        let value = Self::decode_base64(&s).map_err(|e| de::Error::custom(e.to_string()))?;
        Ok(value)
    }
}

impl AsRef<[u8]> for PublicKey {
    fn as_ref(&self) -> &[u8] {
        &self.0
    }
}

/// Represents a secret key (in bytes).
pub struct SecretKey([u8; 64]);

impl SecretKey {
    pub fn encode_base64(&self) -> String {
        base64::encode(&self.0[..])
    }

    pub fn decode_base64(s: &str) -> Result<Self, base64::DecodeError> {
        let bytes = base64::decode(s)?;
        let array = bytes[..64]
            .try_into()
            .map_err(|_| base64::DecodeError::InvalidLength)?;
        Ok(Self(array))
    }
}

impl Serialize for SecretKey {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: ser::Serializer,
    {
        serializer.serialize_str(&self.encode_base64())
    }
}

impl<'de> Deserialize<'de> for SecretKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: de::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        let value = Self::decode_base64(&s).map_err(|e| de::Error::custom(e.to_string()))?;
        Ok(value)
    }
}

impl Drop for SecretKey {
    fn drop(&mut self) {
        self.0.iter_mut().for_each(|x| *x = 0);
    }
}

pub fn generate_production_keypair() -> (PublicKey, SecretKey) {
    generate_keypair(&mut OsRng)
}

pub fn generate_keypair<R>(csprng: &mut R) -> (PublicKey, SecretKey)
where
    R: CryptoRng + RngCore,
{
    let keypair = dalek::Keypair::generate(csprng);
    let public = PublicKey(keypair.public.to_bytes());
    let secret = SecretKey(keypair.to_bytes());
    (public, secret)
}

/// Represents an ed25519 signature.
#[derive(Serialize, Deserialize, Clone, Default, Debug, Hash, PartialEq, Eq)]
pub struct Signature {
    part1: [u8; 32],
    part2: [u8; 32],
}

impl Signature {
    // pub fn corrupted(digest: &Digest, secret: &SecretKey) -> Self {
    //     let mut sig = Signature::new(digest, secret);
    //     sig.part1[0] ^= 0xFF;
    //     sig
    // }

    pub fn new(digest: &Digest, secret: &SecretKey) -> Self {
        let now = Instant::now();
        let keypair = dalek::Keypair::from_bytes(&secret.0).expect("Unable to load secret key");
        let sig = keypair.sign(&digest.0).to_bytes();
        let part1 = sig[..32].try_into().expect("Unexpected signature length");
        let part2 = sig[32..64].try_into().expect("Unexpected signature length");
        metrics::addSignature(now.elapsed());
        Signature { part1, part2 }
    }

    pub fn flatten(&self) -> [u8; 64] {
        [self.part1, self.part2]
            .concat()
            .try_into()
            .expect("Unexpected signature length")
    }

    pub fn verify(&self, digest: &Digest, public_key: &PublicKey, verify: bool) -> Result<(), CryptoError> {
        let now = Instant::now();
        let res: Result<(), CryptoError>;
        if !verify {
            res = Ok(());
        } else {
            let signature = ed25519::signature::Signature::from_bytes(&self.flatten())?;
            let key = dalek::PublicKey::from_bytes(&public_key.0)?;
            res = key.verify_strict(&digest.0, &signature);
        }
        let elapsed = now.elapsed();
        metrics::addSignature(elapsed);
        trace!("Elapsed: {:.2?} strict {}", elapsed, digest);
        res
    }

    pub fn verify_batch<'a, I>(digest: &Digest, votes: I, verify: bool) -> Result<(), CryptoError>
    where
        // I: IntoIterator<Item = &'a (PublicKey, Signature)>,
        I: IntoIterator<Item = (&'a PublicKey, &'a Signature)>,
    {
        let now = Instant::now();
        let res: Result<(), CryptoError>;
        if !verify {
            res = Ok(())
        } else {
            let mut messages: Vec<&[u8]> = Vec::new();
            let mut signatures: Vec<dalek::Signature> = Vec::new();
            let mut keys: Vec<dalek::PublicKey> = Vec::new();
            for (key, sig) in votes.into_iter() {
                messages.push(&digest.0[..]);
                signatures.push(ed25519::signature::Signature::from_bytes(&sig.flatten())?);
                keys.push(dalek::PublicKey::from_bytes(&key.0)?);
            }
            res = dalek::verify_batch(&messages[..], &signatures[..], &keys[..]);
        }
        let elapsed = now.elapsed();
        metrics::addSignature(elapsed);
        trace!("Elapsed: {:.2?} batch {}", elapsed, digest);
        res
    }
}

/// This service holds the node's private key. It takes digests as input and returns a signature
/// over the digest (through a oneshot channel).
#[derive(Clone)]
pub struct SignatureService {
    channel: Sender<(Digest, oneshot::Sender<Signature>)>,
}

impl SignatureService {
    pub fn new(secret: SecretKey) -> Self {
        let (tx, mut rx): (Sender<(_, oneshot::Sender<_>)>, _) = channel(100);
        tokio::spawn(async move {
            while let Some((digest, sender)) = rx.recv().await {
                let signature = Signature::new(&digest, &secret);
                let _ = sender.send(signature);
            }
        });
        Self { channel: tx }
    }

    pub async fn request_signature(&mut self, digest: Digest) -> Signature {
        let (sender, receiver): (oneshot::Sender<_>, oneshot::Receiver<_>) = oneshot::channel();
        if let Err(e) = self.channel.send((digest, sender)).await {
            panic!("Failed to send message Signature Service: {}", e);
        }
        receiver
            .await
            .expect("Failed to receive signature from Signature Service")
    }
}
