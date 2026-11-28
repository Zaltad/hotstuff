// Copyright(C) Facebook, Inc. and its affiliates.
use crate::error::NetworkError;
use bytes::Bytes;
use futures::sink::SinkExt as _;
use futures::stream::StreamExt as _;
use tracing::{info, warn};
use rand::prelude::SliceRandom as _;
use rand::rngs::SmallRng;
use rand::SeedableRng as _;
use std::cmp::min;
use std::collections::{HashMap, VecDeque};
use std::fmt::Debug;
use std::net::SocketAddr;
use std::time::Instant;
use tokio::net::TcpStream;
use tokio::sync::mpsc::{channel, Receiver, Sender};
use tokio::sync::oneshot;
use tokio::time::{sleep, Duration, sleep_until};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

pub fn deliverAt(d: Duration) -> Option<tokio::time::Instant> {
    if d.is_zero() {
        None
    } else {
        Some(tokio::time::Instant::now() + d)
    }
}

pub async fn waitUntil(deliverAt: Option<tokio::time::Instant>) {
    let deadline = match deliverAt {
        Some(t) => t,
        None => return,
    };
    // const SPIN_WINDOW: std::time::Duration = std::time::Duration::from_millis(2);
    // loop {
        let now = tokio::time::Instant::now();
        if now >= deadline {
            return;
        }
        // let remaining = deadline - now;
        // if remaining > SPIN_WINDOW {
        //     sleep(remaining - SPIN_WINDOW).await;
        // } else {
        //     tokio::task::yield_now().await;
        // }
    // }
    sleep_until(deadline).await;
}

#[cfg(test)]
#[path = "tests/reliable_sender_tests.rs"]
pub mod reliable_sender_tests;

/// Convenient alias for cancel handlers returned to the caller task.
pub type CancelHandler = oneshot::Receiver<Bytes>;
pub type SentHandler = oneshot::Receiver<()>;

/// We keep alive one TCP connection per peer, each connection is handled by a separate task (called `Connection`).
/// We communicate with our 'connections' through a dedicated channel kept by the HashMap called `connections`.
/// This sender is 'reliable' in the sense that it keeps trying to re-transmit messages for which it didn't
/// receive an ACK back (until they succeed or are canceled).
pub struct ReliableSender {
    /// A map holding the channels to our connections.
    connections: HashMap<SocketAddr, Sender<InnerMessage>>,
    /// Small RNG just used to shuffle nodes and randomize connections (not crypto related).
    rng: SmallRng,
    delay: Duration,
}

impl std::default::Default for ReliableSender {
    fn default() -> Self {
        Self::new(Duration::from_nanos(0))
    }
}

impl ReliableSender {
    pub fn new(delay: Duration) -> Self {
        Self {
            connections: HashMap::new(),
            rng: SmallRng::from_entropy(),
            delay,
        }
    }

    /// Helper function to spawn a new connection.
    fn spawn_connection(address: SocketAddr, delay: Duration) -> Sender<InnerMessage> {
        let (tx, rx) = channel(1_000);
        Connection::spawn(address, rx, delay);
        tx
    }

    /// Reliably send a message to a specific address.
    pub async fn send(&mut self, address: SocketAddr, data: Bytes) -> (CancelHandler, SentHandler) {
        let (sender, receiver) = oneshot::channel();
        let (sentTx, sentRx) = oneshot::channel();
        let delay = self.delay;
        self.connections
            .entry(address)
            .or_insert_with(|| Self::spawn_connection(address, delay))
            .send(InnerMessage {
                data,
                cancel_handler: sender,
                sentHandler: sentTx,
            })
            .await
            .expect("Failed to send internal message");
        (receiver, sentRx)
    }

    /// Broadcast the message to all specified addresses in a reliable manner. It returns a vector of
    /// cancel handlers ordered as the input `addresses` vector.
    pub async fn broadcast(
        &mut self,
        addresses: Vec<SocketAddr>,
        data: Bytes,
    ) -> (Vec<CancelHandler>, Vec<SentHandler>) {
        let mut handlers = Vec::new();
        let mut sent = Vec::new();
        for address in addresses {
            let (handler, s) = self.send(address, data.clone()).await;
            handlers.push(handler);
            sent.push(s);
        }
        (handlers, sent)
    }

    /// Pick a few addresses at random (specified by `nodes`) and send the message only to them.
    /// It returns a vector of cancel handlers with no specific order.
    pub async fn lucky_broadcast(
        &mut self,
        mut addresses: Vec<SocketAddr>,
        data: Bytes,
        nodes: usize,
    ) -> (Vec<CancelHandler>, Vec<SentHandler>) {
        addresses.shuffle(&mut self.rng);
        addresses.truncate(nodes);
        self.broadcast(addresses, data).await
    }
}

/// Simple message used by `ReliableSender` to communicate with its connections.
#[derive(Debug)]
struct InnerMessage {
    /// The data to transmit.
    data: Bytes,
    /// The cancel handler allowing the caller task to cancel the transmission of this message
    /// and to be notified of its successfully transmission.
    cancel_handler: oneshot::Sender<Bytes>,
    sentHandler: oneshot::Sender<()>,
}

/// A connection is responsible to reliably establish (and keep alive) a connection with a single peer.
struct Connection {
    /// The destination address.
    address: SocketAddr,
    /// Channel from which the connection receives its commands.
    receiver: Receiver<InnerMessage>,
    /// The initial delay to wait before re-attempting a connection (in ms).
    retry_delay: u64,
    /// Buffer keeping all messages that need to be re-transmitted.
    buffer: VecDeque<((Bytes, oneshot::Sender<Bytes>, bool, Option<oneshot::Sender<()>>), Option<tokio::time::Instant>)>, //attempted
    delay: Duration,
}

impl Connection {
    fn spawn(address: SocketAddr, receiver: Receiver<InnerMessage>, delay: Duration) {
        tokio::spawn(async move {
            Self {
                address,
                receiver,
                retry_delay: 200,
                buffer: VecDeque::new(),
                delay,
            }
            .run()
            .await;
        });
    }

    /// Main loop trying to connect to the peer and transmit messages.
    async fn run(&mut self) {
        let mut delay = self.retry_delay;
        let mut retry = 0;
        loop {
            match TcpStream::connect(self.address).await {
                Ok(stream) => {
                    info!("Outgoing connection established with {}", self.address);

                    // Reset the delay.
                    delay = self.retry_delay;
                    retry = 0;

                    // Try to transmit all messages in the buffer and keep transmitting incoming messages.
                    // The following function only returns if there is an error.
                    let error = self.keep_alive(stream).await;
                    warn!("{}", error);
                }
                Err(e) => {
                    warn!("{}", NetworkError::FailedToConnect(self.address, retry, e));
                    let timer = sleep(Duration::from_millis(delay));
                    tokio::pin!(timer);

                    'waiter: loop {
                        tokio::select! {
                            // Wait an increasing delay before attempting to reconnect.
                            () = &mut timer => {
                                delay = min(2*delay, 60_000);
                                retry +=1;
                                break 'waiter;
                            },

                            // Drain the channel into the buffer to not saturate the channel and block the caller task.
                            // The caller is responsible to cleanup the buffer through the cancel handlers.
                            Some(InnerMessage{data, cancel_handler, sentHandler}) = self.receiver.recv() => {
                                self.buffer.push_back(((data, cancel_handler, false, Some(sentHandler)), deliverAt(self.delay)));
                                self.buffer.retain(|((_, handler, attempted, _), _)| !handler.is_closed() || !attempted);
                            }
                        }
                    }
                }
            }
        }
    }

    /// Transmit messages once we have established a connection.
    async fn keep_alive(&mut self, stream: TcpStream) -> NetworkError {
        // This buffer keeps all messages and handlers that we have successfully transmitted but for
        // which we are still waiting to receive an ACK.
        let mut pending_replies = VecDeque::new();
        let mut delayedOutgoing: VecDeque<((Bytes, oneshot::Sender<Bytes>, bool, Option<oneshot::Sender<()>>), tokio::time::Instant)> = VecDeque::new();

        let (mut writer, mut reader) = Framed::new(stream, LengthDelimitedCodec::new()).split();
        let error = 'connection: loop {
            // Try to send all messages of the buffer.
            while let Some(((data, handler, attempted, sentHandler), deliverAt)) = self.buffer.pop_front() {
                // Skip messages that have been cancelled.
                if handler.is_closed() && attempted {
                    continue;
                }

                if matches!(deliverAt, Some(d) if d > tokio::time::Instant::now()) {
                    self.buffer.push_front(((data, handler, attempted, sentHandler), deliverAt));
                    break;
                }
                // Try to send the message.
                let now = Instant::now();
                let res = writer.send(data.clone()).await;
                crypto::metrics::addNetwork(now.elapsed() + self.delay);
                match res {
                    Ok(()) => {
                        // The message has been sent, we remove it from the buffer and add it to
                        // `pending_replies` while we wait for an ACK.
                        pending_replies.push_back((data, handler));
                        if let Some(sh) = sentHandler {
                            let _ = sh.send(());
                        }
                    }
                    Err(e) => {
                        // We failed to send the message, we put it back into the buffer.
                        self.buffer.push_front(((data, handler, true, None), None));
                        break 'connection NetworkError::FailedToSendMessage(self.address, e);
                    }
                }
            }

            let nextDeadline = self.buffer.front().and_then(|(_, d)| *d).into_iter().chain(delayedOutgoing.front().map(|(_, d)| *d)).min();
            // Check if there are any new messages to send or if we get an ACK for messages we already sent.
            tokio::select! {
                Some(InnerMessage{data, cancel_handler, sentHandler}) = self.receiver.recv() => {
                    if self.delay.is_zero() {
                        // Add the message to the buffer of messages to send.
                        self.buffer.push_back(((data, cancel_handler, false, Some(sentHandler)), None));
                    } else {
                        delayedOutgoing.push_back(((data, cancel_handler, false, Some(sentHandler)), tokio::time::Instant::now() + self.delay));
                    }
                },
                () = async { match nextDeadline { Some(d) => waitUntil(Some(d)).await, None => std::future::pending::<()>().await, } } => {
                    let now = tokio::time::Instant::now();
                    while let Some((_, deadline)) = delayedOutgoing.front() {
                        if *deadline <= now {
                            let (x, _) = delayedOutgoing.pop_front().unwrap();
                            self.buffer.push_back((x, None));
                        } else {
                            break;
                        }
                    }
                },
                response = reader.next() => {
                    let (data, handler) = match pending_replies.pop_front() {
                        Some(message) => message,
                        None => break 'connection NetworkError::UnexpectedAck(self.address)
                    };
                    match response {
                        Some(Ok(bytes)) => {
                            match deliverAt(self.delay) {
                                None => {
                                    // Notify the handler that the message has been successfully sent.
                                    let _ = handler.send(bytes.freeze());
                                }
                                deliverAt => {
                                    tokio::spawn(async move {
                                        waitUntil(deliverAt).await;
                                        let _ = handler.send(bytes.freeze());
                                    });
                                }
                            }
                        },
                        _ => {
                            // Something has gone wrong (either the channel dropped or we failed to read from it).
                            // Put the message back in the buffer, we will try to send it again.
                            pending_replies.push_front((data, handler));
                            break 'connection NetworkError::FailedToReceiveAck(self.address);
                        }
                    }
                },
            }
        };

        for (x, _) in delayedOutgoing {
            self.buffer.push_back((x, deliverAt(self.delay)));
        }
        // If we reach this code, it means something went wrong. Put the messages for which we didn't receive an ACK
        // back into the sending buffer, we will try to send them again once we manage to establish a new connection.
        while let Some((data, handler)) = pending_replies.pop_back() {
            self.buffer.push_front(((data, handler, true, None), deliverAt(self.delay)));
        }
        error
    }
}
