use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::sync::atomic::{AtomicU32, Ordering};

use parking_lot::Mutex;
use sing::BoxStream;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::sync::Notify;

use crate::data::{
    CMD_SUBMIT, CMD_UNLINK, DataHeader, NON_ISO_PACKET_COUNT, RET_SUBMIT, RET_UNLINK,
    SubmitCommand, SubmitResponse, UnlinkCommand, read_data_header, read_submit_response_body,
    read_unlink_response_body, write_submit_command, write_unlink_command,
};
use crate::error::UsbIpError;

struct TxnState {
    canceling: bool,
    terminal: bool,
    result: Option<Result<SubmitResponse, UsbIpError>>,
}

pub struct UrbTransaction {
    peer: Weak<UsbIpPeer>,
    seq_num: u32,
    direction: u32,
    state: Mutex<TxnState>,
    done: Notify,
}

impl UrbTransaction {
    pub fn seq_num(&self) -> u32 {
        self.seq_num
    }

    pub fn direction(&self) -> u32 {
        self.direction
    }

    pub async fn wait(&self) -> Result<SubmitResponse, UsbIpError> {
        loop {
            let notified = self.done.notified();
            {
                let mut g = self.state.lock();
                if let Some(res) = g.result.take() {
                    return res;
                }
                if g.terminal {
                    return Err(UsbIpError::PeerClosed);
                }
            }
            notified.await;
        }
    }

    pub async fn cancel(&self) -> Result<(), UsbIpError> {
        {
            let mut g = self.state.lock();
            if g.terminal || g.canceling {
                return Ok(());
            }
            g.canceling = true;
        }
        if let Some(peer) = self.peer.upgrade()
            && let Err(e) = peer.send_unlink(self.seq_num).await
        {
            self.finalize(Err(UsbIpError::Canceled));
            return Err(e);
        }
        Ok(())
    }

    fn finalize(&self, res: Result<SubmitResponse, UsbIpError>) {
        let mut g = self.state.lock();
        if g.terminal {
            return;
        }
        g.terminal = true;
        if g.canceling && res.is_ok() {
            g.result = Some(Err(UsbIpError::Canceled));
        } else {
            g.result = Some(res);
        }
        drop(g);
        self.done.notify_waiters();
    }
}

struct PendingEntry {
    txn: Arc<UrbTransaction>,
    dev_id: u32,
}

struct PendingState {
    closed: bool,
    pending: HashMap<u32, PendingEntry>,
    unlink_bindings: HashMap<u32, u32>,
}

/// Client-side USB/IP data stream peer multiplexing `CMD_SUBMIT` and `CMD_UNLINK` transactions.
pub struct UsbIpPeer {
    writer: tokio::sync::Mutex<WriteHalf<BoxStream>>,
    seq: AtomicU32,
    pending: Mutex<PendingState>,
    done: Notify,
}

impl UsbIpPeer {
    pub fn new(conn: BoxStream) -> Arc<Self> {
        let (mut rd, wr) = tokio::io::split(conn);
        let peer = Arc::new(Self {
            writer: tokio::sync::Mutex::new(wr),
            seq: AtomicU32::new(0),
            pending: Mutex::new(PendingState {
                closed: false,
                pending: HashMap::new(),
                unlink_bindings: HashMap::new(),
            }),
            done: Notify::new(),
        });

        let peer_rx = peer.clone();
        tokio::spawn(async move {
            while let Ok(hdr) = read_data_header(&mut rd).await {
                match hdr.command {
                    RET_SUBMIT => {
                        let dir_opt = peer_rx
                            .pending
                            .lock()
                            .pending
                            .get(&hdr.seq_num)
                            .map(|e| e.txn.direction());
                        let Some(dir) = dir_opt else {
                            break;
                        };
                        let Ok(resp) = read_submit_response_body(&mut rd, hdr, dir).await else {
                            break;
                        };
                        let entry = peer_rx.pending.lock().pending.remove(&hdr.seq_num);
                        if let Some(e) = entry {
                            e.txn.finalize(Ok(resp));
                        }
                    }
                    RET_UNLINK => {
                        if read_unlink_response_body(&mut rd, hdr).await.is_err() {
                            break;
                        }
                        let entry = {
                            let mut g = peer_rx.pending.lock();
                            g.unlink_bindings
                                .remove(&hdr.seq_num)
                                .and_then(|sub_seq| g.pending.remove(&sub_seq))
                        };
                        if let Some(e) = entry {
                            e.txn.finalize(Err(UsbIpError::Canceled));
                        }
                    }
                    _ => break,
                }
            }
            peer_rx.drain_all();
        });

        peer
    }

    pub async fn submit(self: &Arc<Self>, mut cmd: SubmitCommand) -> Result<Arc<UrbTransaction>, UsbIpError> {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        cmd.header.command = CMD_SUBMIT;
        cmd.header.seq_num = seq;
        if cmd.number_of_packets == 0 && cmd.iso_packets.is_empty() {
            cmd.number_of_packets = NON_ISO_PACKET_COUNT;
        }

        let txn = Arc::new(UrbTransaction {
            peer: Arc::downgrade(self),
            seq_num: seq,
            direction: cmd.header.direction,
            state: Mutex::new(TxnState {
                canceling: false,
                terminal: false,
                result: None,
            }),
            done: Notify::new(),
        });

        {
            let mut g = self.pending.lock();
            if g.closed {
                return Err(UsbIpError::PeerClosed);
            }
            g.pending.insert(
                seq,
                PendingEntry {
                    txn: txn.clone(),
                    dev_id: cmd.header.dev_id,
                },
            );
        }

        let mut wr = self.writer.lock().await;
        if let Err(e) = write_submit_command(&mut *wr, &cmd).await {
            self.pending.lock().pending.remove(&seq);
            return Err(e);
        }
        Ok(txn)
    }

    async fn send_unlink(&self, submit_seq: u32) -> Result<(), UsbIpError> {
        let unlink_seq = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
        let dev_id = {
            let mut g = self.pending.lock();
            if g.closed {
                return Ok(());
            }
            let Some(entry) = g.pending.get(&submit_seq) else {
                return Ok(());
            };
            let d = entry.dev_id;
            g.unlink_bindings.insert(unlink_seq, submit_seq);
            d
        };

        let mut wr = self.writer.lock().await;
        let cmd = UnlinkCommand {
            header: DataHeader {
                command: CMD_UNLINK,
                seq_num: unlink_seq,
                dev_id,
                direction: 0,
                endpoint: 0,
            },
            seq_num: submit_seq,
        };
        if let Err(e) = write_unlink_command(&mut *wr, &cmd).await {
            self.pending.lock().unlink_bindings.remove(&unlink_seq);
            return Err(e);
        }
        Ok(())
    }

    fn drain_all(&self) {
        let entries: Vec<PendingEntry> = {
            let mut g = self.pending.lock();
            if g.closed {
                return;
            }
            g.closed = true;
            g.unlink_bindings.clear();
            g.pending.drain().map(|(_, v)| v).collect()
        };
        for e in entries {
            e.txn.finalize(Err(UsbIpError::PeerClosed));
        }
        self.done.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.pending.lock().closed
    }

    pub async fn wait_closed(&self) {
        loop {
            let notified = self.done.notified();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    pub async fn close(&self) {
        {
            let mut wr = self.writer.lock().await;
            let _ = wr.shutdown().await;
        }
        self.drain_all();
    }
}
