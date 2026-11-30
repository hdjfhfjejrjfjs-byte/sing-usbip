use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use parking_lot::Mutex;
use sing::BoxStream;
use tokio::io::{AsyncWriteExt, WriteHalf};
use tokio::sync::Notify;

use crate::data::{
    CMD_SUBMIT, CMD_UNLINK, DataHeader, IsoPacketDescriptor, RET_SUBMIT, RET_UNLINK,
    SubmitCommand, SubmitResponse, USBIP_DIR_IN, USBIP_STATUS_ECONNRESET, USBIP_STATUS_EIO,
    UnlinkResponse, read_data_header, read_submit_command_body, read_unlink_command_body,
    write_submit_response, write_unlink_response,
};
use crate::error::UsbIpError;

const MAX_PENDING_SUBMITS: usize = 1024;
const MAX_PENDING_SUBMIT_BYTES: usize = 64 << 20;

#[derive(Debug, Clone)]
pub struct UrbRequest {
    pub command: SubmitCommand,
    pub endpoint: u8,
    pub buffer: Vec<u8>,
    pub iso_packets: Vec<IsoPacketDescriptor>,
}

#[derive(Debug)]
pub struct UrbResponse {
    pub status: i32,
    pub actual_length: i32,
    pub buffer: Vec<u8>,
    pub iso_packets: Vec<IsoPacketDescriptor>,
    pub error: Option<UsbIpError>,
}

#[async_trait]
pub trait DeviceTransport: Send + Sync + 'static {
    async fn submit(&self, request: UrbRequest) -> UrbResponse;
    async fn abort_endpoint(&self, endpoint: u8) -> Result<(), UsbIpError>;
}

struct SubmitSlot {
    command: SubmitCommand,
    endpoint: u8,
    buffer_bytes: usize,
    started: bool,
    entered: bool,
    unlinked: bool,
    drained: Arc<Notify>,
}

#[derive(Default)]
struct EndpointQueue {
    active: Option<u32>,
    queued: VecDeque<u32>,
}

struct SessionState {
    pending: HashMap<u32, SubmitSlot>,
    pending_bytes: usize,
    endpoints: HashMap<u8, EndpointQueue>,
}

/// Server-side userspace USB/IP data session executing `CMD_SUBMIT` / `CMD_UNLINK` against `DeviceTransport`.
pub struct UserspaceUrbSession {
    writer: Arc<tokio::sync::Mutex<WriteHalf<BoxStream>>>,
    transport: Arc<dyn DeviceTransport>,
    state: Arc<Mutex<SessionState>>,
    closed: Arc<AtomicBool>,
    done: Arc<Notify>,
}

impl UserspaceUrbSession {
    pub fn spawn(conn: BoxStream, transport: Arc<dyn DeviceTransport>) -> Arc<Self> {
        let (mut rd, wr) = tokio::io::split(conn);
        let session = Arc::new(Self {
            writer: Arc::new(tokio::sync::Mutex::new(wr)),
            transport,
            state: Arc::new(Mutex::new(SessionState {
                pending: HashMap::new(),
                pending_bytes: 0,
                endpoints: HashMap::new(),
            })),
            closed: Arc::new(AtomicBool::new(false)),
            done: Arc::new(Notify::new()),
        });

        let s_rx = session.clone();
        tokio::spawn(async move {
            while !s_rx.closed.load(Ordering::Acquire) {
                let Ok(hdr) = read_data_header(&mut rd).await else {
                    break;
                };
                match hdr.command {
                    CMD_SUBMIT => {
                        let Ok(cmd) = read_submit_command_body(&mut rd, hdr).await else {
                            break;
                        };
                        match s_rx.enqueue_submit(cmd) {
                            Ok(Some((seq, c))) => s_rx.start_submit(seq, c),
                            Ok(None) => {}
                            Err(_) => break,
                        }
                    }
                    CMD_UNLINK => {
                        let Ok(unlink) = read_unlink_command_body(&mut rd, hdr).await else {
                            break;
                        };
                        let status = s_rx.handle_unlink(unlink.seq_num).await;
                        let mut wr = s_rx.writer.lock().await;
                        let resp = UnlinkResponse {
                            header: DataHeader {
                                command: RET_UNLINK,
                                seq_num: hdr.seq_num,
                                dev_id: hdr.dev_id,
                                direction: hdr.direction,
                                endpoint: hdr.endpoint,
                            },
                            status,
                        };
                        if write_unlink_response(&mut *wr, &resp).await.is_err() {
                            break;
                        }
                    }
                    _ => break,
                }
            }
            s_rx.shutdown_internal().await;
        });

        session
    }

    fn enqueue_submit(
        &self,
        command: SubmitCommand,
    ) -> Result<Option<(u32, SubmitCommand)>, UsbIpError> {
        let ep = command_endpoint(&command);
        let seq = command.header.seq_num;
        let buf_bytes = command.buffer.len();

        let mut g = self.state.lock();
        if g.pending.contains_key(&seq) {
            return Err(UsbIpError::Protocol(format!("duplicate submit seq {seq}")));
        }
        if g.pending.len() >= MAX_PENDING_SUBMITS
            || g.pending_bytes + buf_bytes > MAX_PENDING_SUBMIT_BYTES
        {
            return Err(UsbIpError::Protocol(
                "too many pending USB/IP submits".to_string(),
            ));
        }
        g.pending_bytes += buf_bytes;
        let start_now = {
            let ep_q = g.endpoints.entry(ep).or_default();
            if ep_q.active.is_none() {
                ep_q.active = Some(seq);
                true
            } else {
                ep_q.queued.push_back(seq);
                false
            }
        };
        let cmd_copy = start_now.then(|| command.clone());
        g.pending.insert(
            seq,
            SubmitSlot {
                command,
                endpoint: ep,
                buffer_bytes: buf_bytes,
                started: start_now,
                entered: false,
                unlinked: false,
                drained: Arc::new(Notify::new()),
            },
        );
        Ok(cmd_copy.map(|c| (seq, c)))
    }

    fn start_submit(self: &Arc<Self>, seq: u32, cmd: SubmitCommand) {
        let s = self.clone();
        tokio::spawn(async move {
            let mut next_item = Some((seq, cmd));
            while let Some((cur_seq, cur_cmd)) = next_item.take() {
                let entered = {
                    let mut g = s.state.lock();
                    if let Some(slot) = g.pending.get_mut(&cur_seq)
                        && !slot.unlinked
                    {
                        slot.entered = true;
                        true
                    } else {
                        false
                    }
                };

                let mut resp_opt = None;
                let mut fatal = false;
                if entered {
                    let (resp, is_err) = s.execute_urb(cur_cmd).await;
                    fatal = is_err;
                    resp_opt = Some(resp);
                }

                let (should_send, drained_notify, follow_up) = {
                    let mut g = s.state.lock();
                    let SessionState {
                        pending,
                        endpoints,
                        pending_bytes,
                        ..
                    } = &mut *g;
                    let Some(slot) = pending.remove(&cur_seq) else {
                        break;
                    };
                    *pending_bytes = pending_bytes.saturating_sub(slot.buffer_bytes);
                    let mut f_up = None;
                    if let Some(ep_q) = endpoints.get_mut(&slot.endpoint) {
                        if ep_q.active == Some(cur_seq) {
                            ep_q.active = None;
                        }
                        while let Some(nseq) = ep_q.queued.pop_front() {
                            if let Some(nslot) = pending.get_mut(&nseq) {
                                nslot.started = true;
                                ep_q.active = Some(nseq);
                                f_up = Some((nseq, nslot.command.clone()));
                                break;
                            }
                        }
                        if ep_q.active.is_none() && ep_q.queued.is_empty() {
                            endpoints.remove(&slot.endpoint);
                        }
                    }
                    (!slot.unlinked, slot.drained, f_up)
                };

                drained_notify.notify_waiters();

                if should_send
                    && let Some(resp) = resp_opt
                {
                    let mut wr = s.writer.lock().await;
                    if write_submit_response(&mut *wr, &resp).await.is_err() {
                        fatal = true;
                    }
                }
                if fatal {
                    s.shutdown_internal().await;
                    break;
                }
                next_item = follow_up;
            }
        });
    }

    async fn execute_urb(&self, cmd: SubmitCommand) -> (SubmitResponse, bool) {
        let ep = command_endpoint(&cmd);
        let req_buf = if cmd.header.direction == USBIP_DIR_IN && cmd.transfer_buffer_length > 0 {
            vec![0u8; cmd.transfer_buffer_length as usize]
        } else {
            cmd.buffer.clone()
        };
        let req = UrbRequest {
            command: cmd.clone(),
            endpoint: ep,
            buffer: req_buf,
            iso_packets: cmd.iso_packets.clone(),
        };
        let res = self.transport.submit(req).await;
        let mut resp = SubmitResponse {
            header: DataHeader {
                command: RET_SUBMIT,
                seq_num: cmd.header.seq_num,
                dev_id: cmd.header.dev_id,
                direction: cmd.header.direction,
                endpoint: cmd.header.endpoint,
            },
            status: res.status,
            actual_length: res.actual_length.max(0),
            start_frame: cmd.start_frame,
            number_of_packets: cmd.number_of_packets,
            error_count: 0,
            setup: cmd.setup,
            buffer: Vec::new(),
            iso_packets: if res.iso_packets.is_empty() {
                cmd.iso_packets
            } else {
                res.iso_packets
            },
        };
        if res.error.is_some() {
            resp.status = USBIP_STATUS_EIO;
            return (resp, true);
        }
        if cmd.header.direction == USBIP_DIR_IN && resp.actual_length > 0 {
            if cmd.number_of_packets > 0 {
                resp.buffer = pack_iso_in_buffer(&res.buffer, &mut resp.iso_packets);
                resp.actual_length = resp.buffer.len() as i32;
            } else {
                let take = (resp.actual_length as usize).min(res.buffer.len());
                resp.buffer = res.buffer[..take].to_vec();
                resp.actual_length = take as i32;
            }
        }
        (resp, false)
    }

    async fn handle_unlink(&self, seq: u32) -> i32 {
        let action = {
            let mut g = self.state.lock();
            let Some(slot) = g.pending.get_mut(&seq) else {
                return 0;
            };
            if !slot.started {
                let ep = slot.endpoint;
                let bytes = slot.buffer_bytes;
                let drained = slot.drained.clone();
                g.pending.remove(&seq);
                g.pending_bytes = g.pending_bytes.saturating_sub(bytes);
                if let Some(ep_q) = g.endpoints.get_mut(&ep) {
                    ep_q.queued.retain(|&s| s != seq);
                    if ep_q.active.is_none() && ep_q.queued.is_empty() {
                        g.endpoints.remove(&ep);
                    }
                }
                drained.notify_waiters();
                None
            } else {
                let should_abort = slot.entered && !slot.unlinked;
                slot.unlinked = true;
                Some((slot.endpoint, slot.drained.clone(), should_abort))
            }
        };

        if let Some((ep, drained, should_abort)) = action {
            let wait_fut = drained.notified();
            if should_abort {
                let _ = self.transport.abort_endpoint(ep).await;
            }
            wait_fut.await;
        }
        USBIP_STATUS_ECONNRESET
    }

    async fn shutdown_internal(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            let mut active_eps = Vec::new();
            {
                let mut g = self.state.lock();
                for (_, slot) in g.pending.iter_mut() {
                    if slot.entered {
                        active_eps.push(slot.endpoint);
                    }
                    slot.unlinked = true;
                    slot.drained.notify_waiters();
                }
                g.endpoints.clear();
            }
            for ep in active_eps {
                let _ = self.transport.abort_endpoint(ep).await;
            }
            let mut wr = self.writer.lock().await;
            let _ = wr.shutdown().await;
            self.done.notify_waiters();
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub async fn wait_done(&self) {
        loop {
            let notified = self.done.notified();
            if self.is_closed() {
                return;
            }
            notified.await;
        }
    }

    pub async fn close(&self) {
        self.shutdown_internal().await;
    }
}

fn command_endpoint(cmd: &SubmitCommand) -> u8 {
    let mut ep = (cmd.header.endpoint & 0x0f) as u8;
    if cmd.header.direction == USBIP_DIR_IN {
        ep |= 0x80;
    }
    ep
}

fn pack_iso_in_buffer(buffer: &[u8], packets: &mut [IsoPacketDescriptor]) -> Vec<u8> {
    let mut packed = Vec::new();
    for pkt in packets.iter_mut() {
        if pkt.actual_length <= 0 || pkt.offset < 0 || (pkt.offset as usize) >= buffer.len() {
            pkt.actual_length = 0;
            continue;
        }
        let off = pkt.offset as usize;
        let take = (pkt.actual_length as usize).min(buffer.len() - off);
        pkt.actual_length = take as i32;
        packed.extend_from_slice(&buffer[off..off + take]);
    }
    packed
}
