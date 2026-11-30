use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use sing::{BoxStream, CancelToken, Socksaddr};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use crate::control::{
    CONTROL_FRAME_ACK, CONTROL_FRAME_DEVICE_SNAPSHOT, CONTROL_FRAME_HELLO, CONTROL_FRAME_PING,
    CONTROL_FRAME_PONG, CONTROL_PREFACE, CONTROL_PROTOCOL_VERSION, ControlDeviceInfo,
    ControlDeviceSnapshot, DeviceState, read_control_message, write_control_message,
};
use crate::error::UsbIpError;
use crate::host::{DataSession, DynamicHost, Export, ExportHost};
use crate::protocol::{
    DEFAULT_PORT, DeviceEntry, DeviceMatch, OP_REQ_DEVLIST, OP_REQ_IMPORT, OP_STATUS_ERROR,
    OP_STATUS_OK, OpHeader, read_op_req_import_body, write_op_rep_devlist, write_op_rep_import,
};

type StateListener = Arc<dyn Fn(Vec<ControlDeviceInfo>) + Send + Sync + 'static>;
type ControlFrameMsg = (u8, Vec<u8>);

struct LedgerInventory {
    exports: HashMap<String, Arc<dyn Export>>,
    busy: HashSet<String>,
}

struct LedgerBroadcast {
    next_sub_id: u64,
    subs: HashMap<u64, mpsc::Sender<ControlFrameMsg>>,
    state: HashMap<String, ControlDeviceInfo>,
    next_listener_id: u64,
    listeners: HashMap<u64, StateListener>,
}

struct ExportLedger {
    inventory: Mutex<LedgerInventory>,
    broadcast: Mutex<LedgerBroadcast>,
}

impl ExportLedger {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inventory: Mutex::new(LedgerInventory {
                exports: HashMap::new(),
                busy: HashSet::new(),
            }),
            broadcast: Mutex::new(LedgerBroadcast {
                next_sub_id: 0,
                subs: HashMap::new(),
                state: HashMap::new(),
                next_listener_id: 0,
                listeners: HashMap::new(),
            }),
        })
    }

    fn apply_host_snapshot(
        &self,
        snapshot: HashMap<String, Arc<dyn Export>>,
        released: &[String],
    ) {
        let mut g = self.inventory.lock();
        g.exports = snapshot;
        for b in released {
            g.busy.remove(b);
        }
    }

    fn snapshot_device_state(&self) -> Vec<ControlDeviceInfo> {
        let items: Vec<(Arc<dyn Export>, bool)> = {
            let g = self.inventory.lock();
            let mut v: Vec<(Arc<dyn Export>, bool)> = g
                .exports
                .iter()
                .map(|(k, ex)| (ex.clone(), g.busy.contains(k)))
                .collect();
            v.sort_by(|a, b| a.0.bus_id().cmp(b.0.bus_id()));
            v
        };

        let mut out = Vec::with_capacity(items.len());
        for (ex, busy) in items {
            let snap = ex.snapshot(busy);
            if snap.state == DeviceState::Unavailable && snap.entry.info.bus_id_string().is_empty()
            {
                continue;
            }
            out.push(ControlDeviceInfo::from_entry(
                &snap.entry,
                snap.backend,
                snap.stable_id,
                snap.state,
                snap.raw_status,
                snap.status_reason,
            ));
        }
        out
    }

    fn seed_broadcast_state(&self) {
        let list = self.snapshot_device_state();
        let mut g = self.broadcast.lock();
        g.state = list.into_iter().map(|d| (d.busid.clone(), d)).collect();
    }

    fn broadcast_if_changed(&self) {
        let list = self.snapshot_device_state();
        let next_map: HashMap<String, ControlDeviceInfo> = list
            .iter()
            .cloned()
            .map(|d| (d.busid.clone(), d))
            .collect();

        let listeners: Vec<StateListener> = {
            let mut g = self.broadcast.lock();
            if g.state == next_map {
                return;
            }
            g.state = next_map;
            if let Ok(raw) = serde_json::to_vec(&ControlDeviceSnapshot {
                devices: list.clone(),
            }) {
                g.subs.retain(|_, tx| {
                    tx.try_send((CONTROL_FRAME_DEVICE_SNAPSHOT, raw.clone()))
                        .is_ok()
                });
            }
            g.listeners.values().cloned().collect()
        };

        for cb in listeners {
            cb(list.clone());
        }
    }

    fn available_entries(&self) -> Vec<DeviceEntry> {
        let exports: Vec<Arc<dyn Export>> = {
            let g = self.inventory.lock();
            let mut v: Vec<Arc<dyn Export>> = g
                .exports
                .iter()
                .filter(|(k, _)| !g.busy.contains(*k))
                .map(|(_, ex)| ex.clone())
                .collect();
            v.sort_by(|a, b| a.bus_id().cmp(b.bus_id()));
            v
        };
        exports
            .into_iter()
            .filter_map(|ex| {
                let snap = ex.snapshot(false);
                (snap.state == DeviceState::Idle).then_some(snap.entry)
            })
            .collect()
    }

    fn try_reserve_import(&self, bus_id: &str) -> Option<Arc<dyn Export>> {
        let mut g = self.inventory.lock();
        let ex = g.exports.get(bus_id)?.clone();
        if g.busy.contains(bus_id) {
            return None;
        }
        g.busy.insert(bus_id.to_string());
        Some(ex)
    }

    fn release_import(&self, bus_id: &str, remove_export: bool) {
        {
            let mut g = self.inventory.lock();
            g.busy.remove(bus_id);
            if remove_export {
                g.exports.remove(bus_id);
            }
        }
        self.broadcast_if_changed();
    }

    fn subscribe_control(&self) -> (u64, mpsc::Sender<ControlFrameMsg>, mpsc::Receiver<ControlFrameMsg>) {
        let (tx, rx) = mpsc::channel(16);
        let mut g = self.broadcast.lock();
        g.next_sub_id += 1;
        let id = g.next_sub_id;
        let mut current: Vec<ControlDeviceInfo> = g.state.values().cloned().collect();
        current.sort_by(|a, b| a.busid.cmp(&b.busid));
        if let Ok(raw) = serde_json::to_vec(&ControlDeviceSnapshot { devices: current }) {
            let _ = tx.try_send((CONTROL_FRAME_DEVICE_SNAPSHOT, raw));
        }
        g.subs.insert(id, tx.clone());
        (id, tx, rx)
    }

    fn unsubscribe_control(&self, id: u64) {
        self.broadcast.lock().subs.remove(&id);
    }

    fn state_snapshot(&self) -> Vec<ControlDeviceInfo> {
        let g = self.broadcast.lock();
        let mut v: Vec<ControlDeviceInfo> = g.state.values().cloned().collect();
        v.sort_by(|a, b| a.busid.cmp(&b.busid));
        v
    }

    fn add_listener(&self, cb: StateListener) -> u64 {
        let (id, initial) = {
            let mut g = self.broadcast.lock();
            g.next_listener_id += 1;
            let id = g.next_listener_id;
            let mut init: Vec<ControlDeviceInfo> = g.state.values().cloned().collect();
            init.sort_by(|a, b| a.busid.cmp(&b.busid));
            g.listeners.insert(id, cb.clone());
            (id, init)
        };
        cb(initial);
        id
    }

    fn remove_listener(&self, id: u64) {
        self.broadcast.lock().listeners.remove(&id);
    }

    fn reset(&self) {
        {
            let mut g = self.inventory.lock();
            g.exports.clear();
            g.busy.clear();
        }
        self.broadcast.lock().subs.clear();
    }
}

#[derive(Clone, Default)]
pub struct ServerOptions {
    pub listen_address: Socksaddr,
    pub devices: Vec<DeviceMatch>,
}

/// USB/IP server handling both standard `OP_REQ_DEVLIST`/`OP_REQ_IMPORT` and `SBUSBIP1` control streams.
pub struct ServerService {
    cancel: CancelToken,
    listen_address: Socksaddr,
    bound_addr: Mutex<Option<SocketAddr>>,
    host: Arc<dyn ExportHost>,
    ledger: Arc<ExportLedger>,
    sessions: Arc<Mutex<Vec<Arc<dyn DataSession>>>>,
    closed: AtomicBool,
}

impl ServerService {
    pub fn new_dynamic(options: ServerOptions, host: Arc<DynamicHost>) -> Arc<Self> {
        Self::with_host(options, host)
    }

    pub fn with_host(options: ServerOptions, host: Arc<dyn ExportHost>) -> Arc<Self> {
        let mut addr = options.listen_address;
        if addr.port == 0 && addr.host_str().is_empty() {
            addr = Socksaddr::parse(&format!("127.0.0.1:{DEFAULT_PORT}"));
        }
        Arc::new(Self {
            cancel: CancelToken::new(),
            listen_address: addr,
            bound_addr: Mutex::new(None),
            host,
            ledger: ExportLedger::new(),
            sessions: Arc::new(Mutex::new(Vec::new())),
            closed: AtomicBool::new(false),
        })
    }

    pub async fn start(self: &Arc<Self>) -> Result<SocketAddr, UsbIpError> {
        self.host.start()?;
        let mut events = self.host.subscribe_events();
        self.reconcile(false)?;

        let bind_str = if self.listen_address.host_str().is_empty() {
            format!("127.0.0.1:{}", self.listen_address.port)
        } else {
            self.listen_address.to_string()
        };
        let tcp = TcpListener::bind(&bind_str).await?;
        let local_addr = tcp.local_addr()?;
        *self.bound_addr.lock() = Some(local_addr);

        let srv_ev = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srv_ev.cancel.cancelled() => break,
                    ev = events.recv() => {
                        if ev.is_none() {
                            break;
                        }
                        let _ = srv_ev.reconcile(true);
                    }
                }
            }
        });

        let srv_acc = self.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = srv_acc.cancel.cancelled() => break,
                    res = tcp.accept() => {
                        let Ok((stream, _)) = res else { break };
                        let s = srv_acc.clone();
                        tokio::spawn(async move {
                            s.dispatch_conn(Box::new(stream)).await;
                        });
                    }
                }
            }
        });

        Ok(local_addr)
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        *self.bound_addr.lock()
    }

    pub fn device_snapshot(&self) -> Vec<ControlDeviceInfo> {
        self.ledger.state_snapshot()
    }

    pub async fn subscribe_devices(&self, cancel: &CancelToken, listener: StateListener) {
        let id = self.ledger.add_listener(listener);
        cancel.cancelled().await;
        self.ledger.remove_listener(id);
    }

    fn reconcile(&self, notify: bool) -> Result<(), UsbIpError> {
        let (snapshot, released) = self.host.reconcile()?;
        self.ledger.apply_host_snapshot(snapshot, &released);
        if notify {
            self.ledger.broadcast_if_changed();
        } else {
            self.ledger.seed_broadcast_state();
        }
        Ok(())
    }

    async fn dispatch_conn(self: &Arc<Self>, mut conn: BoxStream) {
        let mut prefix = [0u8; 8];
        let Ok(Ok(_)) =
            tokio::time::timeout(Duration::from_secs(10), conn.read_exact(&mut prefix)).await
        else {
            return;
        };
        if prefix == CONTROL_PREFACE {
            self.handle_control_conn(conn).await;
        } else {
            self.handle_standard_conn(conn, OpHeader::parse(&prefix))
                .await;
        }
    }

    async fn handle_control_conn(&self, conn: BoxStream) {
        let (mut rd, mut wr) = tokio::io::split(conn);
        let Ok(hello) = read_control_message(&mut rd).await else {
            return;
        };
        if hello.frame.frame_type != CONTROL_FRAME_HELLO
            || hello.frame.version != CONTROL_PROTOCOL_VERSION
        {
            return;
        }
        let (sub_id, sub_tx, mut sub_rx) = self.ledger.subscribe_control();
        if write_control_message(&mut wr, CONTROL_FRAME_ACK, &[])
            .await
            .is_err()
        {
            self.ledger.unsubscribe_control(sub_id);
            return;
        }

        let cancel_rd = self.cancel.child();
        let mut rd_task = tokio::spawn(async move {
            loop {
                let res = tokio::time::timeout(
                    Duration::from_secs(30),
                    read_control_message(&mut rd),
                )
                .await;
                let Ok(Ok(msg)) = res else {
                    break;
                };
                if msg.frame.frame_type == CONTROL_FRAME_PING {
                    if sub_tx.try_send((CONTROL_FRAME_PONG, Vec::new())).is_err() {
                        break;
                    }
                } else {
                    break;
                }
            }
        });

        loop {
            tokio::select! {
                _ = cancel_rd.cancelled() => {
                    rd_task.abort();
                    break;
                }
                _ = &mut rd_task => break,
                maybe_msg = sub_rx.recv() => {
                    let Some((ftype, payload)) = maybe_msg else { break };
                    if write_control_message(&mut wr, ftype, &payload).await.is_err() {
                        rd_task.abort();
                        break;
                    }
                }
            }
        }

        self.ledger.unsubscribe_control(sub_id);
    }

    async fn handle_standard_conn(self: &Arc<Self>, mut conn: BoxStream, hdr: OpHeader) {
        match hdr.code {
            OP_REQ_DEVLIST => {
                let entries = self.ledger.available_entries();
                let _ = write_op_rep_devlist(&mut conn, &entries).await;
            }
            OP_REQ_IMPORT => {
                let Ok(bus_id) = read_op_req_import_body(&mut conn).await else {
                    return;
                };
                let Some(export) = self.ledger.try_reserve_import(&bus_id) else {
                    let _ = write_op_rep_import(&mut conn, OP_STATUS_ERROR, None).await;
                    return;
                };
                let Ok(info) = export.device_info() else {
                    self.ledger.release_import(&bus_id, false);
                    let _ = write_op_rep_import(&mut conn, OP_STATUS_ERROR, None).await;
                    return;
                };
                self.ledger.broadcast_if_changed();
                if write_op_rep_import(&mut conn, OP_STATUS_OK, Some(&info))
                    .await
                    .is_err()
                {
                    self.ledger.release_import(&bus_id, false);
                    return;
                }
                let Ok(session) = export.open_server_session(conn) else {
                    self.ledger.release_import(&bus_id, false);
                    return;
                };
                self.sessions.lock().push(session.clone());
                let srv = self.clone();
                tokio::spawn(async move {
                    session.wait_done().await;
                    let released = srv.host.finish_import(&bus_id).unwrap_or(false);
                    srv.ledger.release_import(&bus_id, released);
                    if released {
                        let _ = srv.reconcile(true);
                    }
                });
            }
            _ => {}
        }
    }

    pub async fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.cancel.cancel();
            let active = std::mem::take(&mut *self.sessions.lock());
            for s in active {
                s.close().await;
            }
            self.host.close();
            self.ledger.reset();
        }
    }
}
