use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::Mutex;
use sing::BoxStream;
use tokio::sync::mpsc;

use crate::control::{BackendId, DeviceState};
use crate::error::UsbIpError;
use crate::peer::UsbIpPeer;
use crate::protocol::{DeviceEntry, DeviceInfoTruncated};
use crate::session::{DeviceTransport, UserspaceUrbSession};

#[derive(Debug, Clone)]
pub struct ExportSnapshot {
    pub entry: DeviceEntry,
    pub backend: BackendId,
    pub stable_id: String,
    pub state: DeviceState,
    pub status_reason: String,
    pub raw_status: i32,
}

#[async_trait]
pub trait DataSession: Send + Sync + 'static {
    async fn wait_done(&self);
    async fn close(&self);
}

#[async_trait]
impl DataSession for UserspaceUrbSession {
    async fn wait_done(&self) {
        self.wait_done().await;
    }

    async fn close(&self) {
        self.close().await;
    }
}

#[async_trait]
pub trait AttachedSession: DataSession {
    fn description(&self) -> String;
}

pub trait Export: Send + Sync + 'static {
    fn bus_id(&self) -> &str;
    fn snapshot(&self, busy: bool) -> ExportSnapshot;
    fn device_info(&self) -> Result<DeviceInfoTruncated, UsbIpError>;
    fn open_server_session(&self, conn: BoxStream) -> Result<Arc<dyn DataSession>, UsbIpError>;
}

pub type ExportMap = HashMap<String, Arc<dyn Export>>;

pub trait ExportHost: Send + Sync + 'static {
    fn start(&self) -> Result<(), UsbIpError>;
    fn close(&self);
    fn reconcile(&self) -> Result<(ExportMap, Vec<String>), UsbIpError>;
    fn finish_import(&self, bus_id: &str) -> Result<bool, UsbIpError>;
    fn subscribe_events(&self) -> mpsc::Receiver<()>;
}

#[async_trait]
pub trait ImportHost: Send + Sync + 'static {
    fn start(&self) -> Result<(), UsbIpError>;
    fn close(&self);
    async fn attach(
        &self,
        info: DeviceInfoTruncated,
        conn: BoxStream,
    ) -> Result<Arc<dyn AttachedSession>, UsbIpError>;
}

#[derive(Debug, Clone)]
pub struct ProvidedDeviceInfo {
    pub entry: DeviceEntry,
    pub stable_id: String,
}

struct DynamicExport {
    stable_id: String,
    bus_id: String,
    entry: DeviceEntry,
    transport: Arc<dyn DeviceTransport>,
}

impl Export for DynamicExport {
    fn bus_id(&self) -> &str {
        &self.bus_id
    }

    fn snapshot(&self, busy: bool) -> ExportSnapshot {
        let state = if busy {
            DeviceState::Attached
        } else {
            DeviceState::Idle
        };
        let stable_id = if self.stable_id.is_empty() {
            format!("{}:{}", BackendId::Dynamic.as_str(), self.bus_id)
        } else {
            self.stable_id.clone()
        };
        ExportSnapshot {
            entry: self.entry.clone(),
            backend: BackendId::Dynamic,
            stable_id,
            state,
            status_reason: String::new(),
            raw_status: 0,
        }
    }

    fn device_info(&self) -> Result<DeviceInfoTruncated, UsbIpError> {
        Ok(self.entry.info.clone())
    }

    fn open_server_session(&self, conn: BoxStream) -> Result<Arc<dyn DataSession>, UsbIpError> {
        Ok(UserspaceUrbSession::spawn(conn, self.transport.clone()))
    }
}

struct DynamicHostInner {
    closed: bool,
    next_dev_num: u32,
    exports: HashMap<String, Arc<DynamicExport>>,
    last_keys: HashSet<String>,
    event_txs: Vec<mpsc::Sender<()>>,
}

/// Userspace dynamic USB/IP device host (`usbip.DynamicHost` parity).
pub struct DynamicHost {
    inner: Mutex<DynamicHostInner>,
}

impl Default for DynamicHost {
    fn default() -> Self {
        Self {
            inner: Mutex::new(DynamicHostInner {
                closed: false,
                next_dev_num: 0,
                exports: HashMap::new(),
                last_keys: HashSet::new(),
                event_txs: Vec::new(),
            }),
        }
    }
}

impl DynamicHost {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn add_device(
        &self,
        mut info: ProvidedDeviceInfo,
        transport: Arc<dyn DeviceTransport>,
    ) -> Result<String, UsbIpError> {
        let bus_id = info.entry.info.bus_id_string();
        if bus_id.is_empty() {
            return Err(UsbIpError::Config(
                "dynamic device: missing bus id".to_string(),
            ));
        }
        info.entry.info.set_bus_id(&bus_id)?;

        let mut g = self.inner.lock();
        if g.closed {
            return Err(UsbIpError::Config("dynamic host closed".to_string()));
        }
        if g.exports.contains_key(&bus_id) {
            return Err(UsbIpError::Config(format!(
                "dynamic device already provided: {bus_id}"
            )));
        }
        if info.entry.info.dev_num == 0 {
            g.next_dev_num += 1;
            info.entry.info.dev_num = g.next_dev_num;
        }
        if info.entry.info.bus_num == 0 {
            info.entry.info.bus_num = 1;
        }
        if info.entry.info.path_string().is_empty() {
            info.entry.info.set_path(&format!("/dynamic/{bus_id}"));
        }
        if info.entry.info.b_num_interfaces == 0 && !info.entry.interfaces.is_empty() {
            info.entry.info.b_num_interfaces = info.entry.interfaces.len() as u8;
        }

        g.exports.insert(
            bus_id.clone(),
            Arc::new(DynamicExport {
                stable_id: info.stable_id,
                bus_id: bus_id.clone(),
                entry: info.entry,
                transport,
            }),
        );
        g.notify();
        Ok(bus_id)
    }

    pub fn remove_device(&self, bus_id: &str) {
        let mut g = self.inner.lock();
        if g.exports.remove(bus_id).is_some() {
            g.notify();
        }
    }
}

impl DynamicHostInner {
    fn notify(&mut self) {
        self.event_txs.retain(|tx| match tx.try_send(()) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(())) => true,
            Err(mpsc::error::TrySendError::Closed(())) => false,
        });
    }
}

impl ExportHost for DynamicHost {
    fn start(&self) -> Result<(), UsbIpError> {
        Ok(())
    }

    fn close(&self) {
        let mut g = self.inner.lock();
        g.closed = true;
        g.exports.clear();
        g.event_txs.clear();
    }

    fn reconcile(&self) -> Result<(ExportMap, Vec<String>), UsbIpError> {
        let mut g = self.inner.lock();
        let mut snapshot: HashMap<String, Arc<dyn Export>> = HashMap::with_capacity(g.exports.len());
        let mut current = HashSet::with_capacity(g.exports.len());
        for (k, v) in &g.exports {
            snapshot.insert(k.clone(), v.clone());
            current.insert(k.clone());
        }
        let released: Vec<String> = g.last_keys.difference(&current).cloned().collect();
        g.last_keys = current;
        Ok((snapshot, released))
    }

    fn finish_import(&self, _bus_id: &str) -> Result<bool, UsbIpError> {
        Ok(false)
    }

    fn subscribe_events(&self) -> mpsc::Receiver<()> {
        let (tx, rx) = mpsc::channel(4);
        self.inner.lock().event_txs.push(tx);
        rx
    }
}

struct PeerAttachedSession {
    info: DeviceInfoTruncated,
    peer: Arc<UsbIpPeer>,
}

#[async_trait]
impl DataSession for PeerAttachedSession {
    async fn wait_done(&self) {
        self.peer.wait_closed().await;
    }

    async fn close(&self) {
        self.peer.close().await;
    }
}

#[async_trait]
impl AttachedSession for PeerAttachedSession {
    fn description(&self) -> String {
        format!("userspace-peer:{}", self.info.bus_id_string())
    }
}

/// Userspace `ImportHost` storing attached `UsbIpPeer` handles for programmatic access and testing.
#[derive(Default)]
pub struct UserspaceImportHost {
    peers: Mutex<HashMap<String, (DeviceInfoTruncated, Arc<UsbIpPeer>)>>,
}

impl UserspaceImportHost {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn attached_peer(&self, bus_id: &str) -> Option<(DeviceInfoTruncated, Arc<UsbIpPeer>)> {
        self.peers.lock().get(bus_id).cloned()
    }
}

#[async_trait]
impl ImportHost for UserspaceImportHost {
    fn start(&self) -> Result<(), UsbIpError> {
        Ok(())
    }

    fn close(&self) {
        self.peers.lock().clear();
    }

    async fn attach(
        &self,
        info: DeviceInfoTruncated,
        conn: BoxStream,
    ) -> Result<Arc<dyn AttachedSession>, UsbIpError> {
        let bus_id = info.bus_id_string();
        let peer = UsbIpPeer::new(conn);
        self.peers
            .lock()
            .insert(bus_id, (info.clone(), peer.clone()));
        Ok(Arc::new(PeerAttachedSession { info, peer }))
    }
}
