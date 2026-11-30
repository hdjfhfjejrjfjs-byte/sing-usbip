use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use sing::{CancelToken, Dialer, Socksaddr, SystemDialer};

use crate::control::{
    CONTROL_FRAME_DEVICE_SNAPSHOT, CONTROL_FRAME_PING, CONTROL_FRAME_PONG, ControlDeviceInfo,
    ControlDeviceSnapshot, DeviceState, client_control_handshake, read_control_message,
    write_control_message,
};
use crate::error::UsbIpError;
use crate::host::{ImportHost, UserspaceImportHost};
use crate::protocol::{
    DEFAULT_PORT, DeviceEntry, DeviceInfoTruncated, DeviceKey, DeviceMatch, OP_REP_DEVLIST,
    OP_REP_IMPORT, OP_REQ_DEVLIST, OP_STATUS_OK, PROTOCOL_VERSION, read_op_header,
    read_op_rep_devlist_body, read_op_rep_import_body, write_op_header, write_op_req_import,
};

#[derive(Clone)]
pub struct ClientOptions {
    pub dialer: Option<Arc<dyn Dialer>>,
    pub server_address: Socksaddr,
    pub devices: Vec<DeviceMatch>,
}

/// USB/IP client maintaining a live `SBUSBIP1` control stream and attaching matched exported devices.
pub struct ClientService {
    cancel: CancelToken,
    dialer: Arc<dyn Dialer>,
    server_addr: Socksaddr,
    matches: Vec<DeviceMatch>,
    host: Arc<dyn ImportHost>,
    active_workers: Arc<Mutex<HashMap<String, CancelToken>>>,
    remote_devices: Arc<Mutex<HashMap<String, ControlDeviceInfo>>>,
    closed: AtomicBool,
}

impl ClientService {
    pub fn new(options: ClientOptions) -> Result<Arc<Self>, UsbIpError> {
        Self::with_import_host(options, UserspaceImportHost::new())
    }

    pub fn with_import_host(
        mut options: ClientOptions,
        host: Arc<dyn ImportHost>,
    ) -> Result<Arc<Self>, UsbIpError> {
        for (i, m) in options.devices.iter().enumerate() {
            if m.is_zero() {
                return Err(UsbIpError::Config(format!(
                    "devices[{i}]: at least one match field is required"
                )));
            }
        }
        if options.server_address.host_str().is_empty() {
            return Err(UsbIpError::Config("missing server address".to_string()));
        }
        if options.server_address.port == 0 {
            options.server_address.port = DEFAULT_PORT;
        }
        let dialer = options
            .dialer
            .unwrap_or_else(|| Arc::new(SystemDialer::default()));
        Ok(Arc::new(Self {
            cancel: CancelToken::new(),
            dialer,
            server_addr: options.server_address,
            matches: options.devices,
            host,
            active_workers: Arc::new(Mutex::new(HashMap::new())),
            remote_devices: Arc::new(Mutex::new(HashMap::new())),
            closed: AtomicBool::new(false),
        }))
    }

    pub fn start(self: &Arc<Self>) -> Result<(), UsbIpError> {
        self.host.start()?;
        let cli = self.clone();
        tokio::spawn(async move {
            let mut backoff = Duration::from_millis(250);
            loop {
                if cli.cancel.is_cancelled() {
                    break;
                }
                if cli.run_control_session().await.is_ok() {
                    backoff = Duration::from_millis(250);
                }
                tokio::select! {
                    _ = cli.cancel.cancelled() => break,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
            }
        });
        Ok(())
    }

    pub async fn fetch_devlist(&self) -> Result<Vec<DeviceEntry>, UsbIpError> {
        let mut conn = self
            .dialer
            .dial_stream(&self.cancel, &self.server_addr)
            .await?;
        write_op_header(&mut conn, OP_REQ_DEVLIST, OP_STATUS_OK).await?;
        let hdr = read_op_header(&mut conn).await?;
        if hdr.version != PROTOCOL_VERSION || hdr.code != OP_REP_DEVLIST || hdr.status != OP_STATUS_OK
        {
            return Err(UsbIpError::Protocol(format!(
                "unexpected OP_REP_DEVLIST header: {hdr:?}"
            )));
        }
        read_op_rep_devlist_body(&mut conn).await
    }

    async fn run_control_session(self: &Arc<Self>) -> Result<(), UsbIpError> {
        let mut conn = self
            .dialer
            .dial_stream(&self.cancel, &self.server_addr)
            .await?;
        client_control_handshake(&mut conn).await?;
        let (mut rd, mut wr) = tokio::io::split(conn);

        let cancel_ping = self.cancel.child();
        let mut ping_task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = cancel_ping.cancelled() => break,
                    _ = ticker.tick() => {
                        if write_control_message(&mut wr, CONTROL_FRAME_PING, &[]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        loop {
            let rd_res = tokio::select! {
                _ = self.cancel.cancelled() => break,
                _ = &mut ping_task => break,
                r = tokio::time::timeout(Duration::from_secs(30), read_control_message(&mut rd)) => r,
            };
            let Ok(Ok(msg)) = rd_res else {
                break;
            };
            match msg.frame.frame_type {
                CONTROL_FRAME_DEVICE_SNAPSHOT => {
                    let Ok(snap) = serde_json::from_slice::<ControlDeviceSnapshot>(&msg.payload)
                    else {
                        break;
                    };
                    self.apply_snapshot(snap.devices);
                }
                CONTROL_FRAME_PONG => {}
                _ => break,
            }
        }
        ping_task.abort();
        Err(UsbIpError::Control("control session ended".to_string()))
    }

    fn apply_snapshot(self: &Arc<Self>, devices: Vec<ControlDeviceInfo>) {
        let mut map = HashMap::with_capacity(devices.len());
        let mut desired = HashSet::new();

        for d in &devices {
            if d.busid.is_empty() {
                continue;
            }
            map.insert(d.busid.clone(), d.clone());
            let is_idle_or_ours = d.state == (DeviceState::Idle as i32)
                || self.active_workers.lock().contains_key(&d.busid);
            if !is_idle_or_ours {
                continue;
            }
            let key = DeviceKey {
                bus_id: d.busid.clone(),
                vendor_id: d.vendor_id,
                product_id: d.product_id,
                serial: d.serial.clone(),
            };
            let wanted = if self.matches.is_empty() {
                true
            } else {
                self.matches.iter().any(|m| m.matches(&key))
            };
            if wanted {
                desired.insert(d.busid.clone());
            }
        }
        *self.remote_devices.lock() = map;

        let mut workers = self.active_workers.lock();
        workers.retain(|busid, tok| {
            if desired.contains(busid) {
                true
            } else {
                tok.cancel();
                false
            }
        });

        for busid in desired {
            if workers.contains_key(&busid) {
                continue;
            }
            let w_tok = self.cancel.child();
            workers.insert(busid.clone(), w_tok.clone());
            let cli = self.clone();
            tokio::spawn(async move {
                cli.run_attach_worker(busid, w_tok).await;
            });
        }
    }

    async fn run_attach_worker(self: &Arc<Self>, bus_id: String, tok: CancelToken) {
        while !tok.is_cancelled() {
            if let Ok(session) = self.attempt_attach(&bus_id, &tok).await {
                tokio::select! {
                    _ = tok.cancelled() => {
                        session.close().await;
                        break;
                    }
                    _ = session.wait_done() => {
                        session.close().await;
                    }
                }
            }
            tokio::select! {
                _ = tok.cancelled() => break,
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
            }
        }
        self.active_workers.lock().remove(&bus_id);
    }

    async fn attempt_attach(
        &self,
        bus_id: &str,
        tok: &CancelToken,
    ) -> Result<Arc<dyn crate::host::AttachedSession>, UsbIpError> {
        let mut conn = self.dialer.dial_stream(tok, &self.server_addr).await?;
        write_op_req_import(&mut conn, bus_id).await?;
        let hdr = read_op_header(&mut conn).await?;
        if hdr.version != PROTOCOL_VERSION || hdr.code != OP_REP_IMPORT {
            return Err(UsbIpError::Protocol(format!(
                "unexpected OP_REP_IMPORT header: {hdr:?}"
            )));
        }
        if hdr.status != OP_STATUS_OK {
            return Err(UsbIpError::ImportRejected(hdr.status));
        }
        let info: DeviceInfoTruncated = read_op_rep_import_body(&mut conn).await?;
        if info.bus_id_string() != bus_id {
            return Err(UsbIpError::Protocol(format!(
                "imported bus_id mismatch: got {}, expected {bus_id}",
                info.bus_id_string()
            )));
        }
        self.host.attach(info, conn).await
    }

    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::AcqRel) {
            self.cancel.cancel();
            for (_, tok) in self.active_workers.lock().drain() {
                tok.cancel();
            }
            self.host.close();
        }
    }
}
