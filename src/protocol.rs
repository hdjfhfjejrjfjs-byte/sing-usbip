use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::UsbIpError;

pub const DEFAULT_PORT: u16 = 3240;
pub const PROTOCOL_VERSION: u16 = 0x0111;

pub const OP_REQ_DEVLIST: u16 = 0x8005;
pub const OP_REP_DEVLIST: u16 = 0x0005;
pub const OP_REQ_IMPORT: u16 = 0x8003;
pub const OP_REP_IMPORT: u16 = 0x0003;

pub const OP_STATUS_OK: u32 = 0;
pub const OP_STATUS_ERROR: u32 = 1;

pub const DEVICE_INFO_WIRE_SIZE: usize = 312;
pub const DEVICE_INTERFACE_WIRE_SIZE: usize = 4;
const MAX_OP_REP_DEVLIST_ENTRIES: u32 = 4096;
const MAX_OP_REP_DEVLIST_BODY_BYTES: usize = 8 << 20;

pub const SPEED_UNKNOWN: u32 = 0;
pub const SPEED_LOW: u32 = 1;
pub const SPEED_FULL: u32 = 2;
pub const SPEED_HIGH: u32 = 3;
pub const SPEED_WIRELESS: u32 = 4;
pub const SPEED_SUPER: u32 = 5;
pub const SPEED_SUPER_PLUS: u32 = 6;

pub const USB_ENDPOINT_TRANSFER_CONTROL: u8 = 0;
pub const USB_ENDPOINT_TRANSFER_ISOCHRONOUS: u8 = 1;
pub const USB_ENDPOINT_TRANSFER_BULK: u8 = 2;
pub const USB_ENDPOINT_TRANSFER_INTERRUPT: u8 = 3;

/// Computes the USB/IP URB `interval` field from USB speed, endpoint transfer type,
/// and endpoint descriptor `bInterval` (`endpoint_darwin.go` `acdb278` parity).
pub fn usbip_endpoint_interval(speed: u32, transfer_type: u8, b_interval: u8) -> i32 {
    match transfer_type {
        USB_ENDPOINT_TRANSFER_INTERRUPT
            if speed != SPEED_HIGH && speed != SPEED_SUPER && speed != SPEED_SUPER_PLUS =>
        {
            if b_interval == 0 {
                1
            } else {
                i32::from(b_interval)
            }
        }
        USB_ENDPOINT_TRANSFER_INTERRUPT | USB_ENDPOINT_TRANSFER_ISOCHRONOUS => {
            let clamped = b_interval.clamp(1, 16);
            1i32 << (clamped - 1)
        }
        _ => 0,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpHeader {
    pub version: u16,
    pub code: u16,
    pub status: u32,
}

impl OpHeader {
    pub fn parse(raw: &[u8; 8]) -> Self {
        Self {
            version: u16::from_be_bytes([raw[0], raw[1]]),
            code: u16::from_be_bytes([raw[2], raw[3]]),
            status: u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]),
        }
    }

    pub fn to_bytes(self) -> [u8; 8] {
        let mut out = [0u8; 8];
        out[0..2].copy_from_slice(&self.version.to_be_bytes());
        out[2..4].copy_from_slice(&self.code.to_be_bytes());
        out[4..8].copy_from_slice(&self.status.to_be_bytes());
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceInfoTruncated {
    pub path: [u8; 256],
    pub bus_id: [u8; 32],
    pub bus_num: u32,
    pub dev_num: u32,
    pub speed: u32,
    pub id_vendor: u16,
    pub id_product: u16,
    pub bcd_device: u16,
    pub b_device_class: u8,
    pub b_device_sub_class: u8,
    pub b_device_protocol: u8,
    pub b_configuration_value: u8,
    pub b_num_configurations: u8,
    pub b_num_interfaces: u8,
}

impl Default for DeviceInfoTruncated {
    fn default() -> Self {
        Self {
            path: [0u8; 256],
            bus_id: [0u8; 32],
            bus_num: 0,
            dev_num: 0,
            speed: 0,
            id_vendor: 0,
            id_product: 0,
            bcd_device: 0,
            b_device_class: 0,
            b_device_sub_class: 0,
            b_device_protocol: 0,
            b_configuration_value: 0,
            b_num_configurations: 0,
            b_num_interfaces: 0,
        }
    }
}

impl DeviceInfoTruncated {
    pub fn new(bus_id: &str, vendor_id: u16, product_id: u16) -> Result<Self, UsbIpError> {
        let mut info = Self::default();
        info.set_bus_id(bus_id)?;
        info.id_vendor = vendor_id;
        info.id_product = product_id;
        Ok(info)
    }

    pub fn set_bus_id(&mut self, bus_id: &str) -> Result<(), UsbIpError> {
        if bus_id.len() >= self.bus_id.len() {
            return Err(UsbIpError::Config(format!("busid too long: {bus_id}")));
        }
        self.bus_id = [0u8; 32];
        self.bus_id[..bus_id.len()].copy_from_slice(bus_id.as_bytes());
        Ok(())
    }

    pub fn set_path(&mut self, path: &str) {
        self.path = [0u8; 256];
        let take = path.len().min(255);
        self.path[..take].copy_from_slice(&path.as_bytes()[..take]);
    }

    pub fn bus_id_string(&self) -> String {
        cstring(&self.bus_id)
    }

    pub fn path_string(&self) -> String {
        cstring(&self.path)
    }

    pub fn dev_id(&self) -> u32 {
        (self.bus_num << 16) | (self.dev_num & 0xffff)
    }

    pub fn to_wire(&self) -> [u8; DEVICE_INFO_WIRE_SIZE] {
        let mut out = [0u8; DEVICE_INFO_WIRE_SIZE];
        out[0..256].copy_from_slice(&self.path);
        out[256..288].copy_from_slice(&self.bus_id);
        out[288..292].copy_from_slice(&self.bus_num.to_be_bytes());
        out[292..296].copy_from_slice(&self.dev_num.to_be_bytes());
        out[296..300].copy_from_slice(&self.speed.to_be_bytes());
        out[300..302].copy_from_slice(&self.id_vendor.to_be_bytes());
        out[302..304].copy_from_slice(&self.id_product.to_be_bytes());
        out[304..306].copy_from_slice(&self.bcd_device.to_be_bytes());
        out[306] = self.b_device_class;
        out[307] = self.b_device_sub_class;
        out[308] = self.b_device_protocol;
        out[309] = self.b_configuration_value;
        out[310] = self.b_num_configurations;
        out[311] = self.b_num_interfaces;
        out
    }

    pub fn from_wire(raw: &[u8; DEVICE_INFO_WIRE_SIZE]) -> Self {
        let mut path = [0u8; 256];
        path.copy_from_slice(&raw[0..256]);
        let mut bus_id = [0u8; 32];
        bus_id.copy_from_slice(&raw[256..288]);
        Self {
            path,
            bus_id,
            bus_num: u32::from_be_bytes([raw[288], raw[289], raw[290], raw[291]]),
            dev_num: u32::from_be_bytes([raw[292], raw[293], raw[294], raw[295]]),
            speed: u32::from_be_bytes([raw[296], raw[297], raw[298], raw[299]]),
            id_vendor: u16::from_be_bytes([raw[300], raw[301]]),
            id_product: u16::from_be_bytes([raw[302], raw[303]]),
            bcd_device: u16::from_be_bytes([raw[304], raw[305]]),
            b_device_class: raw[306],
            b_device_sub_class: raw[307],
            b_device_protocol: raw[308],
            b_configuration_value: raw[309],
            b_num_configurations: raw[310],
            b_num_interfaces: raw[311],
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DeviceInterface {
    pub b_interface_class: u8,
    pub b_interface_sub_class: u8,
    pub b_interface_protocol: u8,
    pub padding: u8,
}

impl DeviceInterface {
    pub fn to_wire(self) -> [u8; DEVICE_INTERFACE_WIRE_SIZE] {
        [
            self.b_interface_class,
            self.b_interface_sub_class,
            self.b_interface_protocol,
            self.padding,
        ]
    }

    pub fn from_wire(raw: &[u8; DEVICE_INTERFACE_WIRE_SIZE]) -> Self {
        Self {
            b_interface_class: raw[0],
            b_interface_sub_class: raw[1],
            b_interface_protocol: raw[2],
            padding: raw[3],
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeviceEntry {
    pub info: DeviceInfoTruncated,
    pub interfaces: Vec<DeviceInterface>,
    pub serial: String,
    pub product: String,
}

impl DeviceEntry {
    pub fn device_key(&self) -> DeviceKey {
        DeviceKey {
            bus_id: self.info.bus_id_string(),
            vendor_id: self.info.id_vendor,
            product_id: self.info.id_product,
            serial: self.serial.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeviceMatch {
    pub bus_id: String,
    pub vendor_id: u16,
    pub product_id: u16,
    pub serial: String,
}

impl DeviceMatch {
    pub fn is_zero(&self) -> bool {
        self.bus_id.is_empty()
            && self.vendor_id == 0
            && self.product_id == 0
            && self.serial.is_empty()
    }

    pub fn matches(&self, key: &DeviceKey) -> bool {
        if self.is_zero() {
            return false;
        }
        if !self.bus_id.is_empty() && self.bus_id != key.bus_id {
            return false;
        }
        if self.vendor_id != 0 && self.vendor_id != key.vendor_id {
            return false;
        }
        if self.product_id != 0 && self.product_id != key.product_id {
            return false;
        }
        if !self.serial.is_empty() && self.serial != key.serial {
            return false;
        }
        true
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DeviceKey {
    pub bus_id: String,
    pub vendor_id: u16,
    pub product_id: u16,
    pub serial: String,
}

pub fn select_matches(patterns: &[DeviceMatch], keys: &[DeviceKey]) -> Vec<usize> {
    let mut out = Vec::new();
    for (idx, key) in keys.iter().enumerate() {
        if patterns.iter().any(|p| p.matches(key)) {
            out.push(idx);
        }
    }
    out
}

pub fn cstring(b: &[u8]) -> String {
    let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
    String::from_utf8_lossy(&b[..end]).into_owned()
}

pub async fn write_op_header<W: AsyncWrite + Unpin>(
    w: &mut W,
    code: u16,
    status: u32,
) -> Result<(), UsbIpError> {
    let hdr = OpHeader {
        version: PROTOCOL_VERSION,
        code,
        status,
    };
    w.write_all(&hdr.to_bytes()).await?;
    Ok(())
}

pub async fn read_op_header<R: AsyncRead + Unpin>(r: &mut R) -> Result<OpHeader, UsbIpError> {
    let mut raw = [0u8; 8];
    r.read_exact(&mut raw).await?;
    Ok(OpHeader::parse(&raw))
}

pub async fn write_op_req_import<W: AsyncWrite + Unpin>(
    w: &mut W,
    bus_id: &str,
) -> Result<(), UsbIpError> {
    if bus_id.len() >= 32 {
        return Err(UsbIpError::Protocol(format!("busid too long: {bus_id}")));
    }
    let mut buf = [0u8; 8 + 32];
    let hdr = OpHeader {
        version: PROTOCOL_VERSION,
        code: OP_REQ_IMPORT,
        status: OP_STATUS_OK,
    };
    buf[0..8].copy_from_slice(&hdr.to_bytes());
    buf[8..8 + bus_id.len()].copy_from_slice(bus_id.as_bytes());
    w.write_all(&buf).await?;
    w.flush().await?;
    Ok(())
}

pub async fn read_op_req_import_body<R: AsyncRead + Unpin>(
    r: &mut R,
) -> Result<String, UsbIpError> {
    let mut field = [0u8; 32];
    r.read_exact(&mut field).await?;
    Ok(cstring(&field))
}

pub async fn write_op_rep_import<W: AsyncWrite + Unpin>(
    w: &mut W,
    status: u32,
    info: Option<&DeviceInfoTruncated>,
) -> Result<(), UsbIpError> {
    write_op_header(w, OP_REP_IMPORT, status).await?;
    if status == OP_STATUS_OK
        && let Some(dev) = info
    {
        w.write_all(&dev.to_wire()).await?;
    }
    w.flush().await?;
    Ok(())
}

pub async fn read_op_rep_import_body<R: AsyncRead + Unpin>(
    r: &mut R,
) -> Result<DeviceInfoTruncated, UsbIpError> {
    let mut raw = [0u8; DEVICE_INFO_WIRE_SIZE];
    r.read_exact(&mut raw).await?;
    Ok(DeviceInfoTruncated::from_wire(&raw))
}

pub async fn write_op_rep_devlist<W: AsyncWrite + Unpin>(
    w: &mut W,
    entries: &[DeviceEntry],
) -> Result<(), UsbIpError> {
    let mut out = Vec::with_capacity(12 + entries.len() * DEVICE_INFO_WIRE_SIZE);
    let hdr = OpHeader {
        version: PROTOCOL_VERSION,
        code: OP_REP_DEVLIST,
        status: OP_STATUS_OK,
    };
    out.extend_from_slice(&hdr.to_bytes());
    out.extend_from_slice(&(entries.len() as u32).to_be_bytes());
    for entry in entries {
        let mut info = entry.info.clone();
        info.b_num_interfaces = entry.interfaces.len() as u8;
        out.extend_from_slice(&info.to_wire());
        for iface in &entry.interfaces {
            out.extend_from_slice(&iface.to_wire());
        }
    }
    w.write_all(&out).await?;
    w.flush().await?;
    Ok(())
}

pub async fn read_op_rep_devlist_body<R: AsyncRead + Unpin>(
    r: &mut R,
) -> Result<Vec<DeviceEntry>, UsbIpError> {
    let mut cnt_buf = [0u8; 4];
    r.read_exact(&mut cnt_buf).await?;
    let count = u32::from_be_bytes(cnt_buf);
    if count > MAX_OP_REP_DEVLIST_ENTRIES {
        return Err(UsbIpError::Protocol(format!(
            "OP_REP_DEVLIST device count too large: {count}"
        )));
    }
    let mut body_bytes = 4usize;
    let mut entries = Vec::with_capacity(count as usize);
    for _ in 0..count {
        body_bytes += DEVICE_INFO_WIRE_SIZE;
        if body_bytes > MAX_OP_REP_DEVLIST_BODY_BYTES {
            return Err(UsbIpError::Protocol(
                "OP_REP_DEVLIST body too large".to_string(),
            ));
        }
        let mut info_raw = [0u8; DEVICE_INFO_WIRE_SIZE];
        r.read_exact(&mut info_raw).await?;
        let info = DeviceInfoTruncated::from_wire(&info_raw);
        let n_if = usize::from(info.b_num_interfaces);
        body_bytes += n_if * DEVICE_INTERFACE_WIRE_SIZE;
        if body_bytes > MAX_OP_REP_DEVLIST_BODY_BYTES {
            return Err(UsbIpError::Protocol(
                "OP_REP_DEVLIST interface data too large".to_string(),
            ));
        }
        let mut interfaces = Vec::with_capacity(n_if);
        for _ in 0..n_if {
            let mut if_raw = [0u8; DEVICE_INTERFACE_WIRE_SIZE];
            r.read_exact(&mut if_raw).await?;
            interfaces.push(DeviceInterface::from_wire(&if_raw));
        }
        entries.push(DeviceEntry {
            info,
            interfaces,
            serial: String::new(),
            product: String::new(),
        });
    }
    Ok(entries)
}
