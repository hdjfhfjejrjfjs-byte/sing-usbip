use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::UsbIpError;
use crate::protocol::{DeviceEntry, DeviceInfoTruncated, DeviceInterface};

pub const CONTROL_PROTOCOL_VERSION: u8 = 1;
pub const CONTROL_PREFACE: [u8; 8] = *b"SBUSBIP1";

pub const CONTROL_FRAME_HELLO: u8 = 1;
pub const CONTROL_FRAME_ACK: u8 = 2;
pub const CONTROL_FRAME_PING: u8 = 3;
pub const CONTROL_FRAME_PONG: u8 = 4;
pub const CONTROL_FRAME_DEVICE_SNAPSHOT: u8 = 5;

const MAX_CONTROL_PAYLOAD_LENGTH: usize = (64 << 10) - 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum DeviceState {
    #[default]
    #[serde(rename = "0")]
    Idle = 0,
    #[serde(rename = "1")]
    Attached = 1,
    #[serde(rename = "2")]
    Unavailable = 2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[repr(i32)]
pub enum BackendId {
    #[default]
    Unspecified = 0,
    LinuxSysfs = 1,
    Dynamic = 2,
    DarwinIoKit = 3,
    WindowsVBoxUsb = 4,
}

impl BackendId {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::LinuxSysfs => "linux-sysfs",
            Self::Dynamic => "dynamic",
            Self::DarwinIoKit => "darwin-iokit",
            Self::WindowsVBoxUsb => "windows-vboxusb",
            Self::Unspecified => "",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlDeviceInterface {
    pub class: u8,
    pub subclass: u8,
    pub protocol: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlDeviceInfo {
    pub busid: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub stable_id: String,
    #[serde(default)]
    pub backend: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub path: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub serial: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub product: String,
    pub vendor_id: u16,
    pub product_id: u16,
    #[serde(default)]
    pub bcd_device: u16,
    pub busnum: u32,
    pub devnum: u32,
    pub speed: u32,
    pub device_class: u8,
    pub device_subclass: u8,
    pub device_protocol: u8,
    pub configuration_value: u8,
    pub num_configurations: u8,
    pub num_interfaces: u8,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interfaces: Vec<ControlDeviceInterface>,
    pub state: i32,
    #[serde(default)]
    pub status_code: i32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub status_reason: String,
}

impl ControlDeviceInfo {
    pub fn from_entry(
        entry: &DeviceEntry,
        backend: BackendId,
        stable_id: String,
        state: DeviceState,
        status_code: i32,
        status_reason: String,
    ) -> Self {
        let interfaces = entry
            .interfaces
            .iter()
            .map(|i| ControlDeviceInterface {
                class: i.b_interface_class,
                subclass: i.b_interface_sub_class,
                protocol: i.b_interface_protocol,
            })
            .collect();
        Self {
            busid: entry.info.bus_id_string(),
            stable_id,
            backend: backend as i32,
            path: entry.info.path_string(),
            serial: entry.serial.clone(),
            product: entry.product.clone(),
            vendor_id: entry.info.id_vendor,
            product_id: entry.info.id_product,
            bcd_device: entry.info.bcd_device,
            busnum: entry.info.bus_num,
            devnum: entry.info.dev_num,
            speed: entry.info.speed,
            device_class: entry.info.b_device_class,
            device_subclass: entry.info.b_device_sub_class,
            device_protocol: entry.info.b_device_protocol,
            configuration_value: entry.info.b_configuration_value,
            num_configurations: entry.info.b_num_configurations,
            num_interfaces: entry.info.b_num_interfaces,
            interfaces,
            state: state as i32,
            status_code,
            status_reason,
        }
    }

    pub fn to_device_entry(&self) -> Option<DeviceEntry> {
        let mut info = DeviceInfoTruncated::default();
        info.set_bus_id(&self.busid).ok()?;
        info.set_path(&self.path);
        info.bus_num = self.busnum;
        info.dev_num = self.devnum;
        info.speed = self.speed;
        info.id_vendor = self.vendor_id;
        info.id_product = self.product_id;
        info.bcd_device = self.bcd_device;
        info.b_device_class = self.device_class;
        info.b_device_sub_class = self.device_subclass;
        info.b_device_protocol = self.device_protocol;
        info.b_configuration_value = self.configuration_value;
        info.b_num_configurations = self.num_configurations;
        info.b_num_interfaces = self.num_interfaces;
        let interfaces = self
            .interfaces
            .iter()
            .map(|i| DeviceInterface {
                b_interface_class: i.class,
                b_interface_sub_class: i.subclass,
                b_interface_protocol: i.protocol,
                padding: 0,
            })
            .collect();
        Some(DeviceEntry {
            info,
            interfaces,
            serial: self.serial.clone(),
            product: self.product.clone(),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControlDeviceSnapshot {
    pub devices: Vec<ControlDeviceInfo>,
}

#[derive(Debug, Clone, Copy)]
pub struct ControlFrame {
    pub frame_type: u8,
    pub version: u8,
    pub payload_length: u16,
}

#[derive(Debug, Clone)]
pub struct ControlMessage {
    pub frame: ControlFrame,
    pub payload: Vec<u8>,
}

pub async fn read_control_message<R: AsyncRead + Unpin>(
    r: &mut R,
) -> Result<ControlMessage, UsbIpError> {
    let mut raw = [0u8; 4];
    r.read_exact(&mut raw).await?;
    let len = u16::from_be_bytes([raw[2], raw[3]]);
    let mut payload = vec![0u8; usize::from(len)];
    if len > 0 {
        r.read_exact(&mut payload).await?;
    }
    Ok(ControlMessage {
        frame: ControlFrame {
            frame_type: raw[0],
            version: raw[1],
            payload_length: len,
        },
        payload,
    })
}

pub async fn write_control_message<W: AsyncWrite + Unpin>(
    w: &mut W,
    frame_type: u8,
    payload: &[u8],
) -> Result<(), UsbIpError> {
    if payload.len() > MAX_CONTROL_PAYLOAD_LENGTH {
        return Err(UsbIpError::Control(format!(
            "control payload too large: {}",
            payload.len()
        )));
    }
    let len = payload.len() as u16;
    let mut buf = Vec::with_capacity(4 + payload.len());
    buf.push(frame_type);
    buf.push(CONTROL_PROTOCOL_VERSION);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    w.write_all(&buf).await?;
    w.flush().await?;
    Ok(())
}

pub async fn client_control_handshake<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
) -> Result<(), UsbIpError> {
    stream.write_all(&CONTROL_PREFACE).await?;
    write_control_message(stream, CONTROL_FRAME_HELLO, &[]).await?;
    let ack = read_control_message(stream).await?;
    if !ack.payload.is_empty() {
        return Err(UsbIpError::Control(
            "unexpected control ack payload".to_string(),
        ));
    }
    if ack.frame.frame_type != CONTROL_FRAME_ACK {
        return Err(UsbIpError::Control(format!(
            "unexpected control ack frame {}",
            ack.frame.frame_type
        )));
    }
    if ack.frame.version != CONTROL_PROTOCOL_VERSION {
        return Err(UsbIpError::Control(format!(
            "unsupported control version {}",
            ack.frame.version
        )));
    }
    Ok(())
}
