use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::error::UsbIpError;

pub const CMD_SUBMIT: u32 = 0x0000_0001;
pub const CMD_UNLINK: u32 = 0x0000_0002;
pub const RET_SUBMIT: u32 = 0x0000_0003;
pub const RET_UNLINK: u32 = 0x0000_0004;

pub const USBIP_DIR_OUT: u32 = 0;
pub const USBIP_DIR_IN: u32 = 1;

pub const NON_ISO_PACKET_COUNT: i32 = -1;
pub const USBIP_STATUS_EIO: i32 = -5;
pub const USBIP_STATUS_ECONNRESET: i32 = -104;

const UNLINK_BODY_SIZE: usize = 28;
const ISO_DESC_WIRE_SIZE: usize = 16;
const MAX_TRANSFER_BUFFER_LENGTH: i32 = 16 << 20;
const MAX_ISO_PACKETS: i32 = 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DataHeader {
    pub command: u32,
    pub seq_num: u32,
    pub dev_id: u32,
    pub direction: u32,
    pub endpoint: u32,
}

impl DataHeader {
    pub fn to_bytes(self) -> [u8; 20] {
        let mut out = [0u8; 20];
        out[0..4].copy_from_slice(&self.command.to_be_bytes());
        out[4..8].copy_from_slice(&self.seq_num.to_be_bytes());
        out[8..12].copy_from_slice(&self.dev_id.to_be_bytes());
        out[12..16].copy_from_slice(&self.direction.to_be_bytes());
        out[16..20].copy_from_slice(&self.endpoint.to_be_bytes());
        out
    }

    pub fn from_bytes(raw: &[u8; 20]) -> Self {
        Self {
            command: u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]),
            seq_num: u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]),
            dev_id: u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]),
            direction: u32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]),
            endpoint: u32::from_be_bytes([raw[16], raw[17], raw[18], raw[19]]),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IsoPacketDescriptor {
    pub offset: i32,
    pub length: i32,
    pub actual_length: i32,
    pub status: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubmitCommand {
    pub header: DataHeader,
    pub transfer_flags: i32,
    pub transfer_buffer_length: i32,
    pub start_frame: i32,
    pub number_of_packets: i32,
    pub interval: i32,
    pub setup: [u8; 8],
    pub buffer: Vec<u8>,
    pub iso_packets: Vec<IsoPacketDescriptor>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubmitResponse {
    pub header: DataHeader,
    pub status: i32,
    pub actual_length: i32,
    pub start_frame: i32,
    pub number_of_packets: i32,
    pub error_count: i32,
    pub setup: [u8; 8],
    pub buffer: Vec<u8>,
    pub iso_packets: Vec<IsoPacketDescriptor>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnlinkCommand {
    pub header: DataHeader,
    pub seq_num: u32,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UnlinkResponse {
    pub header: DataHeader,
    pub status: i32,
}

pub async fn read_data_header<R: AsyncRead + Unpin>(r: &mut R) -> Result<DataHeader, UsbIpError> {
    let mut raw = [0u8; 20];
    r.read_exact(&mut raw).await?;
    Ok(DataHeader::from_bytes(&raw))
}

fn should_carry_buffer(direction: u32, is_command: bool) -> bool {
    if is_command {
        direction == USBIP_DIR_OUT
    } else {
        direction == USBIP_DIR_IN
    }
}

fn normalize_iso_count(count: i32, packets: &[IsoPacketDescriptor]) -> i32 {
    if count == 0 && packets.is_empty() {
        NON_ISO_PACKET_COUNT
    } else if count == 0 {
        packets.len() as i32
    } else {
        count
    }
}

fn validate_buffer_len(len: i32) -> Result<usize, UsbIpError> {
    if !(0..=MAX_TRANSFER_BUFFER_LENGTH).contains(&len) {
        return Err(UsbIpError::Protocol(format!(
            "invalid USB/IP transfer buffer length: {len}"
        )));
    }
    Ok(len as usize)
}

fn validate_iso_count(count: i32) -> Result<(), UsbIpError> {
    if !(NON_ISO_PACKET_COUNT..=MAX_ISO_PACKETS).contains(&count) {
        return Err(UsbIpError::Protocol(format!(
            "invalid USB/IP iso packet count: {count}"
        )));
    }
    Ok(())
}

async fn read_payload<R: AsyncRead + Unpin>(
    r: &mut R,
    direction: u32,
    buf_len: i32,
    pkt_count: i32,
    is_command: bool,
) -> Result<(Vec<u8>, Vec<IsoPacketDescriptor>), UsbIpError> {
    let size = validate_buffer_len(buf_len)?;
    validate_iso_count(pkt_count)?;
    let mut buffer = Vec::new();
    if should_carry_buffer(direction, is_command) && size > 0 {
        buffer.resize(size, 0);
        r.read_exact(&mut buffer).await?;
    }
    let mut iso_packets = Vec::new();
    if pkt_count > 0 {
        iso_packets.reserve(pkt_count as usize);
        let mut raw = [0u8; ISO_DESC_WIRE_SIZE];
        for _ in 0..pkt_count {
            r.read_exact(&mut raw).await?;
            let desc = IsoPacketDescriptor {
                offset: i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]),
                length: i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]),
                actual_length: i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]),
                status: i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]),
            };
            if is_command {
                if desc.offset < 0 || desc.length < 0 {
                    return Err(UsbIpError::Protocol(
                        "negative ISO descriptor offset/length".to_string(),
                    ));
                }
                if i64::from(desc.offset) + i64::from(desc.length) > i64::from(buf_len) {
                    return Err(UsbIpError::Protocol(
                        "ISO descriptor exceeds transfer buffer".to_string(),
                    ));
                }
            }
            iso_packets.push(desc);
        }
    }
    Ok((buffer, iso_packets))
}

pub async fn read_submit_command_body<R: AsyncRead + Unpin>(
    r: &mut R,
    header: DataHeader,
) -> Result<SubmitCommand, UsbIpError> {
    let mut raw = [0u8; 28];
    r.read_exact(&mut raw).await?;
    let transfer_flags = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let transfer_buffer_length = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let start_frame = i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
    let number_of_packets = i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
    let interval = i32::from_be_bytes([raw[16], raw[17], raw[18], raw[19]]);
    let mut setup = [0u8; 8];
    setup.copy_from_slice(&raw[20..28]);

    let (buffer, iso_packets) = read_payload(
        r,
        header.direction,
        transfer_buffer_length,
        number_of_packets,
        true,
    )
    .await?;

    Ok(SubmitCommand {
        header,
        transfer_flags,
        transfer_buffer_length,
        start_frame,
        number_of_packets,
        interval,
        setup,
        buffer,
        iso_packets,
    })
}

pub async fn read_submit_response_body<R: AsyncRead + Unpin>(
    r: &mut R,
    header: DataHeader,
    request_direction: u32,
) -> Result<SubmitResponse, UsbIpError> {
    let mut raw = [0u8; 28];
    r.read_exact(&mut raw).await?;
    let status = i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let actual_length = i32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let start_frame = i32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
    let number_of_packets = i32::from_be_bytes([raw[12], raw[13], raw[14], raw[15]]);
    let error_count = i32::from_be_bytes([raw[16], raw[17], raw[18], raw[19]]);
    let mut setup = [0u8; 8];
    setup.copy_from_slice(&raw[20..28]);

    let (buffer, iso_packets) = read_payload(
        r,
        request_direction,
        actual_length.max(0),
        number_of_packets,
        false,
    )
    .await?;

    Ok(SubmitResponse {
        header,
        status,
        actual_length,
        start_frame,
        number_of_packets,
        error_count,
        setup,
        buffer,
        iso_packets,
    })
}

pub async fn read_unlink_command_body<R: AsyncRead + Unpin>(
    r: &mut R,
    header: DataHeader,
) -> Result<UnlinkCommand, UsbIpError> {
    let mut raw = [0u8; UNLINK_BODY_SIZE];
    r.read_exact(&mut raw).await?;
    Ok(UnlinkCommand {
        header,
        seq_num: u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]),
    })
}

pub async fn read_unlink_response_body<R: AsyncRead + Unpin>(
    r: &mut R,
    header: DataHeader,
) -> Result<UnlinkResponse, UsbIpError> {
    let mut raw = [0u8; UNLINK_BODY_SIZE];
    r.read_exact(&mut raw).await?;
    Ok(UnlinkResponse {
        header,
        status: i32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]),
    })
}

pub async fn write_submit_command<W: AsyncWrite + Unpin>(
    w: &mut W,
    cmd: &SubmitCommand,
) -> Result<(), UsbIpError> {
    let expected = validate_buffer_len(cmd.transfer_buffer_length)?;
    if should_carry_buffer(cmd.header.direction, true) {
        if cmd.buffer.len() != expected {
            return Err(UsbIpError::Protocol(format!(
                "submit payload mismatch: header={expected}, buffer={}",
                cmd.buffer.len()
            )));
        }
    } else if !cmd.buffer.is_empty() {
        return Err(UsbIpError::Protocol(
            "unexpected payload buffer on IN command".to_string(),
        ));
    }

    let pkt_count = normalize_iso_count(cmd.number_of_packets, &cmd.iso_packets);
    validate_iso_count(pkt_count)?;

    let mut wire = Vec::with_capacity(
        48 + cmd.buffer.len() + cmd.iso_packets.len() * ISO_DESC_WIRE_SIZE,
    );
    wire.extend_from_slice(&cmd.header.to_bytes());
    wire.extend_from_slice(&cmd.transfer_flags.to_be_bytes());
    wire.extend_from_slice(&cmd.transfer_buffer_length.to_be_bytes());
    wire.extend_from_slice(&cmd.start_frame.to_be_bytes());
    wire.extend_from_slice(&pkt_count.to_be_bytes());
    wire.extend_from_slice(&cmd.interval.to_be_bytes());
    wire.extend_from_slice(&cmd.setup);
    if should_carry_buffer(cmd.header.direction, true) {
        wire.extend_from_slice(&cmd.buffer);
    }
    for iso in &cmd.iso_packets {
        wire.extend_from_slice(&iso.offset.to_be_bytes());
        wire.extend_from_slice(&iso.length.to_be_bytes());
        wire.extend_from_slice(&iso.actual_length.to_be_bytes());
        wire.extend_from_slice(&iso.status.to_be_bytes());
    }
    w.write_all(&wire).await?;
    w.flush().await?;
    Ok(())
}

pub async fn write_submit_response<W: AsyncWrite + Unpin>(
    w: &mut W,
    resp: &SubmitResponse,
) -> Result<(), UsbIpError> {
    let actual = resp.actual_length.max(0);
    let expected = validate_buffer_len(actual)?;
    if should_carry_buffer(resp.header.direction, false) {
        if resp.buffer.len() != expected {
            return Err(UsbIpError::Protocol(format!(
                "response payload mismatch: actual={expected}, buffer={}",
                resp.buffer.len()
            )));
        }
    } else if !resp.buffer.is_empty() {
        return Err(UsbIpError::Protocol(
            "unexpected payload buffer on OUT response".to_string(),
        ));
    }

    let pkt_count = normalize_iso_count(resp.number_of_packets, &resp.iso_packets);
    validate_iso_count(pkt_count)?;

    // USB/IP response header zeroes dev_id/direction/endpoint on the wire.
    let wire_hdr = DataHeader {
        command: resp.header.command,
        seq_num: resp.header.seq_num,
        dev_id: 0,
        direction: 0,
        endpoint: 0,
    };

    let mut wire = Vec::with_capacity(
        48 + resp.buffer.len() + resp.iso_packets.len() * ISO_DESC_WIRE_SIZE,
    );
    wire.extend_from_slice(&wire_hdr.to_bytes());
    wire.extend_from_slice(&resp.status.to_be_bytes());
    wire.extend_from_slice(&actual.to_be_bytes());
    wire.extend_from_slice(&resp.start_frame.to_be_bytes());
    wire.extend_from_slice(&pkt_count.to_be_bytes());
    wire.extend_from_slice(&resp.error_count.to_be_bytes());
    wire.extend_from_slice(&resp.setup);
    if should_carry_buffer(resp.header.direction, false) {
        wire.extend_from_slice(&resp.buffer);
    }
    for iso in &resp.iso_packets {
        wire.extend_from_slice(&iso.offset.to_be_bytes());
        wire.extend_from_slice(&iso.length.to_be_bytes());
        wire.extend_from_slice(&iso.actual_length.to_be_bytes());
        wire.extend_from_slice(&iso.status.to_be_bytes());
    }
    w.write_all(&wire).await?;
    w.flush().await?;
    Ok(())
}

pub async fn write_unlink_command<W: AsyncWrite + Unpin>(
    w: &mut W,
    cmd: &UnlinkCommand,
) -> Result<(), UsbIpError> {
    let mut wire = [0u8; 20 + UNLINK_BODY_SIZE];
    wire[0..20].copy_from_slice(&cmd.header.to_bytes());
    wire[20..24].copy_from_slice(&cmd.seq_num.to_be_bytes());
    w.write_all(&wire).await?;
    w.flush().await?;
    Ok(())
}

pub async fn write_unlink_response<W: AsyncWrite + Unpin>(
    w: &mut W,
    resp: &UnlinkResponse,
) -> Result<(), UsbIpError> {
    let wire_hdr = DataHeader {
        command: resp.header.command,
        seq_num: resp.header.seq_num,
        dev_id: 0,
        direction: 0,
        endpoint: 0,
    };
    let mut wire = [0u8; 20 + UNLINK_BODY_SIZE];
    wire[0..20].copy_from_slice(&wire_hdr.to_bytes());
    wire[20..24].copy_from_slice(&resp.status.to_be_bytes());
    w.write_all(&wire).await?;
    w.flush().await?;
    Ok(())
}
