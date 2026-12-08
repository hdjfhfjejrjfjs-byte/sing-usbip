#![forbid(unsafe_code)]

pub mod client;
pub mod control;
pub mod data;
pub mod error;
pub mod host;
pub mod peer;
pub mod protocol;
pub mod server;
pub mod session;

pub use client::{ClientOptions, ClientService};
pub use control::{
    BackendId, CONTROL_PREFACE, CONTROL_PROTOCOL_VERSION, ControlDeviceInfo,
    ControlDeviceInterface, ControlDeviceSnapshot, DeviceState,
};
pub use data::{
    CMD_SUBMIT, CMD_UNLINK, DataHeader, IsoPacketDescriptor, NON_ISO_PACKET_COUNT, RET_SUBMIT,
    RET_UNLINK, SubmitCommand, SubmitResponse, USBIP_DIR_IN, USBIP_DIR_OUT, UnlinkCommand,
    UnlinkResponse,
};
pub use error::UsbIpError;
pub use host::{
    AttachedSession, DataSession, DynamicHost, Export, ExportHost, ExportSnapshot, ImportHost,
    ProvidedDeviceInfo, UserspaceImportHost,
};
pub use peer::{UrbTransaction, UsbIpPeer};
pub use protocol::{
    DEFAULT_PORT, DeviceEntry, DeviceInfoTruncated, DeviceInterface, DeviceKey, DeviceMatch,
    OP_REP_DEVLIST, OP_REP_IMPORT, OP_REQ_DEVLIST, OP_REQ_IMPORT, OP_STATUS_ERROR, OP_STATUS_OK,
    PROTOCOL_VERSION, SPEED_FULL, SPEED_HIGH, SPEED_LOW, SPEED_SUPER, SPEED_SUPER_PLUS,
    USB_ENDPOINT_TRANSFER_BULK, USB_ENDPOINT_TRANSFER_CONTROL, USB_ENDPOINT_TRANSFER_INTERRUPT,
    USB_ENDPOINT_TRANSFER_ISOCHRONOUS, select_matches, usbip_endpoint_interval,
};
pub use server::{ServerOptions, ServerService};
pub use session::{DeviceTransport, UrbRequest, UrbResponse, UserspaceUrbSession};

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use async_trait::async_trait;
    use sing::Socksaddr;
    use tokio::sync::Notify;

    use super::*;

    struct MockUsbDevice {
        hang_ep2: Notify,
    }

    #[async_trait]
    impl DeviceTransport for MockUsbDevice {
        async fn submit(&self, req: UrbRequest) -> UrbResponse {
            if (req.endpoint & 0x0f) == 2 {
                // Slow/cancellable endpoint to test CMD_UNLINK
                self.hang_ep2.notified().await;
                return UrbResponse {
                    status: -104,
                    actual_length: 0,
                    buffer: Vec::new(),
                    iso_packets: Vec::new(),
                    error: None,
                };
            }
            if req.command.header.direction == USBIP_DIR_OUT {
                UrbResponse {
                    status: 0,
                    actual_length: req.buffer.len() as i32,
                    buffer: Vec::new(),
                    iso_packets: Vec::new(),
                    error: None,
                }
            } else {
                let reply = b"USBIP-PURE-RUST-DESCRIPTOR".to_vec();
                let take = reply.len().min(req.buffer.len());
                UrbResponse {
                    status: 0,
                    actual_length: take as i32,
                    buffer: reply[..take].to_vec(),
                    iso_packets: Vec::new(),
                    error: None,
                }
            }
        }

        async fn abort_endpoint(&self, endpoint: u8) -> Result<(), UsbIpError> {
            if (endpoint & 0x0f) == 2 {
                self.hang_ep2.notify_waiters();
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn test_usbip_dynamic_server_client_auto_attach_urb_and_unlink() {
        let dyn_host = DynamicHost::new();
        let mut dev_info = DeviceInfoTruncated::new("1-1", 0x1d6b, 0x0104).unwrap();
        dev_info.speed = SPEED_HIGH;

        let transport = Arc::new(MockUsbDevice {
            hang_ep2: Notify::new(),
        });
        dyn_host
            .add_device(
                ProvidedDeviceInfo {
                    entry: DeviceEntry {
                        info: dev_info.clone(),
                        interfaces: vec![DeviceInterface {
                            b_interface_class: 0x03,
                            b_interface_sub_class: 0x01,
                            b_interface_protocol: 0x02,
                            padding: 0,
                        }],
                        serial: "SN-9001".to_string(),
                        product: "Virtual HID".to_string(),
                    },
                    stable_id: "dyn:1-1".to_string(),
                },
                transport,
            )
            .unwrap();

        let server = ServerService::new_dynamic(
            ServerOptions {
                listen_address: Socksaddr::parse("127.0.0.1:0"),
                devices: Vec::new(),
            },
            dyn_host.clone(),
        );
        let listen_addr = server.start().await.unwrap();

        let import_host = UserspaceImportHost::new();
        let client = ClientService::with_import_host(
            ClientOptions {
                dialer: None,
                server_address: Socksaddr::from(listen_addr),
                devices: vec![DeviceMatch {
                    vendor_id: 0x1d6b,
                    product_id: 0x0104,
                    ..DeviceMatch::default()
                }],
            },
            import_host.clone(),
        )
        .unwrap();

        // 1. Standard OP_REQ_DEVLIST check before attach
        let devlist = client.fetch_devlist().await.unwrap();
        assert_eq!(devlist.len(), 1);
        assert_eq!(devlist[0].info.bus_id_string(), "1-1");
        assert_eq!(devlist[0].info.id_vendor, 0x1d6b);

        // 2. Start ClientService (SBUSBIP1 control handshake -> snapshot -> OP_REQ_IMPORT auto-attach)
        client.start().unwrap();

        let mut peer_opt = None;
        for _ in 0..40 {
            if let Some(found) = import_host.attached_peer("1-1") {
                peer_opt = Some(found);
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let (attached_info, peer) = peer_opt.expect("client auto-attached 1-1");
        assert_eq!(attached_info.id_product, 0x0104);

        // 3. Submit IN URB and verify payload
        let in_txn = peer
            .submit(SubmitCommand {
                header: DataHeader {
                    dev_id: attached_info.dev_id(),
                    direction: USBIP_DIR_IN,
                    endpoint: 1,
                    ..DataHeader::default()
                },
                transfer_buffer_length: 64,
                ..SubmitCommand::default()
            })
            .await
            .unwrap();
        let in_resp = in_txn.wait().await.unwrap();
        assert_eq!(in_resp.status, 0);
        assert_eq!(in_resp.buffer, b"USBIP-PURE-RUST-DESCRIPTOR");

        // 4. Submit OUT URB
        let out_txn = peer
            .submit(SubmitCommand {
                header: DataHeader {
                    dev_id: attached_info.dev_id(),
                    direction: USBIP_DIR_OUT,
                    endpoint: 1,
                    ..DataHeader::default()
                },
                transfer_buffer_length: 5,
                buffer: b"HELLO".to_vec(),
                ..SubmitCommand::default()
            })
            .await
            .unwrap();
        let out_resp = out_txn.wait().await.unwrap();
        assert_eq!(out_resp.status, 0);
        assert_eq!(out_resp.actual_length, 5);

        // 5. Submit hanging URB on EP 2 and cancel via CMD_UNLINK
        let hang_txn = peer
            .submit(SubmitCommand {
                header: DataHeader {
                    dev_id: attached_info.dev_id(),
                    direction: USBIP_DIR_IN,
                    endpoint: 2,
                    ..DataHeader::default()
                },
                transfer_buffer_length: 32,
                ..SubmitCommand::default()
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        hang_txn.cancel().await.unwrap();
        let unlink_res = hang_txn.wait().await;
        assert!(matches!(unlink_res, Err(UsbIpError::Canceled)));

        client.close();
        server.close().await;
    }

    #[test]
    fn test_usbip_endpoint_interval_matches_usb_spec() {
        assert_eq!(
            usbip_endpoint_interval(SPEED_FULL, USB_ENDPOINT_TRANSFER_INTERRUPT, 0),
            1
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_LOW, USB_ENDPOINT_TRANSFER_INTERRUPT, 10),
            10
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_HIGH, USB_ENDPOINT_TRANSFER_INTERRUPT, 4),
            8
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_SUPER, USB_ENDPOINT_TRANSFER_INTERRUPT, 0),
            1
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_SUPER_PLUS, USB_ENDPOINT_TRANSFER_INTERRUPT, 20),
            32768
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_FULL, USB_ENDPOINT_TRANSFER_ISOCHRONOUS, 3),
            4
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_HIGH, USB_ENDPOINT_TRANSFER_BULK, 4),
            0
        );
        assert_eq!(
            usbip_endpoint_interval(SPEED_HIGH, USB_ENDPOINT_TRANSFER_CONTROL, 4),
            0
        );
    }
}
