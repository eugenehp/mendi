//! BLE client for the Mendi neurofeedback headband.
//!
//! Handles scanning, connecting, GATT subscription, and notification dispatch.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use log::{debug, info, warn};
use prost::Message;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::ble::{self, Char, Filter, Link, Notifications};
use crate::parse::{parse_adc, parse_calibration, parse_diagnostics, parse_frame, parse_sensor};
use crate::platform;
use crate::protocol::*;
use crate::types::{DeviceInfo, MendiEvent, MENDI_FCC_ID};
use crate::wire;

// ── GATT helpers ─────────────────────────────────────────────────────────────

// Everything Bluetooth goes through `crate::ble`, which is the one module that
// names a `webbluetooth` version.

/// What a scan or device request matches: anything named like a Mendi, and —
/// when `filter_by_service_uuid` is set — advertising the Mendi service as well.
fn mendi_filter(config: &MendiClientConfig) -> Filter {
    Filter {
        service: config.filter_by_service_uuid.then_some(MENDI_SERVICE_UUID),
        name_prefix: Some(config.name_prefix.clone()),
    }
}

/// What a device is granted: the Mendi service and Device Information.
///
/// Named even when the filter already matches on one, because a Web Bluetooth
/// grant covers exactly the services it lists and the GATT lookups refuse
/// everything else.
const MENDI_SERVICES: [Uuid; 2] = [MENDI_SERVICE_UUID, DEVICE_INFORMATION_SERVICE];

/// Pick one characteristic out of a service's discovered set.
fn find_char(chars: &[Char], uuid: Uuid) -> Option<Char> {
    chars.iter().find(|c| c.uuid() == uuid).cloned()
}

/// Read a UTF-8 string characteristic, or `None` if it is absent or unreadable.
async fn read_string(chars: &[Char], uuid: Uuid) -> Option<String> {
    let characteristic = find_char(chars, uuid)?;
    let value = characteristic.read().await.ok()?;
    String::from_utf8(value).ok()
}

// ── MendiDevice ──────────────────────────────────────────────────────────────

/// A Mendi headband discovered during a BLE scan.
///
/// Returned by [`MendiClient::scan`]; pass to [`MendiClient::connect_to`]
/// to establish a connection.
#[derive(Clone, Debug)]
pub struct MendiDevice {
    /// Advertised device name (e.g. "Mendi").
    pub name: String,
    /// Platform BLE identifier.
    /// • macOS / iOS — a per-host UUID the system assigns; the same headband
    ///   has a different one on a different machine, because Apple never
    ///   exposes the hardware address
    /// • elsewhere — the Bluetooth address (`AA:BB:CC:DD:EE:FF`)
    pub id: String,
    pub(crate) device: ble::Device,
}

// ── MendiClientConfig ────────────────────────────────────────────────────────

/// Configuration for [`MendiClient`].
#[derive(Debug, Clone)]
pub struct MendiClientConfig {
    /// BLE scan duration in seconds. Default: `10`.
    pub scan_timeout_secs: u64,
    /// Device name prefix to match during scanning. Default: `"Mendi"`.
    pub name_prefix: String,
    /// Use the Mendi service UUID (`fc3eabb0-…`) as a BLE scan filter.
    ///
    /// When `true`, only devices advertising the Mendi service are returned.
    /// When `false`, scanning relies solely on the name prefix (useful if
    /// the headband does not include the service UUID in its advertisements).
    /// Default: `true`.
    pub filter_by_service_uuid: bool,
}

impl Default for MendiClientConfig {
    fn default() -> Self {
        Self {
            scan_timeout_secs: 10,
            name_prefix: MENDI_NAME_PREFIX.into(),
            filter_by_service_uuid: true,
        }
    }
}

// ── MendiClient ──────────────────────────────────────────────────────────────

/// BLE client for the Mendi neurofeedback headband.
///
/// # Quick start
///
/// ```no_run
/// use mendi::prelude::*;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let client = MendiClient::new(MendiClientConfig::default());
///     let (mut rx, handle) = client.connect().await?;
///
///     while let Some(event) = rx.recv().await {
///         match event {
///             MendiEvent::Frame(f) => {
///                 println!("IR left={} right={} pulse={}",
///                     f.ir_left, f.ir_right, f.ir_pulse);
///             }
///             MendiEvent::Disconnected => break,
///             _ => {}
///         }
///     }
///     Ok(())
/// }
/// ```
pub struct MendiClient {
    config: MendiClientConfig,
}

impl MendiClient {
    /// Create a new client with the given configuration.
    pub fn new(config: MendiClientConfig) -> Self {
        Self { config }
    }

    // ── Scan ─────────────────────────────────────────────────────────────────

    /// Scan for all nearby Mendi headbands.
    ///
    /// Runs for `config.scan_timeout_secs` seconds and returns all matching
    /// devices. Every device returned has already been granted access to the
    /// services the client uses, so [`MendiClient::connect_to`] does not have
    /// to scan again.
    pub async fn scan(&self) -> Result<Vec<MendiDevice>> {
        // Waits for the adapter's first state report — what the old macOS
        // "wait for poweredOn" polling loop was doing by hand.
        ble::ready().await?;

        info!(
            "Scanning for Mendi devices ({} s) …",
            self.config.scan_timeout_secs
        );
        let window = Duration::from_secs(self.config.scan_timeout_secs);
        let found: Vec<MendiDevice> =
            ble::scan(&[mendi_filter(&self.config)], window, &MENDI_SERVICES)
                .await?
                .into_iter()
                .map(|f| MendiDevice {
                    name: f.name,
                    id: f.id,
                    device: f.device,
                })
                .collect();
        info!("{} device(s) found", found.len());
        Ok(found)
    }

    // ── Connect ──────────────────────────────────────────────────────────────

    /// Connect to a specific device from [`MendiClient::scan`].
    pub async fn connect_to(
        &self,
        device: MendiDevice,
    ) -> Result<(mpsc::Receiver<MendiEvent>, MendiHandle)> {
        self.setup(device.device, device.name).await
    }

    /// Scan for the first Mendi device, connect, and start streaming.
    ///
    /// Convenience method when only one headband is expected.
    pub async fn connect(&self) -> Result<(mpsc::Receiver<MendiEvent>, MendiHandle)> {
        ble::ready().await?;

        info!(
            "Scanning for Mendi device ({} s) …",
            self.config.scan_timeout_secs
        );
        // `FirstMatch` returns as soon as something matching advertises, so
        // the timeout is a deadline rather than a fixed scan window.
        let timeout_secs = self.config.scan_timeout_secs;
        let timeout = Duration::from_secs(timeout_secs);
        let device = ble::request_first(&[mendi_filter(&self.config)], &MENDI_SERVICES, timeout)
            .await
            .map_err(|e| anyhow!("Timed out scanning for Mendi after {timeout_secs} s: {e}"))?;

        let name = device.name().unwrap_or_else(|| "Mendi".into());
        info!("Found: {name}");

        self.setup(device, name).await
    }

    // ── Setup ────────────────────────────────────────────────────────────────

    async fn setup(
        &self,
        device: ble::Device,
        device_name: String,
    ) -> Result<(mpsc::Receiver<MendiEvent>, MendiHandle)> {
        let gatt = device.link();

        // `connect()` has no deadline of its own — it waits for the peripheral
        // to come into range for as long as that takes — so one is imposed.
        platform::timeout(Duration::from_secs(10), device.connect())
            .await
            .map_err(|_| anyhow!("BLE connect() timed out after 10 s"))??;

        let service = platform::timeout(
            Duration::from_secs(15),
            gatt.primary_service(MENDI_SERVICE_UUID),
        )
        .await
        .map_err(|_| anyhow!("service discovery timed out after 15 s"))??;
        let chars = service.characteristics().await?;
        info!("Connected, services discovered: {device_name}");

        // Read device info from the standard Device Information service. Not
        // every firmware exposes it, so its absence is not an error.
        let info_chars = match gatt.primary_service(DEVICE_INFORMATION_SERVICE).await {
            Ok(s) => s.characteristics().await.unwrap_or_default(),
            Err(e) => {
                debug!("Device Information service unavailable: {e}");
                vec![]
            }
        };
        let device_info = DeviceInfo {
            firmware_version: read_string(&info_chars, FIRMWARE_REVISION).await,
            hardware_version: read_string(&info_chars, HARDWARE_REVISION).await,
            id: device.id(),
            name: device_name.clone(),
            fcc_id: MENDI_FCC_ID.into(),
        };
        info!("Device: {device_info}");

        // ── Subscribe to characteristics ─────────────────────────────────────

        let mut streams = vec![];

        // Frame (0xABB1) — main sensor data stream
        if let Some(c) = find_char(&chars, FRAME_CHARACTERISTIC) {
            streams.push(c.notifications().await?);
            info!("Subscribed to Frame (0xABB1)");
        } else {
            warn!("Frame characteristic (0xABB1) not found");
        }

        // ADC / Battery (0xABB4)
        if let Some(c) = find_char(&chars, ADC_CHARACTERISTIC) {
            streams.push(c.notifications().await?);
            info!("Subscribed to ADC (0xABB4)");
        }

        // Calibration (0xABB6)
        if let Some(c) = find_char(&chars, CALIBRATION_CHARACTERISTIC) {
            streams.push(c.notifications().await?);
            info!("Subscribed to Calibration (0xABB6)");
        }

        // Sensor (0xABB2) — subscribe for register read responses
        if let Some(c) = find_char(&chars, SENSOR_CHARACTERISTIC) {
            streams.push(c.notifications().await?);
            info!("Subscribed to Sensor (0xABB2)");
        }

        // ── Event channel ────────────────────────────────────────────────────

        let (tx, rx) = mpsc::channel::<MendiEvent>(256);
        let _ = tx.send(MendiEvent::Connected(device_info)).await;

        // Diagnostics (0xABB5) — read once and send as event
        if let Some(c) = find_char(&chars, DIAGNOSTICS_CHARACTERISTIC) {
            match c.read().await {
                Ok(data) => {
                    if let Some(diag) = parse_diagnostics(&data) {
                        info!(
                            "Diagnostics: imu_ok={}, sensor_ok={}, adc={:?}",
                            diag.imu_ok,
                            diag.sensor_ok,
                            diag.adc.as_ref().map(|a| format!("{}mV", a.voltage_mv))
                        );
                        let _ = tx.send(MendiEvent::Diagnostics(diag)).await;
                    }
                }
                Err(e) => debug!("Could not read Diagnostics: {e}"),
            }
        }

        // ── Disconnect guard ──────────────────────────────────────────────
        // Both the disconnect watcher and the notification stream detect
        // disconnection — a notification stream ends
        // when its device disconnects. This flag ensures only one
        // Disconnected event reaches the consumer.
        let disconnected = Arc::new(AtomicBool::new(false));

        // ── Disconnect watcher ───────────────────────────────────────────────
        // Fires when the BLE link drops (headband powered off, out of range,
        // and so on) — often sooner than the notification streams close.
        let disconnect_tx = tx.clone();
        let disconnected_w = Arc::clone(&disconnected);
        let mut disconnects = device.disconnects();
        platform::spawn(async move {
            if disconnects.next().await.is_some() {
                info!("Disconnect watcher: device disconnected");
                if !disconnected_w.swap(true, Ordering::SeqCst) {
                    let _ = disconnect_tx.send(MendiEvent::Disconnected).await;
                }
            }
        });

        // ── Notification dispatch ────────────────────────────────────────────

        let mut notifications = Notifications::merge(streams);
        let disconnected_n = Arc::clone(&disconnected);
        platform::spawn(async move {
            let mut count: u64 = 0;
            while let Some((uuid, data)) = notifications.next().await {
                let data = &data[..];
                count += 1;

                if count <= 5 || count.is_multiple_of(1000) {
                    debug!("Notification #{count}: uuid={uuid} len={}", data.len());
                }

                if uuid == FRAME_CHARACTERISTIC {
                    match parse_frame(data) {
                        Some(frame) => {
                            if tx.try_send(MendiEvent::Frame(frame)).is_err() {
                                debug!("Frame channel full, dropping frame");
                            }
                        }
                        None => {
                            debug!("Invalid frame (len={}), skipping", data.len());
                        }
                    }
                } else if uuid == ADC_CHARACTERISTIC {
                    if let Some(battery) = parse_adc(data) {
                        let _ = tx.send(MendiEvent::Battery(battery)).await;
                    }
                } else if uuid == CALIBRATION_CHARACTERISTIC {
                    if let Some(cal) = parse_calibration(data) {
                        let _ = tx.send(MendiEvent::Calibration(cal)).await;
                    }
                } else if uuid == SENSOR_CHARACTERISTIC {
                    if let Some(sensor) = parse_sensor(data) {
                        let _ = tx.send(MendiEvent::SensorRead(sensor)).await;
                    }
                } else {
                    debug!("Unknown notification from {uuid}");
                }
            }

            info!("Notification stream ended — device disconnected.");
            if !disconnected_n.swap(true, Ordering::SeqCst) {
                let _ = tx.send(MendiEvent::Disconnected).await;
            }
        });

        let handle = MendiHandle { gatt, chars };

        Ok((rx, handle))
    }
}

// ── MendiHandle ──────────────────────────────────────────────────────────────

/// Handle to an active Mendi connection.
///
/// Provides methods to write calibration settings, read sensor registers, and
/// disconnect.
pub struct MendiHandle {
    gatt: Link,
    chars: Vec<Char>,
}

impl MendiHandle {
    fn find_char(&self, uuid: Uuid) -> Option<Char> {
        find_char(&self.chars, uuid)
    }

    /// Write a calibration message to the headband.
    ///
    /// Sets LED current offsets and auto-calibration mode.
    pub async fn write_calibration(
        &self,
        offset_left: f32,
        offset_right: f32,
        offset_pulse: f32,
        enable_auto_cal: bool,
        low_power: bool,
    ) -> Result<()> {
        let char = self
            .find_char(CALIBRATION_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("Calibration characteristic not found"))?;
        let msg = wire::Calibration {
            offset_l: offset_left,
            offset_r: offset_right,
            offset_p: offset_pulse,
            enable: enable_auto_cal,
            low_power_mode: low_power,
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        Ok(())
    }

    /// Write a sensor register.
    ///
    /// Low-level access to optical sensor registers via the Sensor characteristic (0xABB2).
    pub async fn write_sensor_register(&self, address: u32, data: u32) -> Result<()> {
        let char = self
            .find_char(SENSOR_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("Sensor characteristic not found"))?;
        let msg = wire::Sensor {
            read: false,
            address,
            data,
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        Ok(())
    }

    /// Read a sensor register.
    ///
    /// Sends a read request; the response arrives as
    /// [`MendiEvent::SensorRead`] on the event channel.
    pub async fn read_sensor_register(&self, address: u32) -> Result<()> {
        let char = self
            .find_char(SENSOR_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("Sensor characteristic not found"))?;
        let msg = wire::Sensor {
            read: true,
            address,
            data: 0,
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        Ok(())
    }

    /// Write to an IMU register.
    ///
    /// Low-level access to IMU registers via the IMU characteristic (0xABB3).
    pub async fn write_imu_register(&self, address: u32, data: &[u8]) -> Result<()> {
        let char = self
            .find_char(IMU_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("IMU characteristic not found"))?;
        let msg = wire::Imu {
            read: 0,
            address,
            data: data.to_vec(),
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        Ok(())
    }

    /// Read from an IMU register.
    ///
    /// Sends a read request only. The response is a notification on the IMU
    /// characteristic (0xABB3), which the client does not subscribe to and
    /// has no event for, so it is not delivered.
    pub async fn read_imu_register(&self, address: u32, num_bytes: u32) -> Result<()> {
        let char = self
            .find_char(IMU_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("IMU characteristic not found"))?;
        let msg = wire::Imu {
            read: num_bytes,
            address,
            data: vec![],
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        Ok(())
    }

    /// Enable the optical sensor by writing a Sensor message with `read=true`.
    ///
    /// This mirrors the Mendi app's `makeSensorPayload(true)` /
    /// `listenForSensorUpdates` flow. Must be called to start receiving
    /// Frame notifications on some firmware versions.
    pub async fn enable_sensor(&self) -> Result<()> {
        let char = self
            .find_char(SENSOR_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("Sensor characteristic not found"))?;
        let msg = wire::Sensor {
            read: true,
            address: 0,
            data: 0,
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        info!("Sensor enabled");
        Ok(())
    }

    /// Disable the optical sensor by writing a Sensor message with `read=false`.
    ///
    /// This mirrors the Mendi app's `makeSensorPayload(false)` /
    /// `cancelSensorUpdates` flow.
    pub async fn disable_sensor(&self) -> Result<()> {
        let char = self
            .find_char(SENSOR_CHARACTERISTIC)
            .ok_or_else(|| anyhow!("Sensor characteristic not found"))?;
        let msg = wire::Sensor {
            read: false,
            address: 0,
            data: 0,
        };
        let payload = msg.encode_to_vec();
        char.write(&payload).await?;
        info!("Sensor disabled");
        Ok(())
    }

    /// Check if the headband is still connected.
    pub async fn is_connected(&self) -> bool {
        self.gatt.connected()
    }

    /// Disconnect from the headband.
    pub async fn disconnect(&self) -> Result<()> {
        self.gatt.disconnect();
        Ok(())
    }
}
