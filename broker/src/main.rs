use log::{error, info};
use rumqttd::{Broker, Config, ConnectionSettings, Notification, RouterConfig, ServerSettings};
use shared_memory::*;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    ptr,
    sync::atomic::{AtomicU32, Ordering},
    sync::{Arc, Mutex},
    thread,
};

pub const SHM_SIZE: usize = 4096;
pub const SHM_FLINK: &str = "../../device_data.shm";

#[repr(C)]
pub struct SHMHeader {
    pub version: AtomicU32,
    pub data_len: AtomicU32,
}
struct ShmemWrapper(Shmem);
unsafe impl Send for ShmemWrapper {}

fn build_broker_config(mqtt_port: u16) -> Config {
    let router_config = RouterConfig {
        max_connections: 100,
        max_outgoing_packet_count: 1024,
        max_segment_size: 2048,
        max_segment_count: 1024,
        custom_segment: None,
        initialized_filters: None,
        ..Default::default()
    };
    let connection_settings = ConnectionSettings {
        connection_timeout_ms: 300,
        max_payload_size: 2048,
        max_inflight_count: 1000,
        auth: None,
        external_auth: None,
        dynamic_filters: false,
    };
    let socket = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), mqtt_port);
    let server_settings = ServerSettings {
        name: "home_mqtt_broker".to_string(),
        listen: socket,
        tls: None,
        next_connection_delay_ms: 100,
        connections: connection_settings,
    };
    let mut v4_config = HashMap::new();
    v4_config.insert("v4_config".to_string(), server_settings);

    let mut config = Config::default();
    config.router = router_config;
    config.id = 100;
    config.v4 = Some(v4_config);
    config
}

fn shm_init() -> Option<ShmemWrapper> {
    let shm = match ShmemConf::new().size(SHM_SIZE).flink(SHM_FLINK).create() {
        Ok(val) => val,
        Err(ShmemError::LinkExists) => ShmemConf::new().flink(SHM_FLINK).open().unwrap(),
        Err(e) => {
            error!("Error while creating the SHM: {:?}", e);
            return None;
        }
    };
    Some(ShmemWrapper(shm))
}

fn shm_write(shm: &ShmemWrapper, data: &[u8]) {
    assert!(data.len() + std::mem::size_of::<SHMHeader>() <= SHM_SIZE);
    let base = shm.0.as_ptr();

    // Sequence lock to avoid the reader from having bad data
    // Single writter and multiple reader
    unsafe {
        let header = &*(base as *const SHMHeader);
        let data_ptr = base.add(std::mem::size_of::<SHMHeader>());

        let ver = header.version.load(Ordering::Relaxed);
        header.version.store(ver + 1, Ordering::Release);

        ptr::copy_nonoverlapping(data.as_ptr(), data_ptr, data.len());

        header.data_len.store(data.len() as u32, Ordering::Relaxed);
        header.version.store(ver + 2, Ordering::Release);
    }
}

fn main() {
    env_logger::init();
    info!("Start of program");

    let shm = Arc::new(Mutex::new(shm_init().expect("SHM init failed")));

    let mut broker = Broker::new(build_broker_config(1883));
    // Define transmit and receive channels
    let (mut link_tx, mut link_rx) = broker
        .link("shm_writer")
        .expect("Failed to create broker link");

    link_tx.subscribe("device/HT").unwrap();
    link_tx.subscribe("device/LS").unwrap();

    thread::spawn(move || {
        info!("Launching MQTT broker");
        broker.start().expect("Failed to start broker");
    });

    let shm_clone = Arc::clone(&shm);
    thread::spawn(move || {
        info!("Starting MQTT -> SHM bridge");
        loop {
            match link_rx.recv() {
                Ok(Some(Notification::Forward(forward))) => {
                    let topic = &forward.publish.topic;
                    let payload = &forward.publish.payload;

                    info!("Received on '{:?}': {} bytes", topic, payload.len());

                    let shm = shm_clone.lock().unwrap();
                    shm_write(&shm, payload);
                }
                Ok(Some(_)) => {}
                Ok(None) => {}
                Err(e) => {
                    error!("link_rx error: {:?}", e);
                    break;
                }
            }
        }
    });

    loop {
        thread::sleep(std::time::Duration::from_secs(1));
    }
}
