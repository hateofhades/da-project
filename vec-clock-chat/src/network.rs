use std::{
    collections::{HashMap, HashSet},
    net::IpAddr,
    sync::Arc,
    time::Duration,
};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex},
};

use crate::{
    message::{Message, MessageType, MAX_PEERS},
    ui::NetEvent,
};

const SERVICE_TYPE: &str = "_vecclock._tcp.local.";

/// Each running instance drops a zero-byte file here named after its listen port.
/// Both sides scan every second; the Join handshake marks the connection as known
/// in `connected` so the scan on the other side skips it on the next tick.
const DISCOVERY_DIR: &str = "/tmp/vcc-peers";

/// Control messages from the UI to the network layer.
pub enum NetControl {
    /// Set the outgoing send delay (ms) for messages to the peer on `port`.
    SetOutDelay { port: u16, delay_ms: u64 },
}

pub struct NetworkConfig {
    pub name: String,
    pub port: u16,
    pub delay_ms: u64,
    #[allow(dead_code)]
    pub max_peers: usize,
    pub instance_name: String,
    pub our_slot: usize,
    /// Shared with the UI thread; network reads this when crafting Join replies so that
    /// late-joining peers receive the current VC and can start from the right state.
    pub vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
}

/// Per-peer outgoing delay map.  Key = peer's TCP listen port, value = delay ms.
/// Shared between network::run (which updates it) and each writer task (which reads it).
type OutDelays = Arc<std::sync::Mutex<HashMap<u16, u64>>>;

/// The peer's TCP listen port, learned from their Join message.
/// Shared between the reader task (which sets it) and the writer task (which reads it).
type PeerListenPort = Arc<std::sync::Mutex<Option<u16>>>;

async fn write_message(
    stream: &mut (impl AsyncWriteExt + Unpin),
    msg: &Message,
) -> anyhow::Result<()> {
    let json = serde_json::to_vec(msg)?;
    let len = json.len() as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(&json).await?;
    Ok(())
}

async fn read_message(stream: &mut (impl AsyncReadExt + Unpin)) -> anyhow::Result<Message> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    let msg: Message = serde_json::from_slice(&buf)?;
    Ok(msg)
}

type PeerWriters = Arc<Mutex<HashMap<String, mpsc::Sender<Message>>>>;
type Connected = Arc<Mutex<HashSet<String>>>;

async fn broadcast(writers: &PeerWriters, msg: Message) {
    let guard = writers.lock().await;
    for tx in guard.values() {
        let _ = tx.send(msg.clone()).await;
    }
}

fn spawn_writer(
    instance: String,
    mut write_half: tokio::net::tcp::OwnedWriteHalf,
    mut rx: mpsc::Receiver<Message>,
    writers: PeerWriters,
    net_to_ui: mpsc::Sender<NetEvent>,
    peer_port: PeerListenPort,
    out_delays: OutDelays,
) {
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            // Apply per-peer outgoing delay if one is configured.
            let port_opt = *peer_port.lock().unwrap();
            if let Some(p) = port_opt {
                let delay_ms = out_delays.lock().unwrap().get(&p).copied().unwrap_or(0);
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
            }
            if let Err(e) = write_message(&mut write_half, &msg).await {
                let _ = net_to_ui
                    .send(NetEvent::LogLine(format!(
                        "[TCP] Write error to {}: {}",
                        instance, e
                    )))
                    .await;
                break;
            }
        }
        writers.lock().await.remove(&instance);
    });
}

fn spawn_reader(
    instance: String,
    mut read_half: tokio::net::tcp::OwnedReadHalf,
    delay_ms: u64,
    net_to_ui: mpsc::Sender<NetEvent>,
    writers: PeerWriters,
    connected: Connected,
    our_name: String,
    our_port: u16,
    our_slot: usize,
    reply_on_join: bool,
    vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
    peer_port: PeerListenPort,
) {
    tokio::spawn(async move {
        loop {
            match read_message(&mut read_half).await {
                Ok(msg) => {
                    if delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                    }
                    match msg.message_type {
                        MessageType::Join => {
                            // Learn and record the peer's listen port.
                            let listen_port = msg.content.parse::<u16>().unwrap_or(0);
                            *peer_port.lock().unwrap() = Some(listen_port);
                            connected
                                .lock()
                                .await
                                .insert(format!("127.0.0.1:{}", listen_port));

                            let _ = net_to_ui
                                .send(NetEvent::PeerJoined {
                                    name: msg.sender_name.clone(),
                                    slot: msg.sender_id,
                                    vc: msg.vector_clock,
                                    listen_port,
                                })
                                .await;
                            let _ = net_to_ui
                                .send(NetEvent::LogLine(format!(
                                    "[JOIN] {} (slot {}, port {})",
                                    msg.sender_name, msg.sender_id, listen_port
                                )))
                                .await;
                            if reply_on_join {
                                let current_vc = *vc_state.lock().unwrap();
                                let mut reply = Message::new_join(&our_name, our_slot, our_port);
                                reply.vector_clock = current_vc;
                                let guard = writers.lock().await;
                                if let Some(tx) = guard.get(&instance) {
                                    let _ = tx.send(reply).await;
                                }
                            }
                        }
                        MessageType::Chat => {
                            let _ = net_to_ui
                                .send(NetEvent::IncomingMessage(msg))
                                .await;
                        }
                        MessageType::Leave => {
                            let _ = net_to_ui
                                .send(NetEvent::PeerLeft(msg.sender_name.clone()))
                                .await;
                            let _ = net_to_ui
                                .send(NetEvent::LogLine(format!(
                                    "[LEAVE] {}",
                                    msg.sender_name
                                )))
                                .await;
                            break;
                        }
                    }
                }
                Err(e) => {
                    let _ = net_to_ui
                        .send(NetEvent::LogLine(format!(
                            "[TCP] Lost connection to {} ({})",
                            instance, e
                        )))
                        .await;
                    break;
                }
            }
        }
        writers.lock().await.remove(&instance);
    });
}

async fn register_connection(
    stream: TcpStream,
    instance: String,
    writers: PeerWriters,
    connected: Connected,
    net_to_ui: mpsc::Sender<NetEvent>,
    delay_ms: u64,
    our_name: String,
    our_port: u16,
    our_slot: usize,
    send_join_immediately: bool,
    vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
    known_peer_port: Option<u16>,
    out_delays: OutDelays,
) {
    // known_peer_port is Some for outgoing connections (we know who we dialed);
    // None for incoming connections (learned from the Join message).
    let peer_port: PeerListenPort = Arc::new(std::sync::Mutex::new(known_peer_port));

    let (read_half, write_half) = stream.into_split();
    let (peer_tx, peer_rx) = mpsc::channel::<Message>(64);

    writers.lock().await.insert(instance.clone(), peer_tx.clone());

    spawn_writer(
        instance.clone(),
        write_half,
        peer_rx,
        writers.clone(),
        net_to_ui.clone(),
        peer_port.clone(),
        out_delays,
    );

    if send_join_immediately {
        let current_vc = *vc_state.lock().unwrap();
        let mut join_msg = Message::new_join(&our_name, our_slot, our_port);
        join_msg.vector_clock = current_vc;
        let _ = peer_tx.send(join_msg).await;
    }

    spawn_reader(
        instance,
        read_half,
        delay_ms,
        net_to_ui,
        writers,
        connected,
        our_name,
        our_port,
        our_slot,
        !send_join_immediately,
        vc_state,
        peer_port,
    );
}

pub async fn run(
    config: NetworkConfig,
    net_to_ui: mpsc::Sender<NetEvent>,
    mut ui_to_net: mpsc::Receiver<Message>,
    mut ctrl_rx: mpsc::Receiver<NetControl>,
) {
    let writers: PeerWriters = Arc::new(Mutex::new(HashMap::new()));
    let connected: Connected = Arc::new(Mutex::new(HashSet::new()));
    let out_delays: OutDelays = Arc::new(std::sync::Mutex::new(HashMap::new()));

    let listener = match TcpListener::bind(format!("0.0.0.0:{}", config.port)).await {
        Ok(l) => l,
        Err(e) => {
            let _ = net_to_ui
                .send(NetEvent::LogLine(format!(
                    "[TCP] Bind error on port {}: {}",
                    config.port, e
                )))
                .await;
            return;
        }
    };
    let _ = net_to_ui
        .send(NetEvent::LogLine(format!(
            "[TCP] Listening on port {} (slot {})",
            config.port, config.our_slot
        )))
        .await;

    let mdns = match ServiceDaemon::new() {
        Ok(d) => d,
        Err(e) => {
            let _ = net_to_ui
                .send(NetEvent::LogLine(format!("[mDNS] Daemon error: {}", e)))
                .await;
            return;
        }
    };

    let local_ip = local_ip_address().unwrap_or(IpAddr::from([127, 0, 0, 1]));
    let hostname = format!("{}.local.", config.instance_name);

    let service_info = match ServiceInfo::new(
        SERVICE_TYPE,
        &config.instance_name,
        &hostname,
        local_ip.to_string().as_str(),
        config.port,
        None,
    ) {
        Ok(s) => s,
        Err(e) => {
            let _ = net_to_ui
                .send(NetEvent::LogLine(format!(
                    "[mDNS] ServiceInfo error: {}",
                    e
                )))
                .await;
            return;
        }
    };

    if let Err(e) = mdns.register(service_info) {
        let _ = net_to_ui
            .send(NetEvent::LogLine(format!("[mDNS] Register error: {}", e)))
            .await;
        return;
    }
    let _ = net_to_ui
        .send(NetEvent::LogLine(format!(
            "[mDNS] Registered: {}",
            config.instance_name
        )))
        .await;

    let browser = match mdns.browse(SERVICE_TYPE) {
        Ok(r) => r,
        Err(e) => {
            let _ = net_to_ui
                .send(NetEvent::LogLine(format!("[mDNS] Browse error: {}", e)))
                .await;
            return;
        }
    };

    let (mdns_tx, mut mdns_rx) = mpsc::channel::<ServiceEvent>(64);
    std::thread::spawn(move || {
        while let Ok(event) = browser.recv() {
            if mdns_tx.blocking_send(event).is_err() {
                break;
            }
        }
    });

    let our_instance = config.instance_name.clone();
    let our_name = config.name.clone();
    let our_port = config.port;
    let our_slot = config.our_slot;
    let delay_ms = config.delay_ms;
    let vc_state = config.vc_state;

    let mut disc_tick = tokio::time::interval(Duration::from_secs(1));

    loop {
        tokio::select! {
            Ok((stream, addr)) = listener.accept() => {
                let instance = format!("incoming-{}", addr);
                let _ = net_to_ui
                    .send(NetEvent::LogLine(format!("[TCP] Accepted from {}", addr)))
                    .await;
                register_connection(
                    stream, instance, writers.clone(), connected.clone(),
                    net_to_ui.clone(), delay_ms,
                    our_name.clone(), our_port, our_slot,
                    false, Arc::clone(&vc_state),
                    None, out_delays.clone(),
                ).await;
            }

            Some(event) = mdns_rx.recv() => {
                match event {
                    ServiceEvent::ServiceResolved(info) => {
                        let instance = info.get_fullname().to_string();
                        if instance.starts_with(&our_instance) {
                            continue;
                        }
                        let peer_port_num = info.get_port();
                        // Port tie-break: only the lower-numbered port initiates.
                        // The peer with the higher port accepts the incoming connection.
                        if our_port > peer_port_num {
                            continue;
                        }
                        // Use the canonical 127.0.0.1:<port> key shared with file discovery.
                        let addr = format!("127.0.0.1:{}", peer_port_num);
                        if connected.lock().await.contains(&addr) {
                            continue;
                        }
                        let _ = net_to_ui
                            .send(NetEvent::LogLine(format!(
                                "[mDNS] Connecting to {} @ {}",
                                instance, addr
                            )))
                            .await;
                        match TcpStream::connect(&addr).await {
                            Ok(stream) => {
                                connected.lock().await.insert(addr.clone());
                                register_connection(
                                    stream, addr, writers.clone(), connected.clone(),
                                    net_to_ui.clone(), delay_ms,
                                    our_name.clone(), our_port, our_slot,
                                    true, Arc::clone(&vc_state),
                                    Some(peer_port_num), out_delays.clone(),
                                ).await;
                            }
                            Err(e) => {
                                let _ = net_to_ui
                                    .send(NetEvent::LogLine(format!(
                                        "[TCP] Connect failed to {}: {}",
                                        addr, e
                                    )))
                                    .await;
                            }
                        }
                    }
                    ServiceEvent::ServiceRemoved(_, instance) => {
                        let _ = net_to_ui
                            .send(NetEvent::LogLine(format!(
                                "[mDNS] Removed: {}",
                                instance
                            )))
                            .await;
                    }
                    _ => {}
                }
            }

            Some(msg) = ui_to_net.recv() => {
                broadcast(&writers, msg).await;
            }

            Some(cmd) = ctrl_rx.recv() => {
                match cmd {
                    NetControl::SetOutDelay { port, delay_ms: d } => {
                        out_delays.lock().unwrap().insert(port, d);
                    }
                }
            }

            _ = disc_tick.tick() => {
                if let Ok(entries) = std::fs::read_dir(DISCOVERY_DIR) {
                    for entry in entries.flatten() {
                        let name = entry.file_name();
                        let port_str = name.to_string_lossy();
                        let peer_port = match port_str.parse::<u16>() {
                            Ok(p) => p,
                            Err(_) => continue,
                        };
                        if peer_port == our_port {
                            continue;
                        }
                        // Port tie-break: only the lower-numbered port initiates.
                        if peer_port < our_port {
                            continue;
                        }
                        let addr = format!("127.0.0.1:{}", peer_port);
                        if connected.lock().await.contains(&addr) {
                            continue;
                        }
                        let _ = net_to_ui
                            .send(NetEvent::LogLine(format!("[DISC] Connecting to {}", addr)))
                            .await;
                        match TcpStream::connect(&addr).await {
                            Ok(stream) => {
                                connected.lock().await.insert(addr.clone());
                                register_connection(
                                    stream, addr, writers.clone(), connected.clone(),
                                    net_to_ui.clone(), delay_ms,
                                    our_name.clone(), our_port, our_slot,
                                    true, Arc::clone(&vc_state),
                                    Some(peer_port), out_delays.clone(),
                                ).await;
                            }
                            Err(_) => {
                                let _ = std::fs::remove_file(entry.path());
                            }
                        }
                    }
                }
            }
        }
    }
}

fn local_ip_address() -> Option<IpAddr> {
    let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok()?;
    socket.connect("8.8.8.8:80").ok()?;
    let addr = socket.local_addr().ok()?;
    Some(addr.ip())
}
