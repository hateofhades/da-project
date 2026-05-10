use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{Duration, Instant};

use crate::{
    buffer::CausalityBuffer,
    clock::VectorClock,
    lamport::LamportClock,
    message::{Message, MAX_PEERS},
    network::NetControl,
    ui::NetEvent,
};

struct App {
    vc: VectorClock,
    lamport: LamportClock,
    buffer: CausalityBuffer,
    slot_names: HashMap<usize, String>,
    vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
}

impl App {
    fn new(our_slot: usize, vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>) -> Self {
        App {
            vc: VectorClock::new(our_slot),
            lamport: LamportClock::new(),
            buffer: CausalityBuffer::new(),
            slot_names: HashMap::new(),
            vc_state,
        }
    }

    fn sync_vc(&self) {
        if let Ok(mut s) = self.vc_state.lock() {
            *s = self.vc.slots;
        }
    }
}

fn format_vc(vc: &[u64; MAX_PEERS]) -> String {
    let parts: Vec<String> = vc.iter().map(|v| v.to_string()).collect();
    format!("[{}]", parts.join(", "))
}

enum Cmd {
    Sleep(u64),
    Delay(u16, u64),
    Send(String),
    WaitPeers(usize),
    Quit,
}

fn parse_script(path: &str) -> anyhow::Result<Vec<Cmd>> {
    let text = std::fs::read_to_string(path)?;
    let mut cmds = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let (keyword, rest) = match line.split_once(' ') {
            Some((k, r)) => (k, r.trim()),
            None => (line, ""),
        };
        match keyword {
            "sleep" => cmds.push(Cmd::Sleep(rest.parse()?)),
            "delay" => {
                let (port_s, ms_s) = rest.split_once(' ').unwrap_or((rest, "0"));
                cmds.push(Cmd::Delay(port_s.trim().parse()?, ms_s.trim().parse()?));
            }
            "send" => cmds.push(Cmd::Send(rest.to_string())),
            "wait_peers" => cmds.push(Cmd::WaitPeers(rest.parse()?)),
            "quit" => cmds.push(Cmd::Quit),
            other => eprintln!("WARN: unknown script command '{}'", other),
        }
    }
    Ok(cmds)
}

fn on_event(app: &mut App, event: NetEvent) {
    match event {
        NetEvent::PeerJoined { name, slot, vc, listen_port } => {
            app.slot_names.insert(slot, name.clone());
            app.vc.merge(&vc);
            app.sync_vc();
            println!("JOINED name={} slot={} port={}", name, slot, listen_port);
        }
        NetEvent::PeerLeft(name) => {
            println!("LEFT name={}", name);
        }
        NetEvent::IncomingMessage(msg) => on_message(app, msg),
        NetEvent::LogLine(_) => {}
    }
}

fn on_message(app: &mut App, msg: Message) {
    let sender_slot = msg.sender_id;
    let sender_name = msg.sender_name.clone();
    let msg_lamport = msg.lamport_clock;
    app.slot_names.insert(sender_slot, sender_name.clone());

    if app.vc.can_deliver(&msg.vector_clock, sender_slot) {
        app.vc.merge(&msg.vector_clock);
        app.lamport.update(msg_lamport);
        app.sync_vc();
        println!(
            "DELIVERED name={} content={:?} vc={} lamport={}",
            sender_name,
            msg.content,
            format_vc(&msg.vector_clock),
            msg_lamport,
        );
        flush_buffer(app);
    } else {
        let blocking = app.vc.blocking_slot(&msg.vector_clock, sender_slot);
        let blocking_name = app
            .slot_names
            .get(&blocking)
            .cloned()
            .unwrap_or_else(|| format!("slot_{}", blocking));

        // Lamport analysis: what would a Lamport-only system conclude?
        // A Lamport buffer can detect that something is missing when msg_lamport > local+1,
        // but it cannot identify which specific peer/message is the missing dependency.
        let local_l = app.lamport.value();
        let lamport_verdict = if msg_lamport > local_l + 1 {
            format!(
                "detects gap (msg={} > local+1={}) but cannot identify missing sender",
                msg_lamport,
                local_l + 1
            )
        } else {
            format!(
                "would deliver blindly (msg={} <= local+1={}) -- VC correctly blocks on {}",
                msg_lamport,
                local_l + 1,
                blocking_name
            )
        };

        println!(
            "BUFFERED name={} content={:?} vc={} lamport={} blocking={}",
            sender_name,
            msg.content,
            format_vc(&msg.vector_clock),
            msg_lamport,
            blocking_name
        );
        println!("LAMPORT_ANALYSIS {}", lamport_verdict);
        app.buffer.push(msg);
    }
}

fn flush_buffer(app: &mut App) {
    let delivered = app.buffer.drain_deliverable(&mut app.vc);
    if !delivered.is_empty() {
        app.sync_vc();
    }
    for msg in delivered {
        app.lamport.update(msg.lamport_clock);
        println!(
            "DEBUFFERED name={} content={:?} vc={} lamport={}",
            msg.sender_name,
            msg.content,
            format_vc(&msg.vector_clock),
            msg.lamport_clock,
        );
    }
}

fn drain(app: &mut App, net_rx: &mut mpsc::Receiver<NetEvent>) {
    while let Ok(ev) = net_rx.try_recv() {
        on_event(app, ev);
    }
}

async fn sleep_drain(app: &mut App, net_rx: &mut mpsc::Receiver<NetEvent>, ms: u64) {
    let deadline = Instant::now() + Duration::from_millis(ms);
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            break;
        }
        match tokio::time::timeout(remaining.min(Duration::from_millis(20)), net_rx.recv()).await {
            Ok(Some(ev)) => on_event(app, ev),
            Ok(None) => break,
            Err(_) => {}
        }
    }
}

pub async fn run(
    local_name: &str,
    our_port: u16,
    our_slot: usize,
    vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
    mut net_rx: mpsc::Receiver<NetEvent>,
    ui_tx: mpsc::Sender<Message>,
    ctrl_tx: mpsc::Sender<NetControl>,
    script_path: &str,
) -> anyhow::Result<()> {
    let mut app = App::new(our_slot, vc_state);

    println!("STARTED port={} slot={}", our_port, our_slot);

    let cmds = parse_script(script_path)?;

    for cmd in cmds {
        drain(&mut app, &mut net_rx);
        match cmd {
            Cmd::Sleep(ms) => {
                sleep_drain(&mut app, &mut net_rx, ms).await;
            }
            Cmd::Delay(port, ms) => {
                let _ = ctrl_tx.send(NetControl::SetOutDelay { port, delay_ms: ms }).await;
                println!("DELAY port={} ms={}", port, ms);
            }
            Cmd::Send(content) => {
                let vc_snapshot = app.vc.tick();
                let l_snapshot = app.lamport.tick();
                app.sync_vc();
                let msg = Message::new_chat(local_name, our_slot, vc_snapshot, l_snapshot, &content);
                println!(
                    "SENT content={:?} vc={} lamport={}",
                    content,
                    format_vc(&vc_snapshot),
                    l_snapshot,
                );
                let _ = ui_tx.send(msg).await;
            }
            Cmd::WaitPeers(n) => {
                let deadline = Instant::now() + Duration::from_secs(30);
                while app.slot_names.len() < n {
                    if Instant::now() > deadline {
                        eprintln!("TIMEOUT waiting for {} peers (have {})", n, app.slot_names.len());
                        break;
                    }
                    match tokio::time::timeout(Duration::from_millis(50), net_rx.recv()).await {
                        Ok(Some(ev)) => on_event(&mut app, ev),
                        Ok(None) => break,
                        Err(_) => {}
                    }
                }
            }
            Cmd::Quit => {
                let leave = Message::new_leave(local_name, our_slot);
                let _ = ui_tx.send(leave).await;
                break;
            }
        }
    }

    sleep_drain(&mut app, &mut net_rx, 200).await;
    println!("DONE");
    Ok(())
}
