mod buffer;
mod clock;
mod headless;
mod lamport;
mod message;
mod network;
mod peer;
mod ui;

use clap::Parser;
use message::MAX_PEERS;
use std::sync::Arc;
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Parser, Debug)]
#[command(name = "vec-clock-chat", about = "P2P chat with Vector Clock causality detection")]
struct Cli {
    /// Display name shown in the chat UI (e.g. Ana)
    #[arg(long)]
    name: String,

    /// TCP port to listen on
    #[arg(long)]
    port: u16,

    /// Artificial receive delay in milliseconds (default: 0)
    #[arg(long, default_value_t = 0)]
    delay: u64,

    /// Maximum number of peers in the session (default: 8)
    #[arg(long, default_value_t = 8)]
    max_peers: usize,

    /// Run without TUI, printing structured events to stdout
    #[arg(long)]
    headless: bool,

    /// Script file to execute in headless mode (one command per line)
    #[arg(long)]
    script: Option<String>,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    // Deterministic slot assignment: port % MAX_PEERS.
    // With the standard test ports (9000–9003), this gives slots 0–3 with no collisions.
    let our_slot = (cli.port as usize) % MAX_PEERS;

    let uuid = Uuid::new_v4().to_string();
    let instance_name = format!("{}-{}", cli.name.to_lowercase(), &uuid[..8]);

    // Shared VC state: network reads this when crafting Join replies so late-joiners
    // can sync their clock to the current network state.
    let vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>> =
        Arc::new(std::sync::Mutex::new([0; MAX_PEERS]));

    let config = network::NetworkConfig {
        name: cli.name.clone(),
        port: cli.port,
        delay_ms: cli.delay,
        max_peers: cli.max_peers,
        instance_name,
        our_slot,
        vc_state: Arc::clone(&vc_state),
    };

    // Advertise our presence for same-machine peer discovery.
    let discovery_dir = std::path::Path::new("/tmp/vcc-peers");
    std::fs::create_dir_all(discovery_dir).ok();
    let discovery_file = discovery_dir.join(cli.port.to_string());
    std::fs::write(&discovery_file, "").ok();

    let (net_to_ui_tx, net_to_ui_rx) = mpsc::channel::<ui::NetEvent>(256);
    let (ui_to_net_tx, ui_to_net_rx) = mpsc::channel::<message::Message>(64);
    let (ctrl_tx, ctrl_rx) = mpsc::channel::<network::NetControl>(16);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;

    rt.spawn(network::run(config, net_to_ui_tx, ui_to_net_rx, ctrl_rx));

    let result = if cli.headless {
        let script = cli.script.unwrap_or_default();
        rt.block_on(headless::run(
            &cli.name,
            cli.port,
            our_slot,
            vc_state,
            net_to_ui_rx,
            ui_to_net_tx,
            ctrl_tx,
            &script,
        ))
    } else {
        let app = ui::App::new(&cli.name, cli.delay, our_slot, vc_state);
        ui::run_ui(app, net_to_ui_rx, ui_to_net_tx, ctrl_tx)
    };

    // Remove discovery file so peers stop trying to connect.
    std::fs::remove_file(&discovery_file).ok();

    // Give network tasks time to broadcast the Leave message before shutdown.
    rt.shutdown_timeout(std::time::Duration::from_millis(500));

    result?;
    Ok(())
}
