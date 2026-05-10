use std::collections::HashMap;
use std::sync::Arc;

use crossterm::{
    event::{self, Event, KeyCode, KeyModifiers},
    execute,
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph, Wrap},
    Terminal,
};
use std::io;
use tokio::sync::mpsc;

use crate::{
    buffer::CausalityBuffer,
    clock::VectorClock,
    lamport::LamportClock,
    message::{Message, MAX_PEERS},
    network::NetControl,
};

pub enum NetEvent {
    /// Carries the joining peer's current VC and listen port.
    PeerJoined { name: String, slot: usize, vc: [u64; MAX_PEERS], listen_port: u16 },
    PeerLeft(String),
    IncomingMessage(Message),
    LogLine(String),
}

pub struct ChatEntry {
    pub text: String,
    pub buffered: bool,
    pub msg_id: String,
}

pub struct App {
    pub chat: Vec<ChatEntry>,
    pub logs: Vec<String>,
    pub vc: VectorClock,
    pub lamport: LamportClock,
    pub buffer: CausalityBuffer,
    /// slot → display name
    pub slot_names: HashMap<usize, String>,
    /// slot → peer's listen port (learned from Join)
    pub slot_ports: HashMap<usize, u16>,
    /// peer listen port → configured outgoing delay (ms)
    pub out_delays: HashMap<u16, u64>,
    pub input: String,
    pub local_name: String,
    pub delay_ms: u64,
    pub chat_scroll: usize,
    pub log_scroll: usize,
    pub vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
}

impl App {
    pub fn new(
        local_name: &str,
        delay_ms: u64,
        our_slot: usize,
        vc_state: Arc<std::sync::Mutex<[u64; MAX_PEERS]>>,
    ) -> Self {
        App {
            chat: Vec::new(),
            logs: Vec::new(),
            vc: VectorClock::new(our_slot),
            lamport: LamportClock::new(),
            buffer: CausalityBuffer::new(),
            slot_names: HashMap::new(),
            slot_ports: HashMap::new(),
            out_delays: HashMap::new(),
            input: String::new(),
            local_name: local_name.to_string(),
            delay_ms,
            chat_scroll: 0,
            log_scroll: 0,
            vc_state,
        }
    }

    fn sync_vc(&self) {
        if let Ok(mut s) = self.vc_state.lock() {
            *s = self.vc.slots;
        }
    }

    fn push_chat(&mut self, text: String, buffered: bool, msg_id: String) {
        self.chat.push(ChatEntry { text, buffered, msg_id });
        self.chat_scroll = self.chat.len().saturating_sub(1);
    }

    fn push_log(&mut self, line: String) {
        self.logs.push(line);
        self.log_scroll = self.logs.len().saturating_sub(1);
    }

    pub fn handle_incoming(&mut self, msg: Message) {
        let sender_slot = msg.sender_id;
        let sender_name = msg.sender_name.clone();
        self.slot_names.insert(sender_slot, sender_name.clone());

        if self.vc.can_deliver(&msg.vector_clock, sender_slot) {
            self.vc.merge(&msg.vector_clock);
            self.lamport.update(msg.lamport_clock);
            self.sync_vc();
            let text = format!("{}: {}", sender_name, msg.content);
            self.push_chat(text, false, msg.id.clone());
            self.push_log(format!(
                "[DELIVERED] {} vc={} L={}",
                sender_name,
                format_vc(&msg.vector_clock),
                msg.lamport_clock,
            ));
            self.drain_buffer();
        } else {
            let blocking = self.vc.blocking_slot(&msg.vector_clock, sender_slot);
            let recv_str = format_vc(&msg.vector_clock);
            let local_str = self.vc.to_string();
            let blocking_name = self
                .slot_names
                .get(&blocking)
                .cloned()
                .unwrap_or_else(|| format!("slot_{}", blocking));
            self.push_log(format!(
                "[VIOLATION] from {}  recv={}  local={}  blocking={}  L={}",
                sender_name, recv_str, local_str, blocking_name, msg.lamport_clock,
            ));
            let text = format!("{}: {}", sender_name, msg.content);
            self.push_chat(text, true, msg.id.clone());
            self.buffer.push(msg);
        }
    }

    fn drain_buffer(&mut self) {
        let delivered = self.buffer.drain_deliverable(&mut self.vc);
        if !delivered.is_empty() {
            self.sync_vc();
        }
        for msg in delivered {
            self.lamport.update(msg.lamport_clock);
            // Remove the [buffered] placeholder from its out-of-order position…
            self.chat.retain(|e| e.msg_id != msg.id);
            // …and re-append in causal delivery order.
            let text = format!("{}: {}", msg.sender_name, msg.content);
            self.push_chat(text, false, msg.id.clone());
            self.push_log(format!(
                "[DELIVERED from buffer] {} vc={} L={}",
                msg.sender_name,
                format_vc(&msg.vector_clock),
                msg.lamport_clock,
            ));
        }
    }
}

fn format_vc(vc: &[u64; 8]) -> String {
    let parts: Vec<String> = vc.iter().map(|v| v.to_string()).collect();
    format!("[{}]", parts.join(", "))
}

pub fn run_ui(
    mut app: App,
    mut net_rx: mpsc::Receiver<NetEvent>,
    ui_tx: mpsc::Sender<Message>,
    ctrl_tx: mpsc::Sender<NetControl>,
) -> anyhow::Result<()> {
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let result = run_loop(&mut terminal, &mut app, &mut net_rx, &ui_tx, &ctrl_tx);

    disable_raw_mode()?;
    execute!(terminal.backend_mut(), LeaveAlternateScreen)?;
    terminal.show_cursor()?;
    result
}

fn run_loop(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    app: &mut App,
    net_rx: &mut mpsc::Receiver<NetEvent>,
    ui_tx: &mpsc::Sender<Message>,
    ctrl_tx: &mpsc::Sender<NetControl>,
) -> anyhow::Result<()> {
    loop {
        terminal.draw(|f| render(f, app))?;

        while let Ok(event) = net_rx.try_recv() {
            match event {
                NetEvent::PeerJoined { name, slot, vc, listen_port } => {
                    app.slot_names.insert(slot, name.clone());
                    app.slot_ports.insert(slot, listen_port);
                    app.vc.merge(&vc);
                    app.sync_vc();
                    app.push_chat(
                        format!("* {} joined (slot {}, port {})", name, slot, listen_port),
                        false,
                        String::new(),
                    );
                    app.drain_buffer();
                }
                NetEvent::PeerLeft(name) => {
                    app.push_chat(format!("* {} left", name), false, String::new());
                }
                NetEvent::IncomingMessage(msg) => {
                    app.handle_incoming(msg);
                }
                NetEvent::LogLine(line) => {
                    app.push_log(line);
                }
            }
        }

        if event::poll(std::time::Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                match key.code {
                    KeyCode::Char('c') if key.modifiers.contains(KeyModifiers::CONTROL) => {
                        let leave = Message::new_leave(&app.local_name, app.vc.our_slot());
                        let _ = ui_tx.blocking_send(leave);
                        break;
                    }
                    KeyCode::Char(c) => {
                        app.input.push(c);
                    }
                    KeyCode::Backspace => {
                        app.input.pop();
                    }
                    KeyCode::Enter => {
                        let content = app.input.trim().to_string();
                        if content.starts_with("/delay ") {
                            let args: Vec<&str> = content[7..].split_whitespace().collect();
                            if args.len() >= 2 {
                                match (args[0].parse::<u16>(), args[1].parse::<u64>()) {
                                    (Ok(port), Ok(ms)) => {
                                        app.out_delays.insert(port, ms);
                                        let _ = ctrl_tx.blocking_send(
                                            NetControl::SetOutDelay { port, delay_ms: ms },
                                        );
                                        app.push_log(format!(
                                            "[DELAY] outgoing to port {} → {}ms",
                                            port, ms
                                        ));
                                    }
                                    _ => {
                                        app.push_log(
                                            "[DELAY] usage: /delay <port> <ms>".to_string(),
                                        );
                                    }
                                }
                            } else {
                                app.push_log(
                                    "[DELAY] usage: /delay <port> <ms>".to_string(),
                                );
                            }
                        } else if !content.is_empty() {
                            let vc_snapshot = app.vc.tick();
                            let l_snapshot = app.lamport.tick();
                            app.sync_vc();
                            let msg = Message::new_chat(
                                &app.local_name,
                                app.vc.our_slot(),
                                vc_snapshot,
                                l_snapshot,
                                &content,
                            );
                            app.push_chat(
                                format!("{}: {}", app.local_name, content),
                                false,
                                msg.id.clone(),
                            );
                            app.push_log(format!(
                                "[SENT] vc={} L={}",
                                format_vc(&vc_snapshot),
                                l_snapshot,
                            ));
                            let _ = ui_tx.blocking_send(msg);
                        }
                        app.input.clear();
                    }
                    KeyCode::Up => {
                        app.chat_scroll = app.chat_scroll.saturating_sub(1);
                    }
                    KeyCode::Down => {
                        app.chat_scroll = app.chat_scroll
                            .saturating_add(1)
                            .min(app.chat.len().saturating_sub(1));
                    }
                    KeyCode::PageUp => {
                        app.log_scroll = app.log_scroll.saturating_sub(5);
                    }
                    KeyCode::PageDown => {
                        app.log_scroll = app.log_scroll
                            .saturating_add(5)
                            .min(app.logs.len().saturating_sub(1));
                    }
                    _ => {}
                }
            }
        }
    }
    Ok(())
}

fn render(f: &mut ratatui::Frame, app: &App) {
    let size = f.area();

    let outer = Layout::default()
        .direction(Direction::Vertical)
        .constraints([Constraint::Min(3), Constraint::Length(3)])
        .split(size);

    let top = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([Constraint::Percentage(55), Constraint::Percentage(45)])
        .split(outer[0]);

    // --- Chat pane ---
    let chat_items: Vec<ListItem> = app.chat.iter().map(|entry| {
        if entry.buffered {
            ListItem::new(Line::from(vec![
                Span::styled(
                    "[buffered] ",
                    Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD),
                ),
                Span::styled(entry.text.as_str(), Style::default().fg(Color::Yellow)),
            ]))
        } else if entry.text.starts_with('*') {
            ListItem::new(Line::from(Span::styled(
                entry.text.as_str(),
                Style::default().fg(Color::DarkGray),
            )))
        } else {
            ListItem::new(Line::from(Span::raw(entry.text.as_str())))
        }
    }).collect();

    let buffered_count = app.buffer.pending_count();
    let chat_title = if buffered_count > 0 {
        format!(" Chat — {} [{} buffered] ", app.local_name, buffered_count)
    } else {
        format!(" Chat — {} ", app.local_name)
    };

    let visible_height = top[0].height.saturating_sub(2) as usize;
    let total = chat_items.len();
    let scroll_offset = if total > visible_height {
        app.chat_scroll.min(total - visible_height)
    } else {
        0
    };
    let visible_items: Vec<ListItem> = chat_items
        .into_iter()
        .skip(scroll_offset)
        .take(visible_height)
        .collect();

    let chat_block = Block::default().title(chat_title.as_str()).borders(Borders::ALL);
    let chat_list = List::new(visible_items).block(chat_block);
    f.render_widget(chat_list, top[0]);

    // --- Clock & Logs pane ---
    let delay_label = if app.delay_ms > 0 {
        format!("  recv-delay={}ms", app.delay_ms)
    } else {
        String::new()
    };

    let mut right_lines: Vec<Line> = Vec::new();

    right_lines.push(Line::from(Span::styled(
        format!("VC: {}  Lamport: {}", app.vc, app.lamport.value()),
        Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
    )));

    let our_slot = app.vc.our_slot();
    right_lines.push(Line::from(Span::styled(
        format!(
            "  slot {} = {} (you)  val={}",
            our_slot, app.local_name, app.vc.slots[our_slot]
        ),
        Style::default().fg(Color::Green),
    )));

    let mut slot_keys: Vec<usize> = app
        .slot_names
        .keys()
        .cloned()
        .filter(|&s| s != our_slot)
        .collect();
    slot_keys.sort();
    for slot in slot_keys {
        let name = &app.slot_names[&slot];
        let port = app.slot_ports.get(&slot).copied().unwrap_or(0);
        let out_delay = port
            .checked_sub(0) // keep as u16
            .and_then(|p| app.out_delays.get(&p))
            .copied()
            .unwrap_or(0);
        let delay_tag = if out_delay > 0 {
            format!("  [→{}ms]", out_delay)
        } else {
            String::new()
        };
        right_lines.push(Line::from(Span::raw(format!(
            "  slot {} = {}  val={}  port={}{}",
            slot, name, app.vc.slots[slot], port, delay_tag
        ))));
    }

    right_lines.push(Line::from(Span::styled(
        "─".repeat(top[1].width.saturating_sub(2) as usize),
        Style::default().fg(Color::DarkGray),
    )));

    let log_visible = top[1].height.saturating_sub(right_lines.len() as u16 + 2) as usize;
    let log_count = app.logs.len();
    let log_offset = if log_count > log_visible {
        app.log_scroll.min(log_count - log_visible)
    } else {
        0
    };
    for line in app.logs.iter().skip(log_offset).take(log_visible) {
        let style = if line.starts_with("[VIOLATION]") {
            Style::default().fg(Color::Red)
        } else if line.starts_with("[DELIVERED from buffer]") {
            Style::default().fg(Color::Green)
        } else if line.starts_with("[DELIVERED]") {
            Style::default().fg(Color::White)
        } else if line.starts_with("[SENT]") {
            Style::default().fg(Color::Blue)
        } else if line.starts_with("[DELAY]") {
            Style::default().fg(Color::Magenta)
        } else {
            Style::default().fg(Color::DarkGray)
        };
        right_lines.push(Line::from(Span::styled(line.as_str(), style)));
    }

    let right_title = format!(" Clock & Logs{} ", delay_label);
    let right_block = Block::default().title(right_title.as_str()).borders(Borders::ALL);
    let right_para = Paragraph::new(right_lines)
        .block(right_block)
        .wrap(Wrap { trim: false });
    f.render_widget(right_para, top[1]);

    // --- Input bar ---
    let input_block = Block::default()
        .title(
            " Input (Enter=send  /delay <port> <ms>  ↑↓=chat  PgUp/PgDn=logs  Ctrl+C=quit) ",
        )
        .borders(Borders::ALL);
    let input_para = Paragraph::new(format!("> {}", app.input)).block(input_block);
    f.render_widget(input_para, outer[1]);
}
