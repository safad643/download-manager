use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyModifiers};
use crossterm::terminal::{disable_raw_mode, enable_raw_mode};
use crossterm::{execute, terminal};
use parking_lot::Mutex;
use reqwest::Url;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, Borders, Paragraph, Row, Table};
use ratatui::{Frame, Terminal};

use crate::download::{
    active_downloads, spawn_download_task, total_bandwidth, DownloadCommand, DownloadStatus,
    DownloadHandle,
};
use crate::state::{AppState, DownloadEntry};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InputMode {
    Normal,
    AddUrl,
}

pub async fn run_tui(initial_state: AppState) -> Result<()> {
    let shared_state = Arc::new(Mutex::new(initial_state));
    let client = reqwest::Client::new();

    // Map of id -> handle
    let mut handles: Vec<DownloadHandle> = Vec::new();

    // Setup terminal
    enable_raw_mode()?;
    let mut stdout = io::stdout();
    execute!(stdout, terminal::EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    let mut selected = 0usize;
    let mut show_history = false;
    let mut last_persist = Instant::now();

    let mut input_mode = InputMode::Normal;
    let mut input_url = String::new();
    let mut status_message = String::new();

    let tick_rate = Duration::from_millis(500);

    let res = loop {
        let now = Instant::now();

        // Auto-spawn downloads up to concurrent limit
        {
            let mut state = shared_state.lock();
            let active = active_downloads(&state);
            let mut to_spawn: Vec<u64> = Vec::new();

            if active < state.concurrent_limit {
                let available = state.concurrent_limit - active;
                for d in state.downloads.iter_mut() {
                    if matches!(d.status, DownloadStatus::Queued | DownloadStatus::Paused) {
                        if to_spawn.len() >= available {
                            break;
                        }
                        // Only queued auto-start; paused must be explicitly resumed
                        if matches!(d.status, DownloadStatus::Queued) {
                            // Don't start if there's already a running task for this id
                            let already_running =
                                handles.iter().any(|h| h.id == d.id && !h.join_handle.is_finished());
                            if !already_running {
                                d.status = DownloadStatus::Downloading;
                                to_spawn.push(d.id);
                            }
                        }
                    }
                }
            }

            drop(state);

            for id in to_spawn {
                // Extra guard against duplicates: only spawn if no existing handle for this id
                if !handles
                    .iter()
                    .any(|h| h.id == id && !h.join_handle.is_finished())
                {
                    let handle = spawn_download_task(id, client.clone(), shared_state.clone());
                    handles.push(handle);
                }
            }
        }

        // Clean finished handles
        handles.retain(|h| !h.join_handle.is_finished());

        // Persist state periodically
        if now.duration_since(last_persist) >= Duration::from_secs(2) {
            let snapshot = shared_state.lock().clone();
            snapshot.save_to_disk().await.ok();
            last_persist = now;
        }

        // Snapshot state for drawing
        let state_snapshot = shared_state.lock().clone();

        // Derive an error message for the selected item, if any
        let mut selected_error = String::new();
        if !show_history {
            if let Some(entry) = state_snapshot.downloads.get(selected) {
                if let Some(err) = &entry.last_error {
                    selected_error = err.clone();
                }
            }
        }

        // Draw UI
        let input_mode_snapshot = input_mode;
        let input_url_snapshot = input_url.clone();
        let status_snapshot = status_message.clone();
        let error_snapshot = selected_error;

        terminal.draw(|f| {
            draw_ui(
                f,
                &state_snapshot,
                selected,
                show_history,
                input_mode_snapshot,
                &input_url_snapshot,
                &status_snapshot,
                &error_snapshot,
            );
        })?;

        // Input handling
        if crossterm::event::poll(tick_rate)? {
            if let Event::Key(key) = event::read()? {
                match input_mode {
                    InputMode::Normal => {
                        match key.code {
                            KeyCode::Char('q') => break Ok(()),
                            KeyCode::Down | KeyCode::Char('j') => {
                                let len = if show_history {
                                    state_snapshot.history.len()
                                } else {
                                    state_snapshot.downloads.len()
                                };
                                if len > 0 {
                                    selected = (selected + 1).min(len - 1);
                                }
                            }
                            KeyCode::Up | KeyCode::Char('k') => {
                                if selected > 0 {
                                    selected -= 1;
                                }
                            }
                            KeyCode::Char('h') => {
                                show_history = !show_history;
                                selected = 0;
                            }
                            KeyCode::Char('a') => {
                                input_mode = InputMode::AddUrl;
                                input_url.clear();
                                status_message =
                                    "Enter URL, then press Enter (file goes to current dir)"
                                        .to_string();
                            }
                            KeyCode::Char(' ') => {
                                // Pause / resume
                                if !show_history {
                                    if let Some(entry) =
                                        state_snapshot.downloads.get(selected)
                                    {
                                        if let Some(handle) =
                                            handles.iter().find(|h| h.id == entry.id)
                                        {
                                            let _ = handle.cmd_tx.send(match entry.status {
                                                DownloadStatus::Downloading => {
                                                    DownloadCommand::Pause
                                                }
                                                DownloadStatus::Paused
                                                | DownloadStatus::Queued => {
                                                    DownloadCommand::Resume
                                                }
                                                _ => DownloadCommand::Pause,
                                            });
                                        } else if matches!(entry.status, DownloadStatus::Paused)
                                            && !handles.iter().any(|h| h.id == entry.id)
                                        {
                                            // Spawn new handle for paused item (resume)
                                            let handle = spawn_download_task(
                                                entry.id,
                                                client.clone(),
                                                shared_state.clone(),
                                            );
                                            handles.push(handle);
                                        }
                                    }
                                }
                            }
                            KeyCode::Char('c') => {
                                // Cancel
                                if !show_history {
                                    if let Some(entry) =
                                        state_snapshot.downloads.get(selected)
                                    {
                                        if let Some(handle) =
                                            handles.iter().find(|h| h.id == entry.id)
                                        {
                                            let _ = handle.cmd_tx.send(DownloadCommand::Cancel);
                                        }
                                        let mut state = shared_state.lock();
                                        if let Some(e) =
                                            state.downloads.iter_mut().find(|d| d.id == entry.id)
                                        {
                                            e.status = DownloadStatus::Cancelled;
                                        }
                                    }
                                }
                            }
                            KeyCode::Char('x') => {
                                // Delete selected entry from list (does not remove file on disk)
                                if !show_history {
                                    let mut state = shared_state.lock();
                                    if selected < state.downloads.len() {
                                        state.downloads.remove(selected);
                                        if selected >= state.downloads.len() && selected > 0 {
                                            selected -= 1;
                                        }
                                        status_message = "Download entry deleted".to_string();
                                    }
                                }
                            }
                            KeyCode::Char('r')
                                if key.modifiers.contains(KeyModifiers::CONTROL)
                                    && !show_history =>
                            {
                                // Force restart selected: mark as queued and reset counters
                                if let Some(entry) =
                                    state_snapshot.downloads.get(selected)
                                {
                                    let mut state = shared_state.lock();
                                    if let Some(e) =
                                        state.downloads.iter_mut().find(|d| d.id == entry.id)
                                    {
                                        e.status = DownloadStatus::Queued;
                                        e.downloaded_bytes = 0;
                                        e.speed_bytes_per_sec = 0.0;
                                        e.eta = None;
                                        e.retries = 0;
                                        e.last_error = None;
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    InputMode::AddUrl => match key.code {
                        KeyCode::Esc => {
                            input_mode = InputMode::Normal;
                            status_message.clear();
                        }
                        KeyCode::Enter => {
                            let url = input_url.trim();
                            if url.is_empty() {
                                status_message =
                                    "URL cannot be empty. Press Esc to cancel.".to_string();
                            } else {
                                let dest = build_destination_path(url, "");
                                let mut state = shared_state.lock();
                                let id = state.add_download(url.to_string(), dest);
                                drop(state);
                                let handle =
                                    spawn_download_task(id, client.clone(), shared_state.clone());
                                handles.push(handle);
                                status_message = "Download added".to_string();
                                input_mode = InputMode::Normal;
                            }
                        }
                        KeyCode::Backspace => {
                            input_url.pop();
                        }
                        KeyCode::Char(c) => {
                            input_url.push(c);
                        }
                        _ => {}
                    },
                }
            }
        }
    };

    // restore terminal
    disable_raw_mode()?;
    execute!(terminal.backend_mut(), terminal::LeaveAlternateScreen)?;
    terminal.show_cursor()?;

    res
}

fn draw_ui(
    f: &mut Frame,
    state: &AppState,
    selected: usize,
    show_history: bool,
    input_mode: InputMode,
    input_url: &str,
    status: &str,
    error: &str,
) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints(
            [
                Constraint::Length(3),
                Constraint::Min(5),
                Constraint::Length(3),
            ]
            .as_ref(),
        )
        .split(f.size());

    draw_header(f, chunks[0], state);
    draw_table(f, chunks[1], state, selected, show_history);
    draw_footer(f, chunks[2], show_history, status, error);

    if !matches!(input_mode, InputMode::Normal) {
        draw_add_popup(f, f.size(), input_mode, input_url);
    }
}

fn draw_header(f: &mut Frame, area: Rect, state: &AppState) {
    let total_bw = total_bandwidth(state);
    let active = active_downloads(state);
    let text = vec![Line::from(vec![
        Span::styled(
            "Rust HTTP Download Manager  ",
            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
        ),
        Span::raw(format!("Active: {}  ", active)),
        Span::raw(format!(
            "  Total BW: {:.1} KiB/s",
            total_bw / 1024.0_f64.max(1.0)
        )),
    ])];

    let block = Block::default().borders(Borders::ALL).title("Overview");
    let p = Paragraph::new(text).block(block);
    f.render_widget(p, area);
}

fn draw_table(f: &mut Frame, area: Rect, state: &AppState, selected: usize, show_history: bool) {
    let items: Vec<&DownloadEntry> = if show_history {
        state.history.iter().collect()
    } else {
        state.downloads.iter().collect()
    };

    let rows: Vec<Row> = items
        .iter()
        .enumerate()
        .map(|(idx, d)| {
            let status = format!("{:?}", d.status);
            let pct = (d.progress() * 100.0) as u64;
            let speed = d.speed_bytes_per_sec / 1024.0;
            let eta = d
                .eta
                .map(|s| format!("{}s", s))
                .unwrap_or_else(|| "-".to_string());

            let downloaded_mb = d.downloaded_bytes as f64 / (1024.0 * 1024.0);
            let progress_text = if let Some(total) = d.total_bytes {
                let total_mb = total as f64 / (1024.0 * 1024.0);
                format!("{:>3}% ({:.1}/{:.1} MiB)", pct, downloaded_mb, total_mb)
            } else {
                format!("{:>3}% ({:.1} MiB)", pct, downloaded_mb)
            };

            let mut style = Style::default();
            if idx == selected {
                style = style
                    .fg(Color::Yellow)
                    .add_modifier(Modifier::BOLD | Modifier::REVERSED);
            }

            Row::new(vec![
                d.filename.clone(),
                progress_text,
                format!("{:.1} KiB/s", speed.max(0.0)),
                eta,
                status,
            ])
            .style(style)
        })
        .collect();

    let widths = [
        Constraint::Percentage(40),
        Constraint::Length(26),
        Constraint::Length(12),
        Constraint::Length(10),
        Constraint::Length(12),
    ];

    let table = Table::new(rows, widths).header(Row::new(vec![
        "Filename",
        "Progress",
        "Speed",
        "ETA",
        "Status",
    ]))
    .block(Block::default().borders(Borders::ALL).title(if show_history {
        "History"
    } else {
        "Downloads"
    }));

    f.render_widget(table, area);
}

fn draw_footer(f: &mut Frame, area: Rect, show_history: bool, status: &str, error: &str) {
    let mode = if show_history { "History" } else { "Downloads" };
    let mut parts = vec![
        Span::raw("[j/k] Up/Down  "),
        Span::raw("[Space] Pause/Resume  "),
        Span::raw("[c] Cancel  "),
        Span::raw("[x] Delete  "),
        Span::raw("[a] Add  "),
        Span::raw("[h] Toggle History  "),
        Span::raw("[Ctrl-R] Restart  "),
        Span::raw("[q] Quit  "),
        Span::raw(format!("Mode: {}  ", mode)),
    ];

    if !status.is_empty() {
        parts.push(Span::raw(" | "));
        parts.push(Span::styled(
            status.to_string(),
            Style::default().fg(Color::Cyan),
        ));
    } else if !error.is_empty() {
        parts.push(Span::raw(" | "));
        parts.push(Span::styled(
            error.to_string(),
            Style::default().fg(Color::Red),
        ));
    }

    let line = Line::from(parts);

    let p = Paragraph::new(line).block(Block::default().borders(Borders::ALL));
    f.render_widget(p, area);
}

fn build_destination_path(url: &str, dest_input: &str) -> PathBuf {
    // If user leaves empty, use current directory.
    let dest_path = if dest_input.is_empty() {
        PathBuf::from(".")
    } else {
        PathBuf::from(dest_input)
    };

    // If the destination looks like a directory (ends with `/`), or exists as a directory,
    // append a filename derived from the URL.
    if dest_input.ends_with('/') || dest_path.is_dir() {
        let filename = derive_filename_from_url(url);
        dest_path.join(filename)
    } else {
        dest_path
    }
}

fn draw_add_popup(
    f: &mut Frame,
    area: Rect,
    input_mode: InputMode,
    input_url: &str,
) {
    let popup_area = centered_rect(80, 6, area);
    let title = match input_mode {
        InputMode::AddUrl => "Add Download - URL",
        InputMode::Normal => return,
    };

    let content = match input_mode {
        InputMode::AddUrl => format!(
            "URL: {}\n\nEnter: confirm and save to current directory\nEsc: cancel",
            input_url
        ),
        InputMode::Normal => String::new(),
    };

    let block = Block::default()
        .title(title)
        .borders(Borders::ALL)
        .border_style(Style::default().fg(Color::Yellow));
    let paragraph = Paragraph::new(content).block(block);
    f.render_widget(paragraph, popup_area);
}

fn centered_rect(percent_x: u16, height: u16, r: Rect) -> Rect {
    let popup_layout = Layout::default()
        .direction(Direction::Vertical)
        .constraints(
            [
                Constraint::Min((r.height.saturating_sub(height + 2)) / 2),
                Constraint::Length(height + 2),
                Constraint::Min((r.height.saturating_sub(height + 2)) / 2),
            ]
            .as_ref(),
        )
        .split(r);

    let horizontal = Layout::default()
        .direction(Direction::Horizontal)
        .constraints(
            [
                Constraint::Percentage((100 - percent_x) / 2),
                Constraint::Percentage(percent_x),
                Constraint::Percentage((100 - percent_x) / 2),
            ]
            .as_ref(),
        )
        .split(popup_layout[1]);

    horizontal[1]
}

fn derive_filename_from_url(url: &str) -> String {
    // Try to parse as URL and prefer explicit filename-style query parameters,
    // e.g. ?filename=Ex.Machina.mkv or ?file=Ex.Machina.mkv
    if let Ok(parsed) = Url::parse(url) {
        // Look for common filename query keys
        let mut from_query: Option<String> = None;
        for (key, value) in parsed.query_pairs() {
            let key_l = key.to_lowercase();
            if key_l == "filename" || key_l == "file" || key_l == "name" {
                if !value.is_empty() {
                    from_query = Some(value.to_string());
                    break;
                }
            }
        }
        if let Some(name) = from_query {
            return name;
        }

        // Otherwise fall back to last path segment
        if let Some(segs) = parsed.path_segments() {
            if let Some(segment) = segs.last() {
                if !segment.is_empty() && !segment.ends_with('/') {
                    return segment.to_string();
                }
            }
        }
    }

    // Fallback: take text after last '/' of the raw string.
    if let Some(last) = url.rsplit('/').next() {
        if !last.is_empty() && !last.contains('?') {
            return last.to_string();
        }
    }

    // Last resort: generic filename with timestamp.
    let ts = chrono::Utc::now().timestamp();
    format!("download-{}.bin", ts)
}

