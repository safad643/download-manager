use std::cmp::min;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use futures_util::StreamExt;
use parking_lot::Mutex;
use reqwest::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, RANGE};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::state::AppState;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum DownloadStatus {
    Queued,
    Downloading,
    Paused,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug)]
pub enum DownloadCommand {
    Pause,
    Resume,
    Cancel,
}

#[derive(Debug)]
pub struct DownloadHandle {
    pub id: u64,
    pub cmd_tx: mpsc::UnboundedSender<DownloadCommand>,
    pub join_handle: JoinHandle<()>,
}

pub fn spawn_download_task(
    id: u64,
    client: Client,
    shared_state: std::sync::Arc<Mutex<AppState>>,
) -> DownloadHandle {
    let (cmd_tx, mut cmd_rx) = mpsc::unbounded_channel::<DownloadCommand>();

    let join_handle = tokio::spawn(async move {
        let mut backoff_secs = 1u64;
        let max_backoff_secs = 32u64;
        let mut probed_headers = false;

        loop {
            let (url, dest, resume_from, entry_snapshot) = {
                let state = shared_state.lock();
                let entry = match state.downloads.iter().find(|d| d.id == id) {
                    Some(e) => e.clone(),
                    None => return,
                };
                (
                    entry.url.clone(),
                    entry.dest.clone(),
                    entry.downloaded_bytes,
                    entry,
                )
            };

            // One-time HEAD probe to learn real filename and size (like browsers do).
            if !probed_headers && resume_from == 0 {
                probed_headers = true;
                if let Ok(resp) = client.head(&url).send().await {
                    // Filename from Content-Disposition
                    if let Some(cd) = resp.headers().get(CONTENT_DISPOSITION) {
                        if let Ok(cd_str) = cd.to_str() {
                            if let Some(fname) = parse_content_disposition_filename(cd_str) {
                                if let Some(parent) = dest.parent() {
                                    let candidate = parent.join(&fname);
                                    if fs::metadata(&candidate).await.is_err() {
                                        let mut state = shared_state.lock();
                                        if let Some(entry) =
                                            state.downloads.iter_mut().find(|d| d.id == id)
                                        {
                                            entry.filename = fname.clone();
                                            entry.dest = candidate;
                                        }
                                    }
                                }
                            }
                        }
                    }

                    // Total size from HEAD if available
                    if let Some(len) = resp.headers().get(CONTENT_LENGTH) {
                        if let Ok(len_str) = len.to_str() {
                            if let Ok(v) = len_str.parse::<u64>() {
                                let mut state = shared_state.lock();
                                if let Some(entry) =
                                    state.downloads.iter_mut().find(|d| d.id == id)
                                {
                                    entry.total_bytes = Some(v);
                                }
                            }
                        }
                    }
                }
            }

            if matches!(
                entry_snapshot.status,
                DownloadStatus::Completed | DownloadStatus::Cancelled | DownloadStatus::Failed
            ) {
                return;
            }

            {
                let mut state = shared_state.lock();
                if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                    entry.status = DownloadStatus::Downloading;
                    entry.last_error = None;
                    entry.updated_at = Utc::now();
                }
            }

            let result = download_once(
                id,
                &client,
                &url,
                dest.clone(),
                resume_from,
                &shared_state,
                &mut cmd_rx,
            )
            .await;

            match result {
                Ok(()) => {
                    let mut state = shared_state.lock();
                    if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                        if entry.status != DownloadStatus::Cancelled {
                            entry.status = DownloadStatus::Completed;
                        }
                        entry.speed_bytes_per_sec = 0.0;
                        entry.eta = None;
                        entry.updated_at = Utc::now();
                    }
                    return;
                }
                Err(e) => {
                    let mut should_retry = false;
                    {
                        let mut state = shared_state.lock();
                        if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                            if matches!(
                                entry.status,
                                DownloadStatus::Cancelled | DownloadStatus::Paused
                            ) {
                                // Don't treat pause/cancel as error
                                return;
                            }
                            entry.status = DownloadStatus::Failed;
                            entry.retries += 1;
                            entry.last_error = Some(e.to_string());
                            entry.updated_at = Utc::now();

                            if entry.retries <= 5 {
                                should_retry = true;
                            }
                        }
                    }

                    if !should_retry {
                        return;
                    }

                    let sleep_dur = Duration::from_secs(backoff_secs);
                    backoff_secs = min(backoff_secs * 2, max_backoff_secs);
                    tokio::time::sleep(sleep_dur).await;

                    // Check for pause/cancel commands during backoff
                    while let Ok(cmd) = cmd_rx.try_recv() {
                        match cmd {
                            DownloadCommand::Pause => {
                                let mut state = shared_state.lock();
                                if let Some(entry) =
                                    state.downloads.iter_mut().find(|d| d.id == id)
                                {
                                    entry.status = DownloadStatus::Paused;
                                    entry.speed_bytes_per_sec = 0.0;
                                    entry.eta = None;
                                    entry.updated_at = Utc::now();
                                }
                                return;
                            }
                            DownloadCommand::Cancel => {
                                let mut state = shared_state.lock();
                                if let Some(entry) =
                                    state.downloads.iter_mut().find(|d| d.id == id)
                                {
                                    entry.status = DownloadStatus::Cancelled;
                                    entry.speed_bytes_per_sec = 0.0;
                                    entry.eta = None;
                                    entry.updated_at = Utc::now();
                                }
                                return;
                            }
                            DownloadCommand::Resume => {
                                // ignore here, we'll resume anyway
                            }
                        }
                    }
                }
            }
        }
    });

    DownloadHandle {
        id,
        cmd_tx,
        join_handle,
    }
}

async fn download_once(
    id: u64,
    client: &Client,
    url: &str,
    mut dest: PathBuf,
    resume_from: u64,
    shared_state: &std::sync::Arc<Mutex<AppState>>,
    cmd_rx: &mut mpsc::UnboundedReceiver<DownloadCommand>,
) -> Result<()> {
    // If resuming, set range on the request
    let mut req = client.get(url);
    if resume_from > 0 {
        let range_header = format!("bytes={}-", resume_from);
        req = req.header(RANGE, range_header);
    }

    let resp = req.send().await.context("request failed")?;
    if !resp.status().is_success()
        && resp.status().as_u16() != 206
        && resp.status().as_u16() != 200
    {
        return Err(anyhow!("http status {}", resp.status()));
    }

    // Some servers only send Content-Disposition on the GET (not HEAD).
    // If we see a better filename here on the initial request, update
    // the entry (and on-disk destination path) before writing bytes.
    if resume_from == 0 {
        if let Some(cd) = resp.headers().get(CONTENT_DISPOSITION) {
            if let Ok(cd_str) = cd.to_str() {
                if let Some(fname) = parse_content_disposition_filename(cd_str) {
                    if let Some(parent) = dest.parent() {
                        let candidate = parent.join(&fname);

                        if candidate != dest {
                            // Avoid clobbering an existing file with the same name.
                            if fs::metadata(&candidate).await.is_err() {
                                // Ensure directory exists before rename.
                                fs::create_dir_all(parent).await.ok();
                                // Best-effort rename of the (currently empty) file.
                                let _ = fs::rename(&dest, &candidate).await;
                                dest = candidate.clone();
                            }
                        }

                        let mut state = shared_state.lock();
                        if let Some(entry) =
                            state.downloads.iter_mut().find(|d| d.id == id)
                        {
                            entry.filename = fname.clone();
                            entry.dest = candidate;
                        }
                    }
                }
            }
        }
    }

    // Ensure directory exists (for the possibly updated dest)
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent).await.ok();
    }

    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .append(false)
        .open(&dest)
        .await
        .with_context(|| format!("failed to open {:?}", dest))?;

    // If resuming, seek file to the correct position.
    if resume_from > 0 {
        use tokio::io::AsyncSeekExt;
        file.seek(std::io::SeekFrom::Start(resume_from)).await?;
    }

    let mut total_len = None;
    if let Some(len) = resp.headers().get(CONTENT_LENGTH) {
        if let Ok(len_str) = len.to_str() {
            if let Ok(v) = len_str.parse::<u64>() {
                total_len = Some(v + resume_from);
            }
        }
    }

    {
        let mut state = shared_state.lock();
        if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
            entry.total_bytes = total_len;
            entry.resume_supported = resp.status().as_u16() == 206 || resume_from == 0;
            entry.updated_at = Utc::now();
        }
    }

    let mut stream = resp.bytes_stream();
    let mut downloaded = resume_from;
    let mut last_measure_instant = Instant::now();
    let mut bytes_since_last = 0u64;

    while let Some(chunk) = stream.next().await {
        // Check for commands
        while let Ok(cmd) = cmd_rx.try_recv() {
            match cmd {
                DownloadCommand::Pause => {
                    let mut state = shared_state.lock();
                    if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                        entry.status = DownloadStatus::Paused;
                        entry.speed_bytes_per_sec = 0.0;
                        entry.eta = None;
                        entry.updated_at = Utc::now();
                    }
                    return Err(anyhow!("paused"));
                }
                DownloadCommand::Cancel => {
                    {
                        let mut state = shared_state.lock();
                        if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                            entry.status = DownloadStatus::Cancelled;
                            entry.downloaded_bytes = 0;
                            entry.speed_bytes_per_sec = 0.0;
                            entry.eta = None;
                            entry.updated_at = Utc::now();
                        }
                    }
                    // Best-effort: remove the partially downloaded file on cancel.
                    let _ = fs::remove_file(&dest).await;
                    return Err(anyhow!("cancelled"));
                }
                DownloadCommand::Resume => {
                    // already running
                }
            }
        }

        let chunk = chunk.context("stream read failed")?;
        file.write_all(&chunk).await.context("file write failed")?;
        downloaded += chunk.len() as u64;
        bytes_since_last += chunk.len() as u64;

        // Update speed / ETA every ~1s
        let now = Instant::now();
        if now.duration_since(last_measure_instant) >= Duration::from_millis(800) {
            let elapsed = now.duration_since(last_measure_instant).as_secs_f64().max(0.001);
            let speed = bytes_since_last as f64 / elapsed;

            let mut eta_secs = None;
            if let Some(total) = total_len {
                let remaining = total.saturating_sub(downloaded);
                if speed > 0.0 {
                    eta_secs = Some((remaining as f64 / speed) as u64);
                }
            }

            {
                let mut state = shared_state.lock();
                if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
                    entry.downloaded_bytes = downloaded;
                    entry.speed_bytes_per_sec = speed;
                    entry.eta = eta_secs;
                    entry.updated_at = Utc::now();
                }
            }

            last_measure_instant = now;
            bytes_since_last = 0;
        }
    }

    // Final update
    {
        let mut state = shared_state.lock();
        if let Some(entry) = state.downloads.iter_mut().find(|d| d.id == id) {
            entry.downloaded_bytes = downloaded;
            entry.speed_bytes_per_sec = 0.0;
            entry.eta = None;
            entry.updated_at = Utc::now();
        }
    }

    Ok(())
}

pub fn active_downloads(state: &AppState) -> usize {
    state
        .downloads
        .iter()
        .filter(|d| matches!(d.status, DownloadStatus::Downloading | DownloadStatus::Queued))
        .count()
}

pub fn total_bandwidth(state: &AppState) -> f64 {
    state
        .downloads
        .iter()
        .filter(|d| matches!(d.status, DownloadStatus::Downloading))
        .map(|d| d.speed_bytes_per_sec)
        .sum()
}

fn parse_content_disposition_filename(value: &str) -> Option<String> {
    // Very small, best-effort parser for common forms:
    //   attachment; filename="name.ext"
    //   attachment; filename=name.ext
    //   attachment; filename*=UTF-8''name.ext
    let lower = value.to_lowercase();

    // Prefer filename*=
    if let Some(idx) = lower.find("filename*=") {
        let part = &value[idx + "filename*=".len()..];
        // e.g. UTF-8''name.ext
        if let Some(pos) = part.find("''") {
            let filename_enc = &part[pos + 2..];
            // Strip trailing semicolon or whitespace
            let filename_enc = filename_enc.split(';').next().unwrap_or(filename_enc).trim();
            if !filename_enc.is_empty() {
                return Some(sanitize_filename(filename_enc.trim_matches('"')));
            }
        }
    }

    if let Some(idx) = lower.find("filename=") {
        let part = &value[idx + "filename=".len()..];
        let filename = part.split(';').next().unwrap_or(part).trim();
        if !filename.is_empty() {
            return Some(sanitize_filename(filename.trim_matches('"')));
        }
    }

    None
}

fn sanitize_filename(name: &str) -> String {
    name.chars()
        .map(|c| match c {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            _ => c,
        })
        .collect::<String>()
        .trim()
        .to_string()
}
