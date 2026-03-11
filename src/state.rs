use std::path::PathBuf;
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::fs;

use crate::download::DownloadStatus;

const STATE_FILE: &str = ".download_manager_state.json";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadEntry {
    pub id: u64,
    pub url: String,
    pub filename: String,
    pub dest: PathBuf,
    pub status: DownloadStatus,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub speed_bytes_per_sec: f64,
    pub eta: Option<u64>, // seconds
    pub retries: u32,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub resume_supported: bool,
}

impl DownloadEntry {
    pub fn progress(&self) -> f64 {
        match self.total_bytes {
            Some(total) if total > 0 => self.downloaded_bytes as f64 / total as f64,
            _ => 0.0,
        }
    }

    pub fn eta_duration(&self) -> Option<Duration> {
        self.eta.map(Duration::from_secs)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppState {
    pub downloads: Vec<DownloadEntry>,
    /// Completed / failed / cancelled items kept for history view
    pub history: Vec<DownloadEntry>,
    pub concurrent_limit: usize,
    pub next_id: u64,
}

impl Default for AppState {
    fn default() -> Self {
        Self {
            downloads: Vec::new(),
            history: Vec::new(),
            concurrent_limit: 2,
            next_id: 1,
        }
    }
}

impl AppState {
    pub async fn load_from_disk() -> Result<Self> {
        if fs::metadata(STATE_FILE).await.is_err() {
            return Ok(Self::default());
        }

        let data = fs::read_to_string(STATE_FILE).await?;
        let mut state: Self = serde_json::from_str(&data)?;

        // On startup, reset any in-progress downloads to Paused so user can resume manually
        let now = Utc::now();
        for d in &mut state.downloads {
            match d.status {
                DownloadStatus::Downloading | DownloadStatus::Queued => {
                    d.status = DownloadStatus::Paused;
                }
                _ => {}
            }
            d.speed_bytes_per_sec = 0.0;
            d.eta = None;
            d.updated_at = now;
        }

        Ok(state)
    }

    pub async fn save_to_disk(&self) -> Result<()> {
        let data = serde_json::to_string_pretty(self)?;
        fs::write(STATE_FILE, data).await?;
        Ok(())
    }

    pub fn add_download(&mut self, url: String, dest: PathBuf) -> u64 {
        let filename = dest
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("unknown")
            .to_string();
        let id = self.next_id;
        self.next_id += 1;
        let now = Utc::now();

        self.downloads.push(DownloadEntry {
            id,
            url,
            filename,
            dest,
            status: DownloadStatus::Queued,
            total_bytes: None,
            downloaded_bytes: 0,
            speed_bytes_per_sec: 0.0,
            eta: None,
            retries: 0,
            last_error: None,
            created_at: now,
            updated_at: now,
            resume_supported: true,
        });

        id
    }

    pub fn move_to_history(&mut self, id: u64) {
        if let Some(pos) = self.downloads.iter().position(|d| d.id == id) {
            let entry = self.downloads.remove(pos);
            self.history.push(entry);
        }
    }
}

