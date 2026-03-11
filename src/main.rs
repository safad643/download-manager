mod state;
mod download;
mod ui;

use anyhow::Result;
use state::AppState;
use ui::run_tui;

#[tokio::main]
async fn main() -> Result<()> {
    // Load persisted state (if any)
    let mut state = AppState::load_from_disk().await?;

    // Basic default: allow up to 2 concurrent downloads
    if state.concurrent_limit == 0 {
        state.concurrent_limit = 2;
    }

    // Run the terminal UI, which manages the download tasks
    run_tui(state).await
}


