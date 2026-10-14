use super::support::WAIT;
use std::{path::Path, time::Duration};

pub async fn until_event(path: &Path, event: &str) {
    tokio::time::timeout(WAIT, async {
        loop {
            if std::fs::read_to_string(path)
                .unwrap_or_default()
                .lines()
                .any(|line| line == event)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("provider event deadline");
}
