//! Retunes the caches of decompressed Parquet pages and decoded batches every second with the file refaults the OS
//! counted meanwhile, on a thread of its own.

use std::sync::Arc;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use lakeserve_storage::{DecodedBatches, DecompressedPages};

use crate::os::file_refault_bytes;

/// How often the cache is retuned: often enough to follow a workload, rarely enough that an
/// interval holds many reads.
const INTERVAL: Duration = Duration::from_secs(1);

/// The running tuner; stops it when dropped.
pub(crate) struct PageTuner {
    stop: Option<mpsc::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl PageTuner {
    pub(crate) fn start(
        pages: Arc<DecompressedPages>,
        batches: Option<Arc<DecodedBatches>>,
    ) -> std::io::Result<Self> {
        let (stop, stopped) = mpsc::channel();
        let thread = std::thread::Builder::new()
            .name("page-tuner".to_string())
            .spawn(move || {
                let mut last = (Instant::now(), file_refault_bytes());
                while let Err(RecvTimeoutError::Timeout) = stopped.recv_timeout(INTERVAL) {
                    let now = (Instant::now(), file_refault_bytes());
                    let refaults = match (last.1, now.1) {
                        (Some(before), Some(after)) => after.saturating_sub(before),
                        _ => 0,
                    };
                    let interval = now.0.duration_since(last.0);
                    pages.retune(interval, refaults);
                    if let Some(batches) = &batches {
                        batches.retune(interval, refaults);
                    }
                    last = now;
                }
            })?;
        Ok(Self {
            stop: Some(stop),
            thread: Some(thread),
        })
    }
}

impl Drop for PageTuner {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
