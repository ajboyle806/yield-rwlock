/// Checkpoint-based lock yielding.
///
/// Writer sets a global AtomicBool before attempting write lock acquisition.
/// Readers poll it at checkpoint intervals inside their traversal loop.
/// If set, they drop the lock, yield, and reacquire.
use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

pub static WRITER_WAITING: AtomicBool = AtomicBool::new(false);

macro_rules! checkpoint {
    ($guard:expr, $lock:expr) => {{
        if crate::checkpoint::WRITER_WAITING.load(std::sync::atomic::Ordering::Relaxed) {
            drop($guard);
            std::thread::yield_now();
            $guard = $lock.read();
        }
    }};
}
#[allow(unused_imports)]
pub(crate) use checkpoint;

pub fn measure_writer_wait(buf: Arc<RwLock<Vec<u64>>>, readers: usize, iters: usize) -> Duration {
    let start_barrier = Arc::new(std::sync::Barrier::new(readers + 1));
    let stop = Arc::new(AtomicBool::new(false));

    let handles: Vec<_> = (0..readers)
        .map(|_| {
            let buf = Arc::clone(&buf);
            let barrier = Arc::clone(&start_barrier);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let mut guard = buf.read();
                    for i in 0..guard.len() {
                        std::hint::black_box(guard[i]);
                        checkpoint!(guard, buf);
                    }
                }
            })
        })
        .collect();

    start_barrier.wait();

    let mut total = Duration::ZERO;
    for _ in 0..iters {
        WRITER_WAITING.store(true, Ordering::Relaxed);
        let t = Instant::now();
        let _w = buf.write();
        total += t.elapsed();
        WRITER_WAITING.store(false, Ordering::Relaxed);
        drop(_w);
        thread::sleep(Duration::from_micros(100));
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles { let _ = h.join(); }

    total / iters as u32
}
