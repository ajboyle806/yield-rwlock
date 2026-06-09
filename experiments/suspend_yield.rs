/// Suspend-yield lock strategy.
///
/// When a writer queues, reader threads drop their lock and park themselves.
/// The writer unparks them after releasing the write lock.
/// Toggled via SUSPEND_YIELD_ENABLED; falls back to spin-yield if disabled.
use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

pub static WRITER_WAITING: AtomicBool = AtomicBool::new(false);
pub static SUSPEND_YIELD_ENABLED: AtomicBool = AtomicBool::new(true);

/// Shared registry of reader thread handles for unparking.
type ThreadRegistry = Arc<Mutex<Vec<Thread>>>;

/// Called inside reader loop at yield points.
/// Drops guard, parks until writer is done, then reacquires.
macro_rules! suspend_check {
    ($guard:expr, $lock:expr) => {{
        if crate::suspend_yield::WRITER_WAITING.load(Ordering::Acquire) {
            drop($guard);
            if crate::suspend_yield::SUSPEND_YIELD_ENABLED.load(Ordering::Relaxed) {
                while crate::suspend_yield::WRITER_WAITING.load(Ordering::Acquire) {
                    thread::park();
                }
            } else {
                while crate::suspend_yield::WRITER_WAITING.load(Ordering::Acquire) {
                    thread::yield_now();
                }
            }
            $guard = $lock.read();
        }
    }};
}
#[allow(unused_imports)]
pub(crate) use suspend_check;

pub fn measure_writer_wait(buf: Arc<RwLock<Vec<u64>>>, readers: usize, iters: usize) -> Duration {
    let barrier = Arc::new(std::sync::Barrier::new(readers + 1));
    let stop = Arc::new(AtomicBool::new(false));
    let registry: ThreadRegistry = Arc::new(Mutex::new(Vec::with_capacity(readers)));

    let handles: Vec<_> = (0..readers)
        .map(|_| {
            let buf = Arc::clone(&buf);
            let barrier = Arc::clone(&barrier);
            let stop = Arc::clone(&stop);
            let registry = Arc::clone(&registry);
            thread::spawn(move || {
                registry.lock().unwrap().push(thread::current());
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let mut guard = buf.read();
                    for i in 0..guard.len() {
                        std::hint::black_box(guard[i]);
                        if i % 256 == 0 {
                            suspend_check!(guard, buf);
                        }
                    }
                }
            })
        })
        .collect();

    barrier.wait();

    let mut total = Duration::ZERO;
    for _ in 0..iters {
        // Signal readers to drop locks and park.
        WRITER_WAITING.store(true, Ordering::Release);
        {
            let threads = registry.lock().unwrap();
            for t in threads.iter() {
                t.unpark(); // wake any already-parked readers so they see the flag
            }
        }
        let t = Instant::now();
        let _w = buf.write();
        total += t.elapsed();
        // Release write lock, clear flag, then wake readers.
        drop(_w);
        WRITER_WAITING.store(false, Ordering::Release);
        {
            let threads = registry.lock().unwrap();
            for t in threads.iter() {
                t.unpark();
            }
        }
        thread::sleep(Duration::from_micros(100));
    }

    stop.store(true, Ordering::Relaxed);
    // Wake all parked readers so they can observe stop flag.
    {
        let threads = registry.lock().unwrap();
        for t in threads.iter() {
            t.unpark();
        }
    }
    for h in handles {
        let _ = h.join();
    }

    total / iters as u32
}
