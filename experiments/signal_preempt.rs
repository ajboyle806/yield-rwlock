/// Signal-based preemptive lock yielding.
///
/// A timer thread sends SIGUSR1 to all worker threads periodically.
/// The signal handler sets a thread-local flag. Reader loops check
/// the flag at instrumented yield points and drop the lock if set.
use nix::sys::signal::{self, SigHandler, Signal};
use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

// Per-thread preemption flag set by SIGUSR1 handler.
thread_local! {
    pub static PREEMPT: AtomicBool = const { AtomicBool::new(false) };
}

extern "C" fn sigusr1_handler(_: libc::c_int) {
    PREEMPT.with(|f| f.store(true, Ordering::Relaxed));
}

pub fn install_handler() {
    unsafe {
        signal::signal(Signal::SIGUSR1, SigHandler::Handler(sigusr1_handler)).unwrap();
    }
}

/// Check preemption flag; if set, drop lock, yield, reacquire.
/// Returns the new guard. `make_guard` is a closure that reacquires.
macro_rules! preempt_check {
    ($guard:expr, $lock:expr) => {{
        if crate::signal_preempt::PREEMPT.with(|f| f.swap(false, std::sync::atomic::Ordering::Relaxed)) {
            drop($guard);
            std::thread::yield_now();
            $guard = $lock.read();
        }
    }};
}
#[allow(unused_imports)]
pub(crate) use preempt_check;

pub fn measure_writer_wait(buf: Arc<RwLock<Vec<u64>>>, readers: usize, iters: usize) -> Duration {
    install_handler();

    let start_barrier = Arc::new(std::sync::Barrier::new(readers + 1));
    let stop = Arc::new(AtomicBool::new(false));

    // Spawn reader threads
    let handles: Vec<_> = (0..readers)
        .map(|_| {
            let buf = Arc::clone(&buf);
            let barrier = Arc::clone(&start_barrier);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                install_handler();
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let mut guard = buf.read();
                    for i in 0..guard.len() {
                        std::hint::black_box(guard[i]);
                        preempt_check!(guard, buf);
                    }
                }
            })
        })
        .collect();

    // Timer thread: send SIGUSR1 to current process every 1ms
    let stop2 = Arc::clone(&stop);
    let timer = thread::spawn(move || {
        let pid = nix::unistd::getpid();
        while !stop2.load(Ordering::Relaxed) {
            thread::sleep(Duration::from_millis(1));
            let _ = signal::kill(pid, Signal::SIGUSR1);
        }
    });

    start_barrier.wait();

    // Measure write lock acquisition time over `iters` flushes
    let mut total = Duration::ZERO;
    for _ in 0..iters {
        let t = Instant::now();
        let _w = buf.write();
        total += t.elapsed();
        drop(_w);
        thread::sleep(Duration::from_micros(100));
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles { let _ = h.join(); }
    let _ = timer.join();

    total / iters as u32
}
