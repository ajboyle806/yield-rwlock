mod yieldable_rwlock;

use parking_lot::RwLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const BUF_SIZE: usize = 1 << 20; // 1M u64s (~8MB)
const READERS: usize = 8;
const ITERS: usize = 200;

fn baseline(buf: Arc<RwLock<Vec<u64>>>, readers: usize, iters: usize) -> Duration {
    let barrier = Arc::new(std::sync::Barrier::new(readers + 1));
    let stop = Arc::new(AtomicBool::new(false));

    let handles: Vec<_> = (0..readers)
        .map(|_| {
            let buf = Arc::clone(&buf);
            let barrier = Arc::clone(&barrier);
            let stop = Arc::clone(&stop);
            thread::spawn(move || {
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    let guard = buf.read();
                    for i in 0..guard.len() {
                        std::hint::black_box(guard[i]);
                    }
                }
            })
        })
        .collect();

    barrier.wait();

    let mut total = Duration::ZERO;
    for _ in 0..iters {
        let t = Instant::now();
        let _w = buf.write();
        total += t.elapsed();
        drop(_w);
        thread::sleep(Duration::from_micros(100));
    }

    stop.store(true, Ordering::Relaxed);
    for h in handles {
        let _ = h.join();
    }
    total / iters as u32
}

fn yieldable(buf: Vec<u64>, readers: usize, iters: usize) -> Duration {
    use yieldable_rwlock::YieldableRwLock;

    let lock = YieldableRwLock::new(buf);
    let stop = Arc::new(AtomicBool::new(false));
    let barrier = Arc::new(std::sync::Barrier::new(readers + 1));

    let handles: Vec<_> = (0..readers)
        .map(|_| {
            let lock = Arc::clone(&lock);
            let stop = Arc::clone(&stop);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    lock.read_with_yields(|buf, writer_waiting| {
                        for (i, v) in buf.iter().enumerate() {
                            std::hint::black_box(v);
                            if i % 256 == 0 && writer_waiting.load(Ordering::Acquire) != 0 {
                                return None;
                            }
                        }
                        Some(())
                    });
                }
            })
        })
        .collect();

    barrier.wait();

    let mut total = Duration::ZERO;
    for _ in 0..iters {
        let t = Instant::now();
        lock.write_with_priority(1, |_| {});
        total += t.elapsed();
        thread::sleep(Duration::from_micros(100));
    }

    stop.store(true, Ordering::Relaxed);
    lock.write_with_priority(1, |_| {}); // wake readers so they notice the stop flag
    for h in handles {
        let _ = h.join();
    }
    total / iters as u32
}

fn main() {
    let buf: Vec<u64> = (0..BUF_SIZE as u64).collect();

    println!("Buffer: {} entries ({} MB)", BUF_SIZE, BUF_SIZE * 8 / 1_000_000);
    println!("Readers: {READERS}, Iterations: {ITERS}\n");

    let b = baseline(Arc::new(RwLock::new(buf.clone())), READERS, ITERS);
    println!("Baseline (no yield):  avg writer wait = {:?}", b);

    let y = yieldable(buf.clone(), READERS, ITERS);
    println!("YieldableRwLock:      avg writer wait = {:?}", y);
}
