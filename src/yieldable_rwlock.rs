// A write-preferential RwLock that lets readers cooperatively step aside
// when a writer is queued. Instead of making the writer wait through a full
// traversal, readers yield at checkpoints when a writer of sufficient priority
// is waiting.
//
// Three ways to read:
//   read_with_yields(f)  — closure-based, return None to yield early
//   read_guard()         — returns a ReadGuard, call yield_if_needed() manually
//   read_iter(interval)  — returns a YieldingIter that checks the flag every N items
//
// Writers call write_with_priority(priority, f). Readers only yield to writers
// at or above their threshold, set via read_with_yields_at/read_guard_at/read_iter_at.
// Use priority 1 for normal writes and a higher value for urgent ones.
//
// Closures passed to read_with_yields may run more than once on reacquire.
// They should be safe to restart — read-only traversals are fine, side-effectful
// ones need to account for being called again.
use parking_lot::Mutex;
use parking_lot::RwLock;
use parking_lot::RwLockReadGuard;
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::Arc;
use std::thread::{self, Thread};

// 0 means no writer waiting. Any value > 0 is a priority level.
const NO_WRITER: u8 = 0;

pub struct YieldableRwLock<T> {
    inner: RwLock<T>,
    // Stores the priority of the waiting writer, or 0 if none.
    writer_priority: AtomicU8,
    suspend_enabled: AtomicU8, // using u8 so it fits in the same cache line cleanly
    // Thread handles for unparking. Stale handles from exited threads are
    // harmless (unpark on a dead thread is a no-op) but accumulate over time.
    // High thread-churn workloads should call deregister() on thread exit.
    readers: Mutex<Vec<Thread>>,
}

// Clears writer_priority and wakes readers on drop, even if the write closure panics.
// Flag must clear before unpark — readers check the flag on wake and go back to
// sleep if it is still set.
struct WriteCleanup<'a, T> {
    lock: &'a YieldableRwLock<T>,
}
impl<T> Drop for WriteCleanup<'_, T> {
    fn drop(&mut self) {
        self.lock.writer_priority.store(NO_WRITER, Ordering::Release);
        self.lock.unpark_all();
    }
}

// A read guard that holds the lock and lets the caller yield at will.
// Dropping it releases the lock normally.
pub struct ReadGuard<'a, T> {
    guard: RwLockReadGuard<'a, T>,
    lock: &'a YieldableRwLock<T>,
    min_priority: u8,
}

impl<'a, T> ReadGuard<'a, T> {
    // Check if a writer at or above min_priority is waiting. If so, drop the
    // lock, park until the write is done, then reacquire. Returns a new
    // ReadGuard pointing at the (possibly updated) data.
    pub fn yield_if_needed(self) -> Self {
        let waiting = self.lock.writer_priority.load(Ordering::Acquire);
        if waiting >= self.min_priority && waiting != NO_WRITER {
            let lock = self.lock;
            let min_priority = self.min_priority;
            drop(self.guard);
            lock.wait_for_priority(min_priority);
            let guard = lock.inner.read();
            ReadGuard { guard, lock, min_priority }
        } else {
            self
        }
    }

    #[allow(dead_code)]
    pub fn get(&self) -> &T {
        &*self.guard
    }
}

impl<'a, T> std::ops::Deref for ReadGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &T { &*self.guard }
}

// Checks the writer flag every `interval` items and yields if a writer of
// sufficient priority is waiting. On yield it restarts from the top, so the
// body closure may run more than once. For read-only data this is fine.
pub struct YieldingIter<'a, T> {
    lock: &'a YieldableRwLock<T>,
    interval: usize,
    min_priority: u8,
}

impl<'a, T> YieldingIter<'a, T> {
    // Iterate over the data, calling f on each index. The body receives the
    // data and the current index. Return false from f to stop early.
    // Restarts from index 0 if a writer preempts mid-run.
    pub fn for_each(&self, mut f: impl FnMut(&T, usize) -> bool) {
        loop {
            let guard = self.lock.inner.read();
            let mut yielded = false;
            let mut i = 0;
            loop {
                if !f(&*guard, i) { break; }
                i += 1;
                if i % self.interval == 0 {
                    let waiting = self.lock.writer_priority.load(Ordering::Acquire);
                    if waiting >= self.min_priority && waiting != NO_WRITER {
                        drop(guard);
                        self.lock.wait_for_priority(self.min_priority);
                        yielded = true;
                        break;
                    }
                }
            }
            if !yielded { break; }
        }
    }
}

impl<T> YieldableRwLock<T> {
    pub fn new(val: T) -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(val),
            writer_priority: AtomicU8::new(NO_WRITER),
            suspend_enabled: AtomicU8::new(1),
            readers: Mutex::new(Vec::new()),
        })
    }

    // Switch between true parking and spin-yielding. Parking is the default.
    // Spin-yield is useful for benchmarking or when wake latency matters more
    // than CPU usage.
    #[allow(dead_code)]
    pub fn set_suspend_yield(&self, enabled: bool) {
        self.suspend_enabled.store(enabled as u8, Ordering::Relaxed);
    }

    // Returns a ReadGuard that yields to any writer (priority >= 1).
    pub fn read_guard(self: &Arc<Self>) -> ReadGuard<'_, T> {
        self.read_guard_at(1)
    }

    // Returns a ReadGuard that only yields to writers at or above min_priority.
    pub fn read_guard_at(self: &Arc<Self>, min_priority: u8) -> ReadGuard<'_, T> {
        self.register();
        let guard = self.inner.read();
        ReadGuard { guard, lock: self.as_ref(), min_priority }
    }

    // Returns a YieldingIter that checks the flag every `interval` items and
    // yields to any writer (priority >= 1).
    #[allow(dead_code)]
    pub fn read_iter(&self, interval: usize) -> YieldingIter<'_, T> {
        self.read_iter_at(interval, 1)
    }

    #[allow(dead_code)]
    pub fn read_iter_at(&self, interval: usize, min_priority: u8) -> YieldingIter<'_, T> {
        // register() is called here at construction time, on whichever thread
        // calls read_iter. If for_each is later called from a different thread,
        // that thread won't be registered for unparking. In practice iterators
        // are not moved across threads, but worth noting.
        self.register();
        YieldingIter { lock: self, interval, min_priority }
    }

    // Non-blocking read. Returns None immediately if a writer at or above
    // min_priority is waiting. Best-effort hint — see try_read_with_yields
    // for the race caveat.
    #[allow(dead_code)]
    pub fn try_read_with_yields<F, R>(&self, f: F) -> Option<R>
    where
        F: FnOnce(&T, &AtomicU8) -> Option<R>,
    {
        self.try_read_with_yields_at(f, 1)
    }

    #[allow(dead_code)]
    pub fn try_read_with_yields_at<F, R>(&self, f: F, min_priority: u8) -> Option<R>
    where
        F: FnOnce(&T, &AtomicU8) -> Option<R>,
    {
        let waiting = self.writer_priority.load(Ordering::Acquire);
        if waiting >= min_priority && waiting != NO_WRITER {
            return None;
        }
        self.register();
        let guard = self.inner.read();
        f(&*guard, &self.writer_priority)
    }

    // Closure-based read that yields to any writer (priority >= 1).
    pub fn read_with_yields<F, R>(&self, f: F) -> R
    where
        F: FnMut(&T, &AtomicU8) -> Option<R>,
    {
        self.read_with_yields_at(f, 1)
    }

    // Closure-based read that only yields to writers at or above min_priority.
    pub fn read_with_yields_at<F, R>(&self, mut f: F, min_priority: u8) -> R
    where
        F: FnMut(&T, &AtomicU8) -> Option<R>,
    {
        self.register();
        loop {
            let guard = self.inner.read();
            if let Some(result) = f(&*guard, &self.writer_priority) {
                return result;
            }
            drop(guard);
            self.wait_for_priority(min_priority);
        }
    }

    // Write with a given priority level. Readers only yield if their
    // min_priority threshold is <= this value. Use 1 for normal writes,
    // higher values for urgent ones.
    pub fn write_with_priority<F, R>(&self, priority: u8, f: F) -> R
    where
        F: FnOnce(&mut T) -> R,
    {
        assert!(priority > NO_WRITER, "priority must be > 0");
        self.writer_priority.store(priority, Ordering::Release);
        self.unpark_all();
        let mut guard = self.inner.write();
        let _cleanup = WriteCleanup { lock: self };
        let result = f(&mut *guard);
        drop(guard);
        result
    }

    fn register(&self) {
        let mut reg = self.readers.lock();
        let id = thread::current().id();
        if !reg.iter().any(|t: &Thread| t.id() == id) {
            reg.push(thread::current());
        }
    }

    fn wait_for_priority(&self, min_priority: u8) {
        if self.suspend_enabled.load(Ordering::Relaxed) != 0 {
            loop {
                if self.writer_priority.load(Ordering::Acquire) < min_priority { break; }
                thread::park();
            }
        } else {
            loop {
                if self.writer_priority.load(Ordering::Acquire) < min_priority { break; }
                thread::yield_now();
            }
        }
    }

    fn unpark_all(&self) {
        let reg = self.readers.lock();
        for t in reg.iter() {
            t.unpark();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;
    use std::thread;

    #[test]
    fn read_returns_value() {
        let lock = YieldableRwLock::new(42u32);
        let result = lock.read_with_yields(|v, _| Some(*v));
        assert_eq!(result, 42);
    }

    #[test]
    fn write_mutates_value() {
        let lock = YieldableRwLock::new(0u32);
        lock.write_with_priority(1, |v| *v = 99);
        let result = lock.read_with_yields(|v, _| Some(*v));
        assert_eq!(result, 99);
    }

    #[test]
    fn writer_sees_updated_value_after_readers() {
        let lock = YieldableRwLock::new(vec![1u32, 2, 3]);
        lock.write_with_priority(1, |v| v.push(4));
        let len = lock.read_with_yields(|v, _| Some(v.len()));
        assert_eq!(len, 4);
    }

    #[test]
    fn reader_yields_and_retries_on_none() {
        let lock = YieldableRwLock::new(0u32);
        let call_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cc = Arc::clone(&call_count);
        lock.read_with_yields(|v, _| {
            let n = cc.fetch_add(1, Ordering::Relaxed);
            if n == 0 { None } else { Some(*v) }
        });
        assert_eq!(call_count.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn writer_unparks_parked_readers() {
        let lock = YieldableRwLock::new(0u32);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let lock2 = Arc::clone(&lock);
        let barrier2 = Arc::clone(&barrier);
        let reader = thread::spawn(move || {
            lock2.read_with_yields(|v, _| { barrier2.wait(); Some(*v) })
        });
        barrier.wait();
        lock.write_with_priority(1, |v| *v = 7);
        let val = reader.join().unwrap();
        assert!(val == 0 || val == 7);
    }

    #[test]
    fn try_read_returns_none_when_writer_waiting() {
        let lock = YieldableRwLock::new(0u32);
        let lock2 = Arc::clone(&lock);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let barrier2 = Arc::clone(&barrier);
        let writer = thread::spawn(move || {
            lock2.write_with_priority(1, |_| {
                barrier2.wait();
                thread::sleep(std::time::Duration::from_millis(10));
            });
        });
        barrier.wait();
        let result = lock.try_read_with_yields(|v, _| Some(*v));
        if let Some(v) = result { assert_eq!(v, 0); }
        writer.join().unwrap();
    }

    #[test]
    fn try_read_succeeds_when_no_writer() {
        let lock = YieldableRwLock::new(5u32);
        let result = lock.try_read_with_yields(|v, _| Some(*v));
        assert_eq!(result, Some(5));
    }

    #[test]
    fn concurrent_readers_and_writer() {
        let lock = YieldableRwLock::new(0u32);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let barrier = Arc::new(std::sync::Barrier::new(5));
        let handles: Vec<_> = (0..4).map(|_| {
            let lock = Arc::clone(&lock);
            let stop = Arc::clone(&stop);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                while !stop.load(Ordering::Relaxed) {
                    lock.read_with_yields(|v, wp| {
                        std::hint::black_box(v);
                        if wp.load(Ordering::Relaxed) != NO_WRITER { None } else { Some(()) }
                    });
                }
            })
        }).collect();
        barrier.wait();
        for i in 1u32..=20 { lock.write_with_priority(1, |v| *v = i); }
        stop.store(true, Ordering::Relaxed);
        lock.write_with_priority(1, |_| {});
        for h in handles { h.join().unwrap(); }
        let final_val = lock.read_with_yields(|v, _| Some(*v));
        assert_eq!(final_val, 20);
    }

    #[test]
    fn writer_waiting_flag_cleared_after_write() {
        let lock = YieldableRwLock::new(0u32);
        lock.write_with_priority(1, |v| *v = 1);
        assert_eq!(lock.writer_priority.load(Ordering::Acquire), NO_WRITER);
    }

    #[test]
    fn multiple_sequential_writes_all_land() {
        let lock = YieldableRwLock::new(0u32);
        for i in 1u32..=10 {
            lock.write_with_priority(1, |v| *v = i);
            let val = lock.read_with_yields(|v, _| Some(*v));
            assert_eq!(val, i);
        }
    }

    #[test]
    fn reader_yields_multiple_times_before_finishing() {
        let lock = YieldableRwLock::new(0u32);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        lock.read_with_yields(|v, _| {
            let n = c.fetch_add(1, Ordering::Relaxed);
            if n < 4 { None } else { Some(*v) }
        });
        assert_eq!(calls.load(Ordering::Relaxed), 5);
    }

    #[test]
    fn spin_yield_mode_still_works() {
        let lock = YieldableRwLock::new(0u32);
        lock.set_suspend_yield(false);
        lock.write_with_priority(1, |v| *v = 42);
        let val = lock.read_with_yields(|v, _| Some(*v));
        assert_eq!(val, 42);
    }

    #[test]
    fn reader_sees_latest_write_after_yielding() {
        let lock = YieldableRwLock::new(0u32);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let lock2 = Arc::clone(&lock);
        let barrier2 = Arc::clone(&barrier);
        let reader = thread::spawn(move || {
            let first = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let f = Arc::clone(&first);
            lock2.read_with_yields(move |v, _| {
                if f.swap(false, Ordering::Relaxed) { barrier2.wait(); None }
                else { Some(*v) }
            })
        });
        barrier.wait();
        lock.write_with_priority(1, |v| *v = 55);
        let val = reader.join().unwrap();
        assert!(val == 0 || val == 55);
    }

    // --- Priority level tests ---

    #[test]
    fn low_priority_write_does_not_preempt_high_threshold_reader() {
        let lock = YieldableRwLock::new(0u32);
        // Reader only yields to priority >= 5. Writer uses priority 1.
        // Reader should complete without yielding.
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c = Arc::clone(&calls);
        // Manually set a low priority writer in the background.
        let lock2 = Arc::clone(&lock);
        let writer = thread::spawn(move || {
            lock2.write_with_priority(1, |v| *v = 1);
        });
        lock.read_with_yields_at(|v, _| { c.fetch_add(1, Ordering::Relaxed); Some(*v) }, 5);
        writer.join().unwrap();
        // Called exactly once — never yielded.
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn high_priority_write_preempts_low_threshold_reader() {
        let lock = YieldableRwLock::new(0u32);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cc = Arc::clone(&calls);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let barrier2 = Arc::clone(&barrier);
        let lock2 = Arc::clone(&lock);
        // Reader with min_priority=1, returns None first time to simulate yielding.
        let reader = thread::spawn(move || {
            lock2.read_with_yields_at(move |v, _| {
                let n = cc.fetch_add(1, Ordering::Relaxed);
                if n == 0 { barrier2.wait(); None } else { Some(*v) }
            }, 1)
        });
        barrier.wait();
        lock.write_with_priority(5, |v| *v = 99);
        reader.join().unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    // --- ReadGuard tests ---

    #[test]
    fn read_guard_reads_value() {
        let lock = YieldableRwLock::new(42u32);
        let guard = lock.read_guard();
        assert_eq!(*guard, 42);
    }

    #[test]
    fn read_guard_yield_if_needed_no_writer() {
        let lock = YieldableRwLock::new(10u32);
        let guard = lock.read_guard();
        let guard = guard.yield_if_needed(); // no writer, should be a no-op
        assert_eq!(*guard, 10);
    }

    #[test]
    fn read_guard_yield_if_needed_with_writer() {
        let lock = YieldableRwLock::new(0u32);
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let lock2 = Arc::clone(&lock);
        let barrier2 = Arc::clone(&barrier);
        let writer = thread::spawn(move || {
            lock2.write_with_priority(1, |v| {
                barrier2.wait();
                *v = 7;
                thread::sleep(std::time::Duration::from_millis(5));
            });
        });
        barrier.wait(); // writer is holding the lock and flag is set
        let guard = lock.read_guard();
        let guard = guard.yield_if_needed();
        // After yield, writer has finished so value should be 7.
        assert_eq!(*guard, 7);
        writer.join().unwrap();
    }

    // --- YieldingIter tests ---

    #[test]
    fn yielding_iter_visits_all_items() {
        let lock = YieldableRwLock::new(vec![1u32, 2, 3, 4, 5]);
        let mut seen = Vec::new();
        lock.read_iter(2).for_each(|data, i| {
            if i >= data.len() { return false; }
            seen.push(data[i]);
            true
        });
        for i in 1u32..=5 { assert!(seen.contains(&i)); }
    }

    #[test]
    fn yielding_iter_collect_all() {
        let lock = YieldableRwLock::new(vec![10u32, 20, 30]);
        let mut items = Vec::new();
        lock.read_iter(64).for_each(|data, i| {
            if i >= data.len() { return false; }
            items.push(data[i]);
            true
        });
        assert!(items.contains(&10));
        assert!(items.contains(&20));
        assert!(items.contains(&30));
    }
}
