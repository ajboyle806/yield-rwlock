# yield-rwlock

A write-preferential `RwLock` wrapper for Rust that lets readers cooperatively
yield to waiting writers instead of making them sit through a full traversal.

The problem this solves: `parking_lot`'s `RwLock` is already write-preferring
in the sense that queued writers block new readers, but if your readers hold the
lock across a long loop (say, iterating a large buffer), the writer still has to
wait for the current pass to finish. `YieldableRwLock` lets readers check in at
intervals and step aside early when a writer is queued.

## How it works

Readers pass a closure to `read_with_yields`. Inside that closure, return `None`
at any checkpoint to release the lock early. The wrapper parks the thread, waits
for the writer to finish, then reacquires and reruns the closure.

Writers call `write_with_priority`, which sets a flag, wakes any parked readers
so they drop their locks, acquires the write lock, then clears the flag and wakes
readers again when done.

## Usage

```rust
use yield_rwlock::YieldableRwLock;

let lock = YieldableRwLock::new(my_data);

// Reader — yields to writer every 256 iterations
lock.read_with_yields(|data, writer_waiting| {
    for (i, item) in data.iter().enumerate() {
        process(item);
        if i % 256 == 0 && writer_waiting.load(Ordering::Acquire) {
            return None; // yield to writer
        }
    }
    Some(())
});

// Writer — gets priority over queued readers
lock.write_with_priority(|data| {
    data.push(new_item);
});
```

If you want to skip the read entirely when a writer is waiting rather than
parking, use `try_read_with_yields`. It returns `None` immediately if the flag
is set. This is a best-effort hint — see the doc comment for the race caveat.

## Configuration

```rust
// Switch between thread::park (default) and thread::yield_now.
// Parking is generally better; spin-yield is useful for benchmarking.
lock.set_suspend_yield(false);
```

## Benchmark

Running on an 8MB buffer with 8 concurrent readers:

```
Baseline (no yield):  avg writer wait = ~2ms
YieldableRwLock:      avg writer wait = ~10µs
```

Results vary by hardware and checkpoint interval. Run `cargo run --release` to
benchmark on your machine.

## Caveats

- The closure passed to `read_with_yields` may be called more than once. It must
  be safe to restart — read-only traversals are fine, side-effectful ones need
  care.
- Thread handles are kept in a registry for unparking. Handles from exited
  threads stay in the list indefinitely (unparking a dead thread is a no-op).
  High thread churn workloads may want to call a deregister method on exit —
  not yet implemented.
