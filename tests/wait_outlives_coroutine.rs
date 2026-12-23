//! A wait's bookkeeping must not outlive what it points at.
//!
//! Short connections end right after an io wait: the event resumes the coroutine on another worker, it finishes and
//! frees its local data while the first worker is still registering that wait for cancellation. No timeouts here.
//! Before the cancel data was lent by an owning guard this corrupted the heap: seen in seconds under
//! AddressSanitizer, and now and then as an abort or a SIGSEGV without it. A process of its own: it needs many workers.
#![cfg(target_os = "linux")] // on macOS a connect under this load can report EINPROGRESS, with or without the fixes

use std::io::{Read, Write};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use may::net::{TcpListener, TcpStream};

#[test]
fn short_connections_end_during_an_io_wait() {
    const CLIENTS: usize = 100;
    static LIVE: AtomicUsize = AtomicUsize::new(0);
    static ANSWERED: AtomicUsize = AtomicUsize::new(0);
    static FAILED: AtomicUsize = AtomicUsize::new(0);
    may::config().set_workers(16).set_stack_size(0x4000);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    may::go!(move || {
        for s in listener.incoming() {
            let mut s = s.unwrap();
            may::go!(move || {
                let mut buf = [0u8; 64];
                if let Ok(n @ 1..) = s.read(&mut buf) {
                    let _ = s.write_all(&buf[..n]);
                }
            });
        }
    });

    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(20) {
        while LIVE.load(Ordering::Relaxed) < CLIENTS {
            LIVE.fetch_add(1, Ordering::Relaxed);
            may::go!(move || {
                let answer = TcpStream::connect(addr).and_then(|mut s| {
                    s.write_all(b"ping")?;
                    let mut got = Vec::new();
                    s.read_to_end(&mut got).map(|_| got)
                });
                match answer {
                    Ok(got) if got == b"ping" => ANSWERED.fetch_add(1, Ordering::Relaxed),
                    _ => FAILED.fetch_add(1, Ordering::Relaxed),
                };
                LIVE.fetch_sub(1, Ordering::Relaxed);
            });
        }
        std::thread::sleep(Duration::from_micros(500));
    }

    // every request is answered: none may still be waiting
    let drain = Instant::now();
    while LIVE.load(Ordering::Relaxed) > 0 && drain.elapsed() < Duration::from_secs(10) {
        std::thread::sleep(Duration::from_millis(10));
    }
    let (answered, failed) = (
        ANSWERED.load(Ordering::Relaxed),
        FAILED.load(Ordering::Relaxed),
    );
    assert_eq!(LIVE.load(Ordering::Relaxed), 0, "requests never answered");
    assert!(answered > 0);
    assert_eq!(failed, 0, "{answered} answered");
}
