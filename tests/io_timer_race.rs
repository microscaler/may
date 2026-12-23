//! Io timeouts that fire while the same wait is being ended by an event.
//!
//! The coroutine's worker disarms the timer (`fast_schedule`) while the thread that owns the socket's timer list pops
//! it. Before the timer list was made safe for that, this panicked within seconds ("Node value is None"), which
//! killed a scheduler thread, or corrupted the heap. A process of its own: it needs many workers.
#![cfg(all(unix, feature = "io_timeout"))]

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use may::net::{TcpListener, TcpStream};

#[test]
fn io_timeouts_race_with_events() {
    static PANICS: AtomicUsize = AtomicUsize::new(0);
    std::panic::set_hook(Box::new(|info| {
        PANICS.fetch_add(1, Ordering::SeqCst);
        eprintln!("{info}");
    }));
    may::config().set_workers(16).set_stack_size(0x4000);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    may::go!(move || {
        for s in listener.incoming() {
            let mut s = s.unwrap();
            s.set_nodelay(true).unwrap();
            may::go!(move || {
                let mut buf = [0u8; 64];
                let mut n = 0u32;
                while let Ok(len @ 1..) = s.read(&mut buf) {
                    n += 1;
                    if n % 2 == 0 {
                        // about the client's timeout
                        may::coroutine::sleep(Duration::from_millis(1));
                    }
                    if s.write_all(&buf[..len]).is_err() {
                        return;
                    }
                }
            });
        }
    });

    let stop = Arc::new(AtomicBool::new(false));
    let alive: Vec<_> = (0..400).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let clients: Vec<_> = alive
        .iter()
        .cloned()
        .map(|rounds| {
            let stop = stop.clone();
            may::go!(move || {
                while !stop.load(Ordering::Relaxed) {
                    let Ok(mut s) = TcpStream::connect(addr) else {
                        may::coroutine::sleep(Duration::from_millis(5));
                        continue;
                    };
                    let timeout = Some(Duration::from_millis(1));
                    s.set_read_timeout(timeout).unwrap();
                    s.set_write_timeout(timeout).unwrap();
                    let mut buf = [0u8; 64];
                    for _ in 0..500 {
                        rounds.fetch_add(1, Ordering::Relaxed);
                        if s.write_all(b"ping").is_err() || !matches!(s.read(&mut buf), Ok(1..)) {
                            break;
                        }
                    }
                }
            })
        })
        .collect();

    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(15) && PANICS.load(Ordering::SeqCst) == 0 {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert_eq!(
        PANICS.load(Ordering::SeqCst),
        0,
        "a scheduler thread panicked"
    );

    // every wait has a 1 ms timeout: a client that makes no more rounds lost its wait for ever
    let before: Vec<_> = alive.iter().map(|r| r.load(Ordering::Relaxed)).collect();
    std::thread::sleep(Duration::from_secs(10));
    let stuck = alive
        .iter()
        .zip(&before)
        .filter(|(now, before)| now.load(Ordering::Relaxed) == **before)
        .count();
    assert_eq!(stuck, 0, "clients whose io wait never ended");
    stop.store(true, Ordering::Relaxed);
    for c in clients {
        c.join().unwrap();
    }
}
