//
// Copyright (c) 2023 ZettaScale Technology
//
// This program and the accompanying materials are made available under the
// terms of the Eclipse Public License 2.0 which is available at
// http://www.eclipse.org/legal/epl-2.0, or the Apache License, Version 2.0
// which is available at https://www.apache.org/licenses/LICENSE-2.0.
//
// SPDX-License-Identifier: EPL-2.0 OR Apache-2.0
//
// Contributors:
//   ZettaScale Zenoh Team, <zenoh@zettascale.tech>
//

//! Deterministic reproduction of the zenoh-ext 1.9.0 `AdvancedSubscriber` deadlock,
//! isolated to the `zenoh_util::Timer` primitive it misuses.
//!
//! In `AdvancedSubscriber` (1.9.0):
//!   - the sample-delivery callback locks `statesref` and, still holding it, calls
//!     `spawn_periodic_queries!` -> `Timer::add(..)` (a BLOCKING send on a size-1 channel).
//!   - the timer's own task runs `PeriodicQuery::run`, which needs `statesref`.
//! If the timer task is blocked acquiring `statesref` it cannot drain the size-1 channel,
//! so `Timer::add` (holding `statesref`) blocks forever -> deadlock.
//!
//! This example recreates exactly that cycle with a plain shared mutex `state`.
//! Run: cargo run -p zenoh-util --example timer_deadlock
//! On 1.9.0 it prints "DEADLOCK CONFIRMED" and exits 17; on `main` it completes cleanly.

use std::{
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use async_trait::async_trait;
use zenoh_util::{Timed, TimedEvent, Timer};

/// Mirrors `PeriodicQuery::run`: a timed event whose `run` takes the shared state lock.
struct LockingEvent {
    state: Arc<Mutex<u64>>,
    entered: Arc<AtomicU64>,
    completed: Arc<AtomicU64>,
}

#[async_trait]
impl Timed for LockingEvent {
    async fn run(&mut self) {
        self.entered.fetch_add(1, Ordering::SeqCst);
        let mut g = self.state.lock().unwrap(); // == zlock!(statesref)
        *g += 1;
        self.completed.fetch_add(1, Ordering::SeqCst);
    }
}

fn new_event(
    state: &Arc<Mutex<u64>>,
    entered: &Arc<AtomicU64>,
    completed: &Arc<AtomicU64>,
) -> TimedEvent {
    TimedEvent::periodic(
        Duration::from_millis(1),
        LockingEvent {
            state: state.clone(),
            entered: entered.clone(),
            completed: completed.clone(),
        },
    )
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let timer = Timer::new(false);
    let state = Arc::new(Mutex::new(0u64));
    let entered = Arc::new(AtomicU64::new(0));
    let completed = Arc::new(AtomicU64::new(0));

    // Arm a periodic event that needs `state` (one "per-source periodic query").
    timer.add(new_event(&state, &entered, &completed));

    // Warm up: while `state` is free, run()s complete fine.
    std::thread::sleep(Duration::from_millis(50));
    println!(
        "warmup: run() entered={} completed={} (healthy: both >0 and equal)",
        entered.load(Ordering::SeqCst),
        completed.load(Ordering::SeqCst)
    );

    // Watchdog so a hang is reported instead of blocking forever.
    let progressed = Arc::new(AtomicBool::new(false));
    {
        let (progressed, entered, completed) =
            (progressed.clone(), entered.clone(), completed.clone());
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(5));
            if !progressed.load(Ordering::SeqCst) {
                eprintln!("\n*** DEADLOCK CONFIRMED (zenoh-ext 1.9.0 Timer pattern) ***");
                eprintln!(
                    "timer task: run() entered={}, completed={}  <-- stuck acquiring `state`",
                    entered.load(Ordering::SeqCst),
                    completed.load(Ordering::SeqCst)
                );
                eprintln!("main: blocked in Timer::add (size-1 channel full) while holding `state`");
                std::process::exit(17);
            }
        });
    }

    // === Reproduce `sub_callback`: hold `state`, then Timer::add under the lock. ===
    let guard = state.lock().unwrap();
    let entered_before = entered.load(Ordering::SeqCst);
    // Timer task now enters run() and blocks on `state` (we hold it).
    std::thread::sleep(Duration::from_millis(100));
    println!(
        "holding `state`: run() entered {} more time(s), completed 0 more (blocked on our lock)",
        entered.load(Ordering::SeqCst) - entered_before
    );

    // Still holding `state`, add events (== spawn_periodic_queries! -> Timer::add).
    // The timer task can't drain the size-1 channel, so the 2nd add blocks forever.
    for i in 1..=4u64 {
        println!("Timer::add #{i} while holding `state` ...");
        timer.add(new_event(&state, &entered, &completed));
        println!("Timer::add #{i} returned");
    }

    progressed.store(true, Ordering::SeqCst);
    drop(guard);
    println!("completed without deadlock (expected on `main`, NOT on 1.9.0)");
}
