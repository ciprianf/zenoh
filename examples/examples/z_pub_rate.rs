//
// Copyright (c) 2026 ZettaScale Technology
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
//! Publishes a fixed-size payload at a fixed rate with `CongestionControl::Drop`.
//!
//! Each payload starts with a 16-byte header: sequence number (u64 LE) followed by
//! the publish time as nanoseconds since UNIX epoch (u64 LE). `z_sub_rate` uses the
//! header to measure receive rate, gaps, and one-way delay.
//!
//! Every second it prints the achieved publish rate and the longest single `put`,
//! which shows whether a slow subscriber stalls the publisher itself.
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use zenoh::{key_expr::KeyExpr, qos::CongestionControl, Config};
use zenoh_examples::CommonArgs;

#[tokio::main]
async fn main() {
    // Initiate logging
    zenoh::init_log_from_env_or("error");

    let (config, key_expr, rate, payload_size) = parse_args();
    let period = Duration::from_secs_f64(1.0 / rate);

    println!("Opening session...");
    let session = zenoh::open(config).await.unwrap();

    println!(
        "Declaring Publisher on '{key_expr}' ({payload_size} B @ {rate} Hz, CongestionControl::Drop)..."
    );
    let publisher = session
        .declare_publisher(&key_expr)
        .congestion_control(CongestionControl::Drop)
        .await
        .unwrap();

    let mut payload = vec![0u8; payload_size.max(16)];

    let mut interval = tokio::time::interval(period);
    // Do not burst to catch up after a stalled put: the achieved rate must drop instead.
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    println!("Press CTRL-C to quit...");
    let mut seq: u64 = 0;
    let mut window_count: u64 = 0;
    let mut window_max_put = Duration::ZERO;
    let mut window_start = Instant::now();
    loop {
        interval.tick().await;

        let now_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64;
        payload[..8].copy_from_slice(&seq.to_le_bytes());
        payload[8..16].copy_from_slice(&now_ns.to_le_bytes());

        let put_start = Instant::now();
        publisher.put(payload.clone()).await.unwrap();
        window_max_put = window_max_put.max(put_start.elapsed());

        seq += 1;
        window_count += 1;

        let elapsed = window_start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            println!(
                "[pub] {:6.2} Hz (target {rate} Hz) | max put {:7.2} ms | seq {seq}",
                window_count as f64 / elapsed.as_secs_f64(),
                window_max_put.as_secs_f64() * 1e3,
            );
            window_count = 0;
            window_max_put = Duration::ZERO;
            window_start = Instant::now();
        }
    }
}

#[derive(clap::Parser, Clone, PartialEq, Debug)]
struct Args {
    #[arg(short, long, default_value = "demo/rate")]
    /// The key expression to write to.
    key: KeyExpr<'static>,
    #[arg(short, long, default_value = "30.0")]
    /// The publish rate in Hz.
    rate: f64,
    #[arg(short, long, default_value = "2000000")]
    /// The payload size in bytes (min 16).
    payload_size: usize,
    #[command(flatten)]
    common: CommonArgs,
}

fn parse_args() -> (Config, KeyExpr<'static>, f64, usize) {
    let args = Args::parse();
    let mut config: Config = args.common.into();
    // The demo must route all traffic through the router: never scout for direct peers.
    config
        .insert_json5("scouting/multicast/enabled", "false")
        .unwrap();
    (config, args.key, args.rate, args.payload_size)
}
