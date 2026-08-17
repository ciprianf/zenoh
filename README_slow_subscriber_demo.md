# Slow-subscriber isolation demo

This branch demonstrates how a slow subscriber (WiFi) degrades a fast subscriber (wired) and the
publisher when both receive the same topic through a zenoh router.

Related issue: [eclipse-zenoh/zenoh#2258](https://github.com/eclipse-zenoh/zenoh/issues/2258)
(the `Drop` policy cannot deliver large messages without raising `max_wait_before_drop_fragments`,
and raising it causes the coupling shown here).

## Components

- `examples/examples/z_pub_rate.rs`: publishes a fixed-size payload at a fixed rate with
  `CongestionControl::Drop`. It prints the achieved rate and the longest single `put` every second.
- `examples/examples/z_sub_rate.rs`: prints the receive rate, MB/s, and skipped sequence numbers
  every second. Use `--quiet` to suppress the per-message lines.

Both examples always disable multicast scouting. All traffic goes through the router.

## Topology

```
workstation (wired)                      laptop (WiFi)
  z_pub_rate --tcp--> zenohd --tcp--> z_sub_rate   (slow, congested)
                        |
                        +----tcp----> z_sub_rate   (fast, local)
```

## Build

```bash
cargo build --release -p zenohd
cargo build --release -p zenoh-examples --example z_pub_rate --example z_sub_rate
```

## Run

The publish rate must oversubscribe the WiFi link. 2 MB at 60 Hz is 960 Mbit/s.
Measure the real link first with `iperf3 -R` and shape it down if it is too fast (see below).

Workstation (replace `<WS_IP>` with its LAN IP):

```bash
CFG='transport/link/tx/queue/congestion_control/drop/max_wait_before_drop_fragments:500000'

./target/release/zenohd -l tcp/0.0.0.0:7447 --cfg="$CFG"

./target/release/examples/z_pub_rate -m client -e tcp/127.0.0.1:7447 \
  --rate 60 --payload-size 2000000 --cfg="$CFG"

./target/release/examples/z_sub_rate -m client -e tcp/127.0.0.1:7447 --quiet
```

Laptop (WiFi):

```bash
./target/release/examples/z_sub_rate -m client -e tcp/<WS_IP>:7447 --quiet
```

Let the wired subscriber stabilize at the full rate. Then start the laptop subscriber and watch the
wired subscriber and the publisher degrade.

## Why `max_wait_before_drop_fragments: 500000`

The value is microseconds, so 500 ms. It matches the value our robots use in production.

We raised this limit to push large fragmented messages over slow WiFi. A large message only
arrives if every fragment gets a TX batch. A generous deadline lets the sender wait for the slow
link to free batches instead of dropping the message halfway.

The side effect is the coupling this demo shows. The router routes a message to all subscribers on
the RX thread of the publisher connection. With a 500 ms budget, that thread crawls through all
fragments at the slow link pace and blocks for hundreds of ms per message. While it is blocked, it
forwards nothing to the fast subscriber, and TCP backpressure slows the publisher itself.

With the zenoh default of 50 ms the router drops a congested message after a few ms instead. The
slow subscriber starves, but the fast subscriber and the publisher stay almost unaffected. Run the
demo without `--cfg` to see this contrast.

## Shaping the WiFi link

Real WiFi near the router can reach 550 Mbit/s. Reproducing severe coupling needs a high
oversubscription ratio, so limit the laptop link:

```bash
sudo wondershaper -a wlp2s0 -d 100000   # 100 Mbit/s download, units are Kbit/s
sudo wondershaper -c -a wlp2s0          # clear
```

Wondershaper rules do not survive a reboot and disappear silently. Verify before every run:

```bash
tc qdisc show dev wlp2s0
```

## Verifying real congestion

On the workstation, check the TCP queue toward the laptop while publishing:

```bash
ss -tin dst <LAPTOP_IP>
```

A multi-MB `Send-Q` and a growing `sndbuf_limited` share confirm backpressure. If `Send-Q` stays
near zero, the link is not saturated and no coupling can appear.

## Measured reference results (2026-08-17)

Unshaped 550 Mbit/s WiFi, 2 MB at 60 Hz, laptop joins mid-run:

| Router + pub config | Laptop sub | Wired sub | Publisher |
| --- | --- | --- | --- |
| default (50 ms) | ~35 Hz, 20-30 skipped/s | 60 Hz, small jitter | 60 Hz, put spikes ~15 ms |
| 500 ms fragments | ~35 Hz | oscillates 49-66 Hz | dips to ~52 Hz, puts up to 73 ms |

A slower (shaped) link amplifies the 500 ms coupling further.
