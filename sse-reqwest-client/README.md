# sse-reqwest-client

[![Documentation](https://docs.rs/sse-reqwest-client/badge.svg)](https://docs.rs/sse-reqwest-client)
[![Latest version](https://img.shields.io/crates/v/sse-reqwest-client.svg)](https://crates.io/crates/sse-reqwest-client)

A robust, auto-reconnecting Server-Sent Events (SSE) client built on top of
`reqwest`.

This crate provides a high-level, ergonomic API for consuming SSE streams. It
implements standard
[WHATWG SSE](https://html.spec.whatwg.org/multipage/server-sent-events.html)
behaviors out of the box, including automatic network reconnections, handling
`Last-Event-ID` tracking, and the recommended exponential backoff.

## Features

- **Ergonomic API:** Use the `.into_event_source()` extension trait to turn any
  `reqwest::RequestBuilder` into a stream of events instantly.
- **Standards Compliant:** Automatically handles `text/event-stream` validation,
  strictly adheres to HTTP closure rules, and attaches `Last-Event-ID` headers
  upon reconnection.
- **Auto-Reconnection:** Seamlessly recovers from dropped network connections
  and clean EOFs without losing your place in the stream.
- **Transient Error Recovery:** Includes opt-in support for automatically
  retrying recoverable proxy or server errors (e.g., 502, 503, 504, 429).
- **Smart Backoff:** Implements exponential backoff with jitter, automatically
  adapting to the delays requested by the server via `retry` events.
- **Bounded Memory:** A configurable per-event payload limit caps how much a
  hostile or malfunctioning server can make the client buffer. Oversized events
  are dropped and reported as `SseEvent::Discarded` without interrupting the
  connection, so one bad event can't end a long-lived subscription — or, with
  `fail_on_oversized_event(true)`, treated as a fatal error instead.

## Usage

Add this to your `Cargo.toml`:

```toml
[dependencies]
sse-reqwest-client = "0.5"
```

### Quick Start

The easiest way to start listening to events is via the `RequestBuilderExt`
trait:

```rust,no_run
use futures_util::StreamExt;
use sse_reqwest_client::{RequestBuilderExt, SseEvent};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();

    // Convert a standard reqwest request into an EventSource
    let mut stream = client.get("https://example.com/api/events")
        .into_event_source();

    while let Some(event) = stream.next().await {
        match event? {
            SseEvent::Open => println!("Connection established!"),
            SseEvent::Message(msg) => {
                println!("Received event: {}", msg.event);
                println!("Payload: {}", msg.data);
            }
            SseEvent::Error(err) => {
                eprintln!("Connection dropped, attempting to reconnect: {}", err);
            }
            SseEvent::Discarded(err) => {
                // One event exceeded `max_payload_size` and was dropped. The
                // connection is still open; the stream carries on from the next event.
                eprintln!("Skipped an oversized event: {}", err);
            }
        }
    }

    Ok(())
}
```

### Advanced Configuration

If you need to configure payload limits, custom backoff strategies, or enable
transient error retries, use the `EventSourceBuilder`:

```rust,no_run
use std::{num::NonZeroUsize, time::Duration};

use sse_reqwest_client::{RequestBuilderExt, SseRetryConfig};

let client = reqwest::Client::new();

let mut stream = client
    .get("https://example.com/api/events")
    .into_event_source_builder()
    .retry_transient_errors(true) // Automatically retry on 502/503/504
    .initial_reconnection_time(Duration::from_secs(5))
    .max_payload_size(NonZeroUsize::new(1024 * 1024).unwrap()) // 1MB limit
    .retry_config(
        SseRetryConfig::new()
            .with_max_retries(10)
            .with_max_backoff_ms(30_000),
    )
    .build();
```

`SseRetryConfig` is `#[non_exhaustive]`, so start from `new()` (or `disabled()`)
and chain the `with_*` methods, or assign to its public fields directly. Its
`successful_connection_ms` decides how long a connection must survive before the
attempt counter resets; it is used as given, so keep it at or above
`max_backoff_ms`. A threshold shorter than the longest backoff lets a connection
that dies right after each retry reset the counter forever, quietly making
`max_retries` unreachable.

### Oversized Events

By default an event larger than `max_payload_size` is dropped and surfaced as
`SseEvent::Discarded`, leaving the connection open — exactly one event is lost
and the stream carries on from the next one. If losing an event is not something
your application can continue past, opt into treating it as fatal:

```rust,no_run
# use std::num::NonZeroUsize;
use sse_reqwest_client::RequestBuilderExt;

let client = reqwest::Client::new();

let mut stream = client
    .get("https://example.com/api/events")
    .into_event_source_builder()
    .max_payload_size(NonZeroUsize::new(1024 * 1024).unwrap())
    .fail_on_oversized_event(true)
    .build();
```

The stream then closes and yields `Err(Error::PayloadTooLarge)` instead, and
`SseEvent::Discarded` is never emitted. Prefer this over escalating `Discarded`
by hand in a stream combinator: doing it by hand produces an `Err` while the
`EventSource` is still open, whereas the flag closes it first.

Note that reconnecting after this replays the oversized event — the decoder
rolls its `id:` back to the last _delivered_ event, so a replaying server
rewinds to before it. Recover by rebuilding with a larger limit and the saved
`last_event_id()`, not by calling `force_reconnect()`.

## Important Note on Timeouts

When configuring your `reqwest::Client`, **do not use
`reqwest::ClientBuilder::timeout()`**. That method enforces a strict time limit
on the _entire lifespan_ of the HTTP request, which will forcefully terminate
your persistent SSE stream.

Instead, to handle dead sockets, use TCP Keepalive:

```rust,ignore
let client = reqwest::Client::builder()
    .tcp_keepalive(std::time::Duration::from_secs(15))
    .build()?;
```
