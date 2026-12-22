//! Spawning and timers, chosen per target.
//!
//! The client asks a runtime for three things: run a task in the background,
//! sleep, and put a deadline on a future. Natively all three are tokio's. It
//! also asks the wall clock what time it is, which natively is `SystemTime`.
//!
//! In a browser none of them are. Tokio's timer is not implemented for
//! `wasm32-unknown-unknown` — tokio's own suite marks `Instant::now()`, and
//! even *building* a current-thread runtime with the `time` feature enabled,
//! `#[should_panic]` there — and its multi-threaded scheduler has no threads to
//! run on. Enabling tokio's `time` for wasm would therefore produce a library
//! that links and then panics on the first runtime it constructs.
//!
//! What a page does have is an event loop, and the Bluetooth layer already
//! speaks to it: [`crate::ble`] provides a task spawner and a timer on it, from
//! whichever `webbluetooth-wasm` version is selected. Both are already linked
//! into a wasm build of this crate, so routing onto them costs no new
//! dependency, and this file names no `webbluetooth` version.
//!
//! The wall clock is the one thing neither has. `SystemTime::now()` is std's
//! "unsupported" stub on `wasm32-unknown-unknown` and panics, and the shim has
//! no clock operation, so on wasm the time comes from the page as an import —
//! see [`now_ms`].
//!
//! The two implementations present the same functions, so the call sites in
//! [`crate::mendi_client`] and [`crate::parse`] read identically on either
//! target.

use std::future::Future;
// `Duration` is arithmetic over a pair of integers and is available everywhere.
// `Instant` is the part that needs a clock, and the part wasm does not have.
use std::time::Duration;

/// A deadline passed before the future produced a value.
///
/// Its own type rather than `tokio::time::error::Elapsed`, so that a wasm build
/// need not enable tokio's `time` feature — the feature whose mere presence
/// panics there.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

impl std::fmt::Display for Elapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("deadline elapsed")
    }
}

impl std::error::Error for Elapsed {}

// ── Native ────────────────────────────────────────────────────────────────────

/// Run `task` in the background, discarding its handle.
///
/// Nothing here joins a spawned task: each one owns a channel sender and ends
/// when its stream closes, which is also how the receiver learns it ended.
#[cfg(not(target_arch = "wasm32"))]
pub fn spawn(task: impl Future<Output = ()> + Send + 'static) {
    tokio::spawn(task);
}

// Natively only the simulator sleeps; the client itself never does.
#[cfg(not(target_arch = "wasm32"))]
#[cfg_attr(not(feature = "simulate"), allow(dead_code))]
pub async fn sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

#[cfg(not(target_arch = "wasm32"))]
pub fn now_ms() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs_f64() * 1000.0)
        .unwrap_or(0.0)
}

#[cfg(not(target_arch = "wasm32"))]
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    tokio::time::timeout(duration, future)
        .await
        .map_err(|_| Elapsed)
}

// ── Browser ───────────────────────────────────────────────────────────────────
//
// The page's executor and timer are the Bluetooth layer's (see
// `crate::ble`), because they are the selected `webbluetooth-wasm` version's
// own: the copy whose event loop the BLE calls are settled on.

/// Run `task` on the page's event loop.
///
/// No `Send` bound, and none to add: a page has one thread, and the Web
/// Bluetooth objects these tasks hold are not `Send` to begin with.
#[cfg(target_arch = "wasm32")]
pub fn spawn(task: impl Future<Output = ()> + 'static) {
    crate::ble::spawn_local(task);
}

#[cfg(target_arch = "wasm32")]
pub async fn sleep(duration: Duration) {
    crate::ble::sleep(duration).await;
}

#[cfg(target_arch = "wasm32")]
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    use std::task::Poll;

    // Whichever finishes first; the other is dropped on return, which for the
    // timer means its pending call is deregistered. A `setTimeout` already
    // scheduled still fires, and settles a token nobody is waiting on.
    let mut future = std::pin::pin!(future);
    let mut deadline = std::pin::pin!(sleep(duration));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(value) = future.as_mut().poll(cx) {
            return Poll::Ready(Ok(value));
        }
        match deadline.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(Elapsed)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

// The page's clock. A page loading this crate supplies it alongside the
// shim's imports, as `mendi: { mendi_now_ms: () => Date.now() }`; leaving it
// out fails instantiation with the missing import named, rather than stamping
// every reading with a made-up time.
#[cfg(target_arch = "wasm32")]
#[link(wasm_import_module = "mendi")]
unsafe extern "C" {
    fn mendi_now_ms() -> f64;
}

/// Milliseconds since the Unix epoch, from the page's `Date.now()`.
#[cfg(target_arch = "wasm32")]
pub fn now_ms() -> f64 {
    unsafe { mendi_now_ms() }
}
