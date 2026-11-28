use core::time::Duration;

/// The fraction of the computed backoff that jitter may add on top of it. At `1.0` each
/// attempt jitters between its own backoff step and the next — or, once the ceiling
/// constrains the range, from below that step up to the ceiling — wide enough to break up
/// a synchronized herd without overshooting its successor. See
/// [`SseRetryConfig::calculate_backoff_with_factor`] for how the range is applied.
const JITTER_SPREAD: f32 = 1.0;

/// Configuration for exponential backoff and jitter during stream reconnections.
///
/// This crate never acts on these settings itself — it has no connection to retry. The
/// type is the shared policy that reconnecting consumers such as an `EventSource`
/// implement, kept here so it can be constructed, serialized, and reasoned about
/// independently of any particular transport.
///
/// The struct is `#[non_exhaustive]`, so build one from [`new()`](Self::new) (or
/// [`disabled()`](Self::disabled)) and adjust it through the `with_*` methods or by
/// assigning to its public fields:
///
/// ```rust
/// use sse_core::SseRetryConfig;
///
/// let config = SseRetryConfig::new().with_max_retries(5).with_jitter(false);
/// assert_eq!(config.max_retries, 5);
/// ```
#[derive(Debug, Clone, Copy)]
#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
// Missing fields fall back to `new()`, so configs serialized before a field was
// added (e.g. `successful_connection_ms`) still deserialize.
#[cfg_attr(feature = "serde", serde(default))]
#[non_exhaustive]
pub struct SseRetryConfig {
    /// The maximum number of consecutive connection attempts before giving up.
    ///
    /// Counted per *run* of failures: a connection that stays up for
    /// [`successful_connection_ms`](Self::successful_connection_ms) resets the counter,
    /// so this bounds one outage rather than the lifetime of the stream. What it buys in
    /// wall-clock time depends on the rest of this struct — see [`new()`](Self::new) for
    /// the window the defaults produce.
    pub max_retries: u32,
    /// The **upper bound** on the wait between connection attempts, in milliseconds.
    ///
    /// Once the exponential backoff reaches this value it stops growing. With
    /// [`jitter`](Self::jitter) enabled this is a ceiling rather than the delay you will
    /// actually observe: a saturated attempt is drawn from a range that ends here, which
    /// with the default [`min_sleep_ms`](Self::min_sleep_ms) works out to
    /// `[max_backoff_ms / 2, max_backoff_ms]`.
    ///
    /// This bound wins over a server-supplied `retry:` that exceeds it — a server asking
    /// for a longer delay than you have allowed gets clamped down to this range. With
    /// jitter on, a `retry:` above `max_backoff_ms / 2` is already partially overridden,
    /// since the jitter floor stops rising there; see
    /// [`calculate_backoff_with_factor()`](Self::calculate_backoff_with_factor).
    pub max_backoff_ms: u32,
    /// The absolute minimum wait time between connection attempts in milliseconds.
    ///
    /// A hard floor applied both to the server-supplied `retry:` value and to the jitter
    /// range, so a server advertising `retry: 0` cannot make the client hot-loop.
    ///
    /// This floor outranks [`max_backoff_ms`](Self::max_backoff_ms): if it is set higher,
    /// the ceiling is raised to meet it, so every attempt waits exactly `min_sleep_ms`.
    pub min_sleep_ms: u32,
    /// The multiplier applied to the delay after each failed attempt.
    ///
    /// Values below `1.0` (and non-finite ones) disable growth: every attempt then waits
    /// the base delay.
    pub backoff_multiplier: f32,
    /// Whether to apply randomness (jitter) to the reconnect delay.
    ///
    /// When set, the delay is drawn from a range around the computed backoff — starting at
    /// it, or below it once [`max_backoff_ms`](Self::max_backoff_ms) constrains the range —
    /// instead of using it verbatim, so that clients dropped simultaneously by one server restart
    /// do not reconnect in lockstep. It applies from the very first attempt — which is
    /// where a herd is most concentrated. See
    /// [`calculate_backoff_with_factor()`](Self::calculate_backoff_with_factor) for the
    /// range and its rationale.
    pub jitter: bool,
    /// How long a connection must stay up, in milliseconds, before it counts as
    /// successful and resets the consecutive-attempt counter.
    ///
    /// This is what bounds [`max_retries`](Self::max_retries) to a single outage rather
    /// than to the lifetime of the stream. The value is used verbatim; read it through
    /// [`successful_connection_threshold()`](Self::successful_connection_threshold) for a
    /// [`Duration`].
    ///
    /// Setting it below [`max_backoff_ms`](Self::max_backoff_ms) is worth avoiding: an
    /// intermediary that accepts a connection and drops it shortly after — an idle proxy
    /// timeout, a load balancer with a short read timeout — then resets the counter on
    /// every cycle, so `max_retries` is never reached and the consumer reconnects in a
    /// slow loop forever. Nothing enforces this; it is on the caller to pick a threshold
    /// the connection has to genuinely survive.
    pub successful_connection_ms: u32,
}

#[cfg(not(feature = "std"))]
fn pown(mut x: f32, mut n: u32) -> f32 {
    let mut out = 1.0;
    while 0 < n {
        if n & 1 != 0 {
            out *= x;
        }
        x *= x;
        n /= 2;
    }
    out
}

#[cfg(feature = "std")]
fn pown(x: f32, n: u32) -> f32 {
    x.powi(n.min(i32::MAX as _) as _)
}

impl SseRetryConfig {
    /// Creates a new retry configuration with sensible defaults.
    ///
    /// Delays double from the base reconnect time, saturate at one minute, and are
    /// jittered upward by up to one further doubling to prevent thundering herd
    /// scenarios.
    ///
    /// Starting from the SSE spec's suggested 3 second base, that schedule is:
    ///
    /// | attempt | delay range |
    /// | --- | --- |
    /// | 0 | 3s – 6s |
    /// | 1 | 6s – 12s |
    /// | 2 | 12s – 24s |
    /// | 3 | 24s – 48s |
    /// | 4+ | 30s – 60s |
    ///
    /// Across the default 30 attempts that is roughly **21 minutes** of retrying on
    /// average and 27 minutes at worst before the stream gives up — long enough to ride
    /// out a server restart, a laptop suspend, or a tunnel, without a stalled client
    /// retrying into the void forever. Note that a connection which stays up for
    /// [`successful_connection_ms`](Self::successful_connection_ms) resets the attempt
    /// counter, so this window applies per outage rather than for the whole stream.
    ///
    /// # Example
    /// ```rust
    /// use sse_core::SseRetryConfig;
    ///
    /// let config = SseRetryConfig::new();
    /// assert_eq!(config.max_backoff_ms, 60_000);
    /// assert!(config.jitter);
    ///
    /// // The first retry is spread across a range rather than pinned to the 3s
    /// // base, but never fires before the 3s the server asked for.
    /// let earliest = config.calculate_backoff_with_factor(3_000, 0, 0.0).unwrap();
    /// let latest = config.calculate_backoff_with_factor(3_000, 0, 1.0).unwrap();
    /// assert_eq!(earliest.as_millis(), 3_000);
    /// assert_eq!(latest.as_millis(), 6_000);
    /// ```
    #[inline]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_retries: 30,
            max_backoff_ms: 60_000,
            min_sleep_ms: 200,
            backoff_multiplier: 2.0,
            jitter: true,
            successful_connection_ms: 60_000,
        }
    }

    /// Creates a retry configuration that disables all automatic retries.
    #[inline]
    #[must_use]
    pub const fn disabled() -> Self {
        Self {
            max_retries: 0,
            ..Self::new()
        }
    }

    /// Sets the maximum number of consecutive connection attempts before giving up.
    #[inline]
    #[must_use]
    pub const fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.max_retries = max_retries;
        self
    }

    /// Sets the upper bound on the wait between connection attempts, in milliseconds.
    #[inline]
    #[must_use]
    pub const fn with_max_backoff_ms(mut self, max_backoff_ms: u32) -> Self {
        self.max_backoff_ms = max_backoff_ms;
        self
    }

    /// Sets the absolute minimum wait between connection attempts, in milliseconds.
    #[inline]
    #[must_use]
    pub const fn with_min_sleep_ms(mut self, min_sleep_ms: u32) -> Self {
        self.min_sleep_ms = min_sleep_ms;
        self
    }

    /// Sets the multiplier applied to the delay after each failed attempt.
    #[inline]
    #[must_use]
    pub const fn with_backoff_multiplier(mut self, backoff_multiplier: f32) -> Self {
        self.backoff_multiplier = backoff_multiplier;
        self
    }

    /// Sets whether to apply randomness (jitter) to the reconnect delay.
    #[inline]
    #[must_use]
    pub const fn with_jitter(mut self, jitter: bool) -> Self {
        self.jitter = jitter;
        self
    }

    /// Sets how long a connection must stay up before it resets the attempt counter.
    ///
    /// The value is taken as given; see
    /// [`successful_connection_ms`](Self::successful_connection_ms) for why a threshold
    /// below [`max_backoff_ms`](Self::max_backoff_ms) is a poor choice.
    #[inline]
    #[must_use]
    pub const fn with_successful_connection_ms(mut self, successful_connection_ms: u32) -> Self {
        self.successful_connection_ms = successful_connection_ms;
        self
    }

    /// How long a connection must stay up before it resets the attempt counter.
    ///
    /// This is [`successful_connection_ms`](Self::successful_connection_ms) as a
    /// [`Duration`], with no adjustment.
    ///
    /// # Example
    /// ```rust
    /// use core::time::Duration;
    /// use sse_core::SseRetryConfig;
    ///
    /// // The default threshold matches the default backoff ceiling.
    /// let config = SseRetryConfig::new();
    /// assert_eq!(config.successful_connection_threshold(), Duration::from_secs(60));
    ///
    /// // Raising the ceiling does not move the threshold with it.
    /// let config = config.with_max_backoff_ms(300_000);
    /// assert_eq!(config.successful_connection_threshold(), Duration::from_secs(60));
    ///
    /// // Only setting the field does.
    /// let config = config.with_successful_connection_ms(300_000);
    /// assert_eq!(config.successful_connection_threshold(), Duration::from_secs(300));
    /// ```
    #[inline]
    #[must_use]
    pub const fn successful_connection_threshold(&self) -> Duration {
        Duration::from_millis(self.successful_connection_ms as _)
    }

    /// Calculates the delay duration for the next reconnection attempt.
    ///
    /// `jitter_factor` selects a point within the jittered range — `0.0` for the
    /// earliest permitted retry, `1.0` for the latest. Values outside `0.0..=1.0`
    /// (and non-finite ones) are treated as `1.0`. It is ignored unless
    /// [`Self::jitter`] is set.
    ///
    /// The range is `[min(backoff, max_backoff_ms / 2), min(backoff * 2, max_backoff_ms)]`,
    /// with [`Self::min_sleep_ms`] as a further floor. Below half the ceiling that is a
    /// pure upward spread; above it the floor stops tracking the backoff, so a
    /// `reconnect_time_ms` larger than `max_backoff_ms / 2` **may be undercut** — with the
    /// defaults, `retry: 40000` draws attempt 0 from `30s..=60s`. That is deliberate:
    /// holding [`Self::max_backoff_ms`] as a hard ceiling while keeping the jitter range
    /// wide enough to disperse a herd leaves no room above a request that large. The
    /// WHATWG reconnection algorithm treats the reconnection time as a *minimum* — it waits
    /// "a delay equal to the reconnection time", then permits user agents to "optionally,
    /// wait some more" — honoured here only up to `max_backoff_ms / 2`, knowingly.
    ///
    /// Returns [`None`] if the `attempt` count exceeds [`Self::max_retries`].
    ///
    /// Never panics. A config whose [`Self::min_sleep_ms`] exceeds
    /// [`Self::max_backoff_ms`] (reachable through the public fields or a partial
    /// serialized config) treats `min_sleep_ms` as the ceiling too.
    #[must_use]
    pub fn calculate_backoff_with_factor(
        &self,
        reconnect_time_ms: u32,
        attempt: u32,
        jitter_factor: f32,
    ) -> Option<Duration> {
        if self.max_retries <= attempt {
            return None;
        }

        // `min_sleep_ms` is the anti-hot-loop guarantee, so it wins an inverted pair.
        let max_backoff_ms = self.max_backoff_ms.max(self.min_sleep_ms) as f32;
        let base_ms = reconnect_time_ms.max(self.min_sleep_ms) as f32;

        let mut sleep_ms = base_ms;
        if 1.0 <= self.backoff_multiplier && self.backoff_multiplier.is_finite() {
            sleep_ms *= pown(self.backoff_multiplier, attempt);
        }

        // `pown` can overflow to `inf`, and `inf * 0.0` is NaN; both saturate.
        if sleep_ms.is_nan() || max_backoff_ms <= sleep_ms {
            sleep_ms = max_backoff_ms;
        }

        if self.jitter {
            // The ceiling is one spread above the backoff, capped at `max_backoff_ms`;
            // the floor is the backoff, but held at or below `max_backoff_ms / (1 +
            // spread)` on every attempt so the range keeps its full width. That is what
            // can drop the floor under the backoff, and so under a large `retry:` — the
            // method doc explains why that tradeoff is the one taken.
            let ceil_ms = (sleep_ms * (1.0 + JITTER_SPREAD)).min(max_backoff_ms);
            let floor_ms = sleep_ms
                .min(max_backoff_ms / (1.0 + JITTER_SPREAD))
                .max(self.min_sleep_ms as f32);

            let jitter_factor = match jitter_factor {
                0.0..=1.0 => jitter_factor,
                _ => 1.0,
            };
            sleep_ms = floor_ms + jitter_factor * (ceil_ms - floor_ms);
        }

        Some(Duration::from_millis(sleep_ms as _))
    }

    /// Calculates the delay duration for the next reconnection attempt, drawing
    /// the jitter factor from [`fastrand`].
    ///
    /// Returns [`None`] if the `attempt` count exceeds [`Self::max_retries`].
    #[must_use]
    #[cfg(feature = "fastrand")]
    pub fn calculate_backoff(&self, reconnect_time_ms: u32, attempt: u32) -> Option<Duration> {
        self.calculate_backoff_with_factor(reconnect_time_ms, attempt, fastrand::f32())
    }
}

impl Default for SseRetryConfig {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: u32 = 3_000; // the client's default, and the SSE spec's suggestion

    fn ms(d: Option<Duration>) -> u64 {
        d.expect("attempt should not be exhausted").as_millis() as _
    }

    /// The thundering-herd case: every client dropped by a restart must not come
    /// back at the same instant, including on the very first retry.
    #[test]
    fn first_attempt_has_a_real_jitter_range() {
        let config = SseRetryConfig::new();

        let low = ms(config.calculate_backoff_with_factor(BASE, 0, 0.0));
        let high = ms(config.calculate_backoff_with_factor(BASE, 0, 1.0));

        assert!(low < high, "attempt 0 collapsed to a point: {low}..={high}");
    }

    /// Once the backoff saturates `max_backoff_ms`, the low end of the jitter
    /// range must stay near the cap rather than falling back to the base delay.
    #[test]
    fn jitter_floor_tracks_the_cap_not_the_base() {
        let config = SseRetryConfig::new();

        let low = ms(config.calculate_backoff_with_factor(BASE, 10, 0.0));

        assert_eq!(low, 30_000, "saturated attempt fell back toward the base");
    }

    /// Jitter extends a delay upward into the following backoff step, never
    /// downward, so the schedule stays anchored to the computed backoff.
    #[test]
    fn jitter_extends_into_the_next_backoff_step() {
        let config = SseRetryConfig::new();

        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 2, 0.0)),
            12_000
        );
        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 2, 0.5)),
            18_000
        );
        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 2, 1.0)),
            24_000
        );
    }

    /// While the requested `retry:` stays below `max_backoff_ms / 2` the jitter
    /// floor tracks the backoff, so the delay never undercuts it — see the range
    /// and its rationale on `calculate_backoff_with_factor`.
    #[test]
    fn jitter_does_not_undercut_reconnect_times_below_half_the_ceiling() {
        let config = SseRetryConfig::new();

        for attempt in 0..config.max_retries {
            let earliest = ms(config.calculate_backoff_with_factor(BASE, attempt, 0.0));
            assert!(
                earliest >= u64::from(BASE),
                "attempt {attempt} waited {earliest}ms, undercutting the {BASE}ms requested",
            );
        }
    }

    /// The other half of that boundary: above `max_backoff_ms / 2` the jitter floor
    /// stops following the request, so the reconnect can fire early. That is the
    /// accepted cost of keeping the jitter range wide — see the range and its
    /// rationale on `calculate_backoff_with_factor`.
    #[test]
    fn a_reconnect_time_above_half_the_ceiling_is_undercut_by_jitter() {
        let config = SseRetryConfig::new();

        let earliest = ms(config.calculate_backoff_with_factor(40_000, 0, 0.0));
        let latest = ms(config.calculate_backoff_with_factor(40_000, 0, 1.0));

        assert_eq!(earliest, 30_000, "the floor should sit at half the ceiling");
        assert_eq!(latest, 60_000, "the ceiling should still bound the range");
    }

    /// A constant-delay config (multiplier `1.0`) still needs its herd broken up,
    /// so the spread must not be derived from the multiplier.
    #[test]
    fn jitter_applies_without_exponential_growth() {
        let mut config = SseRetryConfig::new();
        config.backoff_multiplier = 1.0;

        let earliest = ms(config.calculate_backoff_with_factor(BASE, 4, 0.0));
        let latest = ms(config.calculate_backoff_with_factor(BASE, 4, 1.0));

        assert_eq!(earliest, 3_000);
        assert_eq!(latest, 6_000);
    }

    #[test]
    fn jitter_never_dips_below_min_sleep_ms() {
        let mut config = SseRetryConfig::new();
        config.min_sleep_ms = 2_000;

        for attempt in 0..config.max_retries {
            let low = ms(config.calculate_backoff_with_factor(0, attempt, 0.0));
            assert!(low >= 2_000, "attempt {attempt} slept {low}ms");
        }
    }

    #[test]
    fn disabling_jitter_yields_the_exact_backoff() {
        let mut config = SseRetryConfig::new();
        config.jitter = false;

        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 0, 0.0)),
            3_000
        );
        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 2, 0.0)),
            12_000
        );
        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 9, 0.0)),
            60_000
        );
    }

    #[test]
    fn backoff_is_capped_at_max_backoff_ms() {
        let config = SseRetryConfig::new();

        let high = ms(config.calculate_backoff_with_factor(BASE, 25, 1.0));

        assert_eq!(high, u64::from(config.max_backoff_ms));
    }

    /// `2.0f32.powi(200)` is `inf`; the cap has to absorb it rather than
    /// producing a nonsense `Duration`.
    #[test]
    fn overflowing_backoff_saturates_instead_of_wrapping() {
        let mut config = SseRetryConfig::new();
        config.max_retries = u32::MAX;

        let high = ms(config.calculate_backoff_with_factor(BASE, 200, 1.0));

        assert_eq!(high, u64::from(config.max_backoff_ms));
    }

    #[test]
    fn out_of_range_jitter_factors_fall_back_to_the_full_backoff() {
        let config = SseRetryConfig::new();
        let full = ms(config.calculate_backoff_with_factor(BASE, 3, 1.0));

        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 3, f32::NAN)),
            full
        );
        assert_eq!(
            ms(config.calculate_backoff_with_factor(BASE, 3, -1.0)),
            full
        );
        assert_eq!(ms(config.calculate_backoff_with_factor(BASE, 3, 2.0)), full);
    }

    #[test]
    fn a_server_requesting_no_delay_still_waits_min_sleep_ms() {
        let config = SseRetryConfig::new();

        let low = ms(config.calculate_backoff_with_factor(0, 0, 0.0));

        assert!(
            low >= u64::from(config.min_sleep_ms),
            "hot-looped at {low}ms"
        );
    }

    #[test]
    fn exhausting_max_retries_returns_none() {
        let config = SseRetryConfig::new();

        assert!(config
            .calculate_backoff_with_factor(BASE, config.max_retries - 1, 1.0)
            .is_some());
        assert!(config
            .calculate_backoff_with_factor(BASE, config.max_retries, 1.0)
            .is_none());
    }

    /// The reset threshold is an independent field, but its default is chosen to
    /// equal the default backoff ceiling so `max_retries` stays reachable out of
    /// the box.
    #[test]
    fn default_reset_threshold_matches_the_default_backoff_ceiling() {
        let config = SseRetryConfig::new();

        assert_eq!(
            config.successful_connection_threshold(),
            Duration::from_millis(u64::from(config.max_backoff_ms)),
        );
    }

    /// The threshold is the field verbatim, so raising the backoff ceiling leaves
    /// it where it was — callers who want the two to track have to say so.
    #[test]
    fn reset_threshold_is_independent_of_the_backoff_ceiling() {
        let config = SseRetryConfig::new().with_max_backoff_ms(300_000);

        assert_eq!(
            config.successful_connection_threshold(),
            Duration::from_millis(60_000),
        );
    }

    #[test]
    fn an_explicitly_longer_reset_threshold_is_kept() {
        let config = SseRetryConfig::new().with_successful_connection_ms(600_000);

        assert_eq!(
            config.successful_connection_threshold(),
            Duration::from_millis(600_000),
        );
    }

    /// `#[non_exhaustive]` blocks struct literals downstream, so the `with_*`
    /// chain is the only way to build a custom config — it has to cover every field.
    #[test]
    fn builder_methods_cover_every_field() {
        let config = SseRetryConfig::new()
            .with_max_retries(7)
            .with_max_backoff_ms(30_000)
            .with_min_sleep_ms(500)
            .with_backoff_multiplier(1.5)
            .with_jitter(false)
            .with_successful_connection_ms(45_000);

        assert_eq!(config.max_retries, 7);
        assert_eq!(config.max_backoff_ms, 30_000);
        assert_eq!(config.min_sleep_ms, 500);
        assert_eq!(config.backoff_multiplier, 1.5);
        assert!(!config.jitter);
        assert_eq!(config.successful_connection_ms, 45_000);
    }

    /// A config serialized before `successful_connection_ms` existed must still
    /// load, taking the default for the missing field.
    #[cfg(feature = "serde")]
    #[test]
    fn deserializing_an_older_config_fills_missing_fields_from_new() {
        let json = r#"{"max_retries":5,"max_backoff_ms":10000,"min_sleep_ms":200,"backoff_multiplier":2.0,"jitter":true}"#;

        let config: SseRetryConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.max_retries, 5);
        assert_eq!(config.max_backoff_ms, 10_000);
        assert_eq!(
            config.successful_connection_ms,
            SseRetryConfig::new().successful_connection_ms
        );
    }

    /// An inverted pair must not panic inside a consumer's `poll_next`. The
    /// anti-hot-loop floor wins, with or without jitter.
    #[test]
    fn min_sleep_above_max_backoff_raises_the_ceiling() {
        for jitter in [true, false] {
            let config = SseRetryConfig::new()
                .with_min_sleep_ms(2_000)
                .with_max_backoff_ms(1_000)
                .with_jitter(jitter);

            for attempt in [0, 1, 10] {
                for factor in [0.0, 0.5, 1.0] {
                    let slept = ms(config.calculate_backoff_with_factor(0, attempt, factor));
                    assert_eq!(
                        slept, 2_000,
                        "jitter={jitter} attempt={attempt} factor={factor}"
                    );
                }
            }
        }
    }

    /// The partial config `serde(default)` makes easy to write: the default
    /// `min_sleep_ms` (200) lands above a tiny `max_backoff_ms`.
    #[cfg(feature = "serde")]
    #[test]
    fn a_partial_config_with_a_tiny_ceiling_does_not_panic() {
        let config: SseRetryConfig = serde_json::from_str(r#"{"max_backoff_ms":100}"#).unwrap();

        assert_eq!(ms(config.calculate_backoff_with_factor(BASE, 0, 1.0)), 200);
    }

    #[test]
    fn disabled_never_retries() {
        assert!(SseRetryConfig::disabled()
            .calculate_backoff_with_factor(BASE, 0, 1.0)
            .is_none());
    }

    /// The give-up window is the number users actually care about, so pin it:
    /// worst case must stay in the tens of minutes, not hours or seconds.
    #[test]
    fn default_give_up_window_is_about_half_an_hour() {
        let config = SseRetryConfig::new();

        let worst_case: u64 = (0..config.max_retries)
            .map(|attempt| ms(config.calculate_backoff_with_factor(BASE, attempt, 1.0)))
            .sum();

        assert!(
            (20 * 60_000..=35 * 60_000).contains(&worst_case),
            "worst-case give-up window was {}s",
            worst_case / 1000
        );
    }
}
