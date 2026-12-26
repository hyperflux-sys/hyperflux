#![no_std]
#![no_main]

use core::time::Duration;

use hyperflux_fluxos::serial_println;
use hyperflux_fluxos::sync::CancellationToken;
use hyperflux_fluxos::time::{self, Deadline, Instant};

hyperflux_fluxos::entry!(main);

fn main() {
    let start = Instant::now();
    serial_println!("api_time_plus_interval: stage 1");
    let deadline = Deadline::after(Duration::from_millis(5));
    assert!(
        !deadline.is_expired(),
        "fresh deadline should not be expired immediately"
    );
    deadline.sleep();
    assert!(
        start.elapsed() >= Duration::from_millis(1),
        "deadline sleep should advance monotonic time"
    );
    assert!(
        deadline.is_expired(),
        "deadline should be expired after sleeping through it"
    );
    assert_eq!(Deadline::at(Instant::now()).remaining(), Duration::ZERO);

    let cancel_token = CancellationToken::new();
    cancel_token.cancel();
    assert_eq!(
        time::deadline_after(Duration::from_millis(10)).sleep_cancelable(&cancel_token),
        Err(hyperflux_fluxos::sync::Cancelled),
        "deadline sleep should observe cancellation"
    );
    serial_println!("api_time_plus_interval: stage 2");

    let period = Duration::from_millis(10);
    let before_start = Instant::now();
    let mut ticker = time::interval(period);
    let after_start = Instant::now();
    let first = ticker.tick();
    let second = ticker.tick();
    assert!(second >= first, "interval ticks should remain monotonic");
    serial_println!("api_time_plus_interval: stage 3");

    time::sleep(Duration::from_millis(35));
    let late_start = Instant::now();
    let late_tick = ticker.tick();
    let late_wait = Instant::now().saturating_duration_since(late_start);
    assert!(
        late_tick >= late_start,
        "late tick should still return a monotonic instant"
    );
    assert!(
        late_wait < Duration::from_millis(8),
        "coalesced late tick should not wait a full extra period"
    );
    serial_println!("api_time_plus_interval: stage 4");

    let next_tick = ticker.tick();
    assert!(
        next_tick >= late_tick,
        "subsequent interval ticks should stay monotonic"
    );
    // Ticks keep the schedule the interval started with, so the next one belongs
    // to a later period. The time spent waiting for it would also depend on how
    // late this vCPU runs.
    let periods =
        |from, to: Instant| to.saturating_duration_since(from).as_nanos() / period.as_nanos();
    assert!(
        periods(before_start, next_tick) > periods(after_start, late_tick),
        "after a coalesced late tick, the next interval tick should block again"
    );
    serial_println!("api_time_plus_interval: stage 5");

    let mut cancelable_ticker = time::ticker(Duration::from_millis(10));
    let ticker_token = CancellationToken::new();
    ticker_token.cancel();
    assert_eq!(
        cancelable_ticker.tick_cancelable(&ticker_token),
        Err(hyperflux_fluxos::sync::Cancelled),
        "cancelable ticker should observe cancellation"
    );
    serial_println!("api_time_plus_interval: stage 6");

    serial_println!("api_time_plus_interval: success");
}
