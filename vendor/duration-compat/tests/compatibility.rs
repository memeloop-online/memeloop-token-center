use mtc_duration_compat::{format_duration, parse_duration};
use std::time::Duration;

#[test]
fn old_duration_corpus() {
    let accepted = [
        ("0", 0, 0),
        ("1s", 1, 0),
        ("1h2min3.000000001s", 3723, 1),
        ("1 2s", 12, 0),
        ("1\t2s", 12, 0),
        ("1µs", 0, 1000),
        ("1usec", 0, 1000),
        ("1nanos", 0, 1),
        ("0ns", 0, 0),
        ("0.001us", 0, 1),
        ("0.000000001s", 0, 1),
        ("1.5m", 90, 0),
        ("1.5h", 5400, 0),
        ("1M", 2_630_016, 0),
        ("1month", 2_630_016, 0),
        ("1y", 31_557_600, 0),
        ("1yr", 31_557_600, 0),
        ("18446744073709551615s", u64::MAX, 0),
        ("18446744073709551615ns", 18_446_744_073, 709_551_615),
        ("1s 2m", 121, 0),
        ("1s\u{a0}2m", 121, 0),
    ];
    let rejected = [
        "",
        " ",
        " 0",
        "0 ",
        "1",
        "-1s",
        "+1s",
        "1e3s",
        "1μs",
        "1nanosecond",
        "0.0ns",
        "1.0ns",
        "0.1ns",
        "0.0001us",
        "0.0000000001s",
        "0.000000001h",
        "18446744073709551616s",
        "18446744073709551615ms",
        "1s and 2m",
        "1.",
        "1.s",
        "1..0s",
        "1.000000000000000000000s",
    ];
    assert_eq!(accepted.len() + rejected.len(), 44);
    for (s, secs, nanos) in accepted {
        assert_eq!(parse_duration(s), Ok(Duration::new(secs, nanos)), "{s:?}");
    }
    for s in rejected {
        assert!(parse_duration(s).is_err(), "{s:?}");
    }
}

#[test]
fn stable_storage_format_and_roundtrip() {
    for (d, wire) in [
        (Duration::ZERO, "0s"),
        (Duration::new(0, 1_002_003), "1ms 2us 3ns"),
        (Duration::new(2_630_016 * 2, 0), "2months"),
        (
            Duration::new(31_557_600 + 2_630_016 + 90_061, 0),
            "1year 1month 1day 1h 1m 1s",
        ),
    ] {
        assert_eq!(format_duration(d).to_string(), wire);
        assert_eq!(parse_duration(wire), Ok(d));
    }
}

#[test]
fn whole_second_carry_at_the_maximum_is_an_error_not_a_panic() {
    assert_eq!(
        parse_duration("18446744073709551615s 1000000000ns"),
        Err(mtc_duration_compat::Error::NumberOverflow)
    );
    assert_eq!(
        parse_duration("999999999ns 1ns"),
        Ok(Duration::from_secs(1))
    );
}
