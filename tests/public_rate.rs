use lattice_node::runtime::public_rate::{RateLimiter, RateLimits, RouteClass};

fn limiter(listener: f64, submit: f64) -> RateLimiter {
    RateLimiter::new(RateLimits { listener, submit }, 0.).unwrap()
}
#[test]
fn reads_and_submissions_spend_budgets_of_their_own_and_health_spends_none() {
    let read = RouteClass::classify("GET", "/volumes/any");
    let submit = RouteClass::classify("POST", "//transactions/");
    let mut limiter = limiter(5., 1.);
    // One second of reads at once, two of submissions.
    assert_eq!((0..9).filter(|_| limiter.admit(read, 0.)).count(), 5);
    assert_eq!((0..9).filter(|_| limiter.admit(submit, 0.)).count(), 2);
    assert!(limiter.admit(read, 0.2));
    assert!(!limiter.admit(read, 0.2));
    assert!(!limiter.admit(submit, 0.9));
    assert!(limiter.admit(submit, 1.));
    for method in ["GET", "HEAD"] {
        let health = RouteClass::classify(method, "//health//");
        assert!((0..100).all(|_| limiter.admit(health, 1.)));
    }
    assert!((0..5).filter(|_| limiter.admit(read, 1.)).count() < 5);
    assert_eq!(RouteClass::classify("POST", "/health"), read);
}
#[test]
fn a_ceiling_of_zero_is_lifted_and_a_tiny_one_admits_in_time() {
    let read = RouteClass::classify("GET", "/api/blocks");
    assert!((0..1000).all({
        let mut limiter = limiter(0., 0.);
        move |_| limiter.admit(read, 0.)
    }));
    let mut limiter = limiter(0.1, 0.);
    assert!(limiter.admit(read, 0.));
    assert!(!limiter.admit(read, 5.));
    assert!(limiter.admit(read, 10.));
}
#[test]
fn invalid_operator_rates_return_error() {
    for listener in [f64::NAN, f64::INFINITY, -1.] {
        let limits = RateLimits {
            listener,
            ..Default::default()
        };
        assert!(RateLimiter::new(limits, 0.).is_err());
    }
}
