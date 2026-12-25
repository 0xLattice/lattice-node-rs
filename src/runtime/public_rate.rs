//! Arrival ceilings of the public listener, whole and never per client: behind
//! a proxy every client arrives from one address, so a client is no identity
//! this node can know.

/// Requests per second; 0 lifts a ceiling.
#[derive(Clone, Copy, Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct RateLimits {
    pub listener: f64,
    /// `POST /transactions` has a budget of its own.
    pub submit: f64,
}
impl Default for RateLimits {
    fn default() -> Self {
        Self {
            listener: 200.,
            submit: 10.,
        }
    }
}
impl RateLimits {
    pub fn validate(self) -> Result<Self, &'static str> {
        let valid = |rate: f64| rate.is_finite() && rate >= 0.;
        (valid(self.listener) && valid(self.submit))
            .then_some(self)
            .ok_or("public rates must be finite and nonnegative")
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RouteClass {
    /// A platform's health check is never refused.
    Exempt,
    Read,
    Submit,
}
impl RouteClass {
    pub fn classify(method: &str, path: &str) -> Self {
        let mut parts = path.split('/').filter(|p| !p.is_empty());
        match (parts.next(), parts.next()) {
            (Some("transactions"), None) if method == "POST" => Self::Submit,
            (Some("health"), None) if method == "GET" || method == "HEAD" => Self::Exempt,
            _ => Self::Read,
        }
    }
}
struct Bucket {
    capacity: f64,
    rate: f64,
    tokens: f64,
    updated: f64,
}
impl Bucket {
    /// None where the ceiling is lifted. It holds at least one request, so a
    /// tiny rate still admits one in time.
    fn new(rate: f64, seconds: f64, now: f64) -> Option<Self> {
        let capacity = (rate * seconds).max(1.);
        (rate > 0.).then_some(Self {
            capacity,
            rate,
            tokens: capacity,
            updated: now,
        })
    }
    fn take(&mut self, now: f64) -> bool {
        let refill = (now - self.updated).max(0.) * self.rate;
        self.tokens = self.capacity.min(self.tokens + refill);
        self.updated = now;
        let admitted = self.tokens >= 1.;
        if admitted {
            self.tokens -= 1.;
        }
        admitted
    }
}
pub struct RateLimiter {
    listener: Option<Bucket>,
    submit: Option<Bucket>,
}
impl RateLimiter {
    pub fn new(limits: RateLimits, now: f64) -> Result<Self, &'static str> {
        let limits = limits.validate()?;
        Ok(Self {
            listener: Bucket::new(limits.listener, 1., now),
            submit: Bucket::new(limits.submit, 2., now),
        })
    }
    pub fn admit(&mut self, route: RouteClass, now: f64) -> bool {
        let bucket = match route {
            RouteClass::Exempt => return true,
            RouteClass::Read => &mut self.listener,
            RouteClass::Submit => &mut self.submit,
        };
        bucket.as_mut().is_none_or(|bucket| bucket.take(now))
    }
}
