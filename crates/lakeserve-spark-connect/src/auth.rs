//! The password of a server, which clients present to Spark Connect and to the HTTP endpoint.
//!
//! The server keeps only a PBKDF2-HMAC-SHA256 of it (RFC 8018) with a random salt and 600,000
//! iterations, as OWASP recommends, in the PHC string form
//! `$pbkdf2-sha256$i=<iterations>$<salt>$<hash>` with both in base64 without padding, so that a
//! file names the iterations it was written with. Spark Connect clients present the password as
//! the `password` metadata entry (`sc://host:15002/;password=...` in pyspark) or as an
//! `authorization` header, which HTTP clients send: `Basic` with any user name, or `Bearer`.
//!
//! Clients present the password with every request, so [`Authenticator`] derives the hash only
//! until it has accepted the password once: from then on it recognises the password by its HMAC
//! under a key made at random when the process starts, compared in constant time. Slow checks
//! run [`SLOW_CHECKS`] at a time on the blocking threads. Once [`SOURCE_ATTEMPTS`] passwords from
//! one address (an IPv6 address counts as its /64 network), or [`ALL_ATTEMPTS`] from all
//! addresses, have been checked slowly within [`ATTEMPT_WINDOW`], the server checks no more of
//! them until that window ends; a password it has already accepted is still recognised, and the
//! limit of all addresses does not hold back this host's own (loopback) addresses, so that an
//! operator on the host can always log in.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv6Addr};
use std::num::NonZeroU32;
use std::ops::RangeInclusive;
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use base64::Engine;
use base64::engine::general_purpose::{STANDARD, STANDARD_NO_PAD};
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac, pbkdf2};
use tokio::sync::Semaphore;

const SALT_BYTES: usize = 16;

/// The length of the stored hash: the output of SHA-256.
const HASH_BYTES: usize = 32;

/// The iterations of PBKDF2-HMAC-SHA256 for a new password, OWASP's recommendation.
const ITERATIONS: u32 = 600_000;

/// The iterations that a stored password may name: no fewer than a new password gets, so that a
/// file cannot be weaker without the operator knowing, and few enough that one check takes
/// seconds at most.
const STORED_ITERATIONS: RangeInclusive<u32> = ITERATIONS..=10_000_000;

/// The start of the stored form, which names the algorithm.
const SCHEME: &str = "pbkdf2-sha256";

/// How many passwords the server checks slowly at a time.
pub const SLOW_CHECKS: usize = 2;

/// The period over which the passwords checked slowly are counted.
pub const ATTEMPT_WINDOW: Duration = Duration::from_secs(10);

/// How many passwords from one address are checked slowly within [`ATTEMPT_WINDOW`].
pub const SOURCE_ATTEMPTS: u32 = 5;

/// How many passwords from all addresses together are checked slowly within [`ATTEMPT_WINDOW`].
pub const ALL_ATTEMPTS: u32 = 20;

#[derive(Clone)]
pub struct Password {
    iterations: NonZeroU32,
    salt: Vec<u8>,
    hash: Vec<u8>,
}

impl Password {
    /// The password `plain`, with a new random salt. Clients send the password in a header or a
    /// metadata entry, whose values are ASCII and lose surrounding whitespace, so a password of
    /// anything but printable ASCII, or with a space at either end, is refused.
    pub fn new(plain: &str) -> Result<Self, String> {
        Self::with_iterations(plain, ITERATIONS)
    }

    /// The password `plain` hashed with `iterations`, which tests set low to run quickly; the
    /// server's own files are written by [`Password::new`].
    #[doc(hidden)]
    pub fn with_iterations(plain: &str, iterations: u32) -> Result<Self, String> {
        if !plain.chars().all(|c| c == ' ' || c.is_ascii_graphic()) || plain.trim() != plain {
            return Err(
                "the password must be printable ASCII without spaces at either end, as clients \
                 send it in a header"
                    .to_string(),
            );
        }
        let iterations = NonZeroU32::new(iterations)
            .ok_or_else(|| "the iterations must be positive".to_string())?;
        let mut salt = vec![0; SALT_BYTES];
        SystemRandom::new()
            .fill(&mut salt)
            .map_err(|_| "cannot generate a salt".to_string())?;
        let mut hash = vec![0; HASH_BYTES];
        derive(iterations, &salt, plain.as_bytes(), &mut hash);
        Ok(Self {
            iterations,
            salt,
            hash,
        })
    }

    /// The password stored as `stored`, as [`Password::to_stored`] wrote it.
    pub fn from_stored(stored: &str) -> Result<Self, String> {
        if stored.trim().starts_with("sha256:") {
            return Err(
                "the password is stored as a single SHA-256, which is too fast to resist \
                 guessing: delete this file and write it again with `lakeserve password --file \
                 PATH`, or let `lakeserve start` ask for the password again"
                    .to_string(),
            );
        }
        let password = Self::parse(stored)?;
        let iterations = password.iterations.get();
        if !STORED_ITERATIONS.contains(&iterations) {
            return Err(format!(
                "the password is stored with {iterations} iterations, outside {} to {}: delete \
                 this file and write it again with `lakeserve password --file PATH`",
                STORED_ITERATIONS.start(),
                STORED_ITERATIONS.end()
            ));
        }
        Ok(password)
    }

    /// The password stored as `stored` in the form of [`Password::to_stored`], with any number of
    /// iterations.
    fn parse(stored: &str) -> Result<Self, String> {
        let stored = stored.trim();
        let invalid = || {
            format!("the stored password is not of the form ${SCHEME}$i=<iterations>$<salt>$<hash>")
        };
        let fields: Vec<&str> = stored.split('$').collect();
        let ["", SCHEME, iterations, salt, hash] = fields.as_slice() else {
            return Err(invalid());
        };
        let iterations = iterations
            .strip_prefix("i=")
            .and_then(|iterations| iterations.parse().ok())
            .and_then(NonZeroU32::new)
            .ok_or_else(invalid)?;
        let salt = STANDARD_NO_PAD
            .decode(salt)
            .ok()
            .filter(|salt| salt.len() >= SALT_BYTES)
            .ok_or_else(invalid)?;
        let hash = STANDARD_NO_PAD
            .decode(hash)
            .ok()
            .filter(|hash| hash.len() == HASH_BYTES)
            .ok_or_else(invalid)?;
        Ok(Self {
            iterations,
            salt,
            hash,
        })
    }

    pub fn to_stored(&self) -> String {
        format!(
            "${SCHEME}$i={}${}${}",
            self.iterations,
            STANDARD_NO_PAD.encode(&self.salt),
            STANDARD_NO_PAD.encode(&self.hash)
        )
    }

    /// Whether `plain` is the password, compared in constant time. This derives the hash, which
    /// takes a good part of a second of CPU: [`Authenticator`] calls it off the async threads.
    pub fn verify(&self, plain: &str) -> bool {
        pbkdf2::verify(
            pbkdf2::PBKDF2_HMAC_SHA256,
            self.iterations,
            &self.salt,
            plain.as_bytes(),
            &self.hash,
        )
        .is_ok()
    }
}

/// Fills `out` with the PBKDF2-HMAC-SHA256 of `secret` and `salt`.
fn derive(iterations: NonZeroU32, salt: &[u8], secret: &[u8], out: &mut [u8]) {
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, iterations, salt, secret, out);
}

/// The password that a request presents, given the values of its `authorization` and `password`
/// headers or metadata entries: `password` if given, or else the token of `Bearer`, or the
/// password of `Basic` with any user name.
pub(crate) fn presented(authorization: Option<&str>, password: Option<&str>) -> Option<String> {
    if let Some(password) = password {
        return Some(password.to_string());
    }
    let authorization = authorization?;
    if let Some(token) = authorization.strip_prefix("Bearer ") {
        return Some(token.trim().to_string());
    }
    authorization
        .strip_prefix("Basic ")
        .and_then(|credentials| STANDARD.decode(credentials.trim()).ok())
        .and_then(|credentials| String::from_utf8(credentials).ok())
        .and_then(|credentials| {
            credentials
                .split_once(':')
                .map(|(_, password)| password.to_string())
        })
}

/// The message that refuses a request while too many passwords have been tried.
pub fn too_many_attempts(seconds: u64) -> String {
    format!("too many password attempts: try again in {seconds} seconds")
}

/// What [`Authenticator::check`] makes of a request.
#[derive(Debug, PartialEq, Eq)]
pub enum Verdict {
    /// The request presents the password.
    Admitted,
    /// The request presents no password, or a wrong one.
    Refused,
    /// The request presents a password that is not checked, as too many have been tried: a
    /// client may try again after the whole seconds given.
    Throttled { seconds: u64 },
}

/// What a server keeps to check a client's proof of the password in SCRAM-SHA-256 (RFC 5802,
/// RFC 7677), as PostgreSQL clients present it. SCRAM's salted password is the PBKDF2-HMAC-SHA256
/// of the password with the stored salt and iterations, which is the stored hash itself, so the
/// verifier comes from the stored password without the password.
pub struct ScramVerifier {
    pub salt: Vec<u8>,
    pub iterations: u32,
    /// `H(HMAC(salted password, "Client Key"))`, which a client's proof must reproduce.
    pub stored_key: Vec<u8>,
    /// `HMAC(salted password, "Server Key")`, which proves the server to the client.
    pub server_key: Vec<u8>,
}

impl Password {
    /// The SCRAM-SHA-256 verifier of the password.
    pub fn scram_verifier(&self) -> ScramVerifier {
        let salted = hmac::Key::new(hmac::HMAC_SHA256, &self.hash);
        let client_key = hmac::sign(&salted, b"Client Key");
        ScramVerifier {
            salt: self.salt.clone(),
            iterations: self.iterations.get(),
            stored_key: digest::digest(&digest::SHA256, client_key.as_ref())
                .as_ref()
                .to_vec(),
            server_key: hmac::sign(&salted, b"Server Key").as_ref().to_vec(),
        }
    }
}

/// Checks the passwords that requests present against the server's, for every endpoint.
pub struct Authenticator {
    password: Arc<Password>,
    /// The key of the HMAC by which the password is recognised once accepted, which never
    /// leaves the process.
    key: hmac::Key,
    /// The HMAC of the password under `key`, once a slow check has accepted it.
    accepted: OnceLock<hmac::Tag>,
    slow_checks: Arc<Semaphore>,
    attempts: Mutex<Attempts>,
}

impl Authenticator {
    pub fn new(password: Password) -> Result<Self, String> {
        let key = hmac::Key::generate(hmac::HMAC_SHA256, &SystemRandom::new())
            .map_err(|_| "cannot generate a key to recognise the password by".to_string())?;
        Ok(Self {
            password: Arc::new(password),
            key,
            accepted: OnceLock::new(),
            slow_checks: Arc::new(Semaphore::new(SLOW_CHECKS)),
            attempts: Mutex::default(),
        })
    }

    /// Whether `presented`, the password of a request from `source` if its address is known,
    /// is the server's: recognised at once if accepted before, and otherwise checked slowly on a
    /// blocking thread, when the attempts of `source` and of all addresses allow it.
    pub async fn check(&self, presented: Option<String>, source: Option<IpAddr>) -> Verdict {
        let Some(plain) = presented else {
            return Verdict::Refused;
        };
        if self.recognises(&plain) {
            return Verdict::Admitted;
        }
        let wait = self.attempts().wait(source, Instant::now());
        if let Some(wait) = wait {
            return throttled(wait);
        }
        let Ok(permit) = Arc::clone(&self.slow_checks).acquire_owned().await else {
            return Verdict::Refused;
        };
        // A request that waited for its turn may present a password accepted in the meantime.
        if self.recognises(&plain) {
            return Verdict::Admitted;
        }
        // The attempt counts before the check, so that a client that goes away during it is
        // counted all the same.
        let wait = self.attempts().attempt(source, Instant::now());
        if let Some(wait) = wait {
            return throttled(wait);
        }
        let tag = hmac::sign(&self.key, plain.as_bytes());
        let password = Arc::clone(&self.password);
        // The permit goes with the check, which runs on even if the request is dropped.
        let checked = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            password.verify(&plain)
        })
        .await;
        if matches!(checked, Ok(true)) {
            let _ = self.accepted.set(tag);
            Verdict::Admitted
        } else {
            Verdict::Refused
        }
    }

    /// The SCRAM-SHA-256 verifier of the password, by which an endpoint checks a client's proof
    /// itself; it reports the outcome with [`Authenticator::refuse_proof`] or lets the attempt
    /// go, after asking [`Authenticator::throttled`] before it starts.
    pub fn scram_verifier(&self) -> ScramVerifier {
        self.password.scram_verifier()
    }

    /// The verdict on a client at `source` that has yet to prove the password, if too many
    /// passwords have been tried for it to try one now.
    pub fn throttled(&self, source: Option<IpAddr>) -> Option<Verdict> {
        self.attempts().wait(source, Instant::now()).map(throttled)
    }

    /// Counts a failed proof of the password from `source`, which an endpoint checked itself,
    /// against the attempts of `source` and of all addresses.
    pub fn refuse_proof(&self, source: Option<IpAddr>) {
        let _ = self.attempts().attempt(source, Instant::now());
    }

    /// Whether `plain` is the password accepted before, compared in constant time.
    fn recognises(&self, plain: &str) -> bool {
        self.accepted
            .get()
            .is_some_and(|tag| hmac::verify(&self.key, plain.as_bytes(), tag.as_ref()).is_ok())
    }

    fn attempts(&self) -> MutexGuard<'_, Attempts> {
        self.attempts.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn throttled(wait: Duration) -> Verdict {
    let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() > 0);
    Verdict::Throttled {
        seconds: seconds.max(1),
    }
}

/// The passwords checked slowly in the current window of [`ATTEMPT_WINDOW`] of one source or of
/// all, counted from the first of them.
#[derive(Clone, Copy)]
struct Window {
    since: Instant,
    count: u32,
}

impl Window {
    /// How long until the window ends, if it already holds `limit` attempts at `now`.
    fn wait(&self, limit: u32, now: Instant) -> Option<Duration> {
        let end = self.since + ATTEMPT_WINDOW;
        (self.count >= limit && now < end).then(|| end.duration_since(now))
    }

    /// `window` with one more attempt at `now`, which starts a new window once it has ended.
    fn after(window: Option<Self>, now: Instant) -> Self {
        match window {
            Some(Self { since, count }) if now < since + ATTEMPT_WINDOW => Self {
                since,
                count: count.saturating_add(1),
            },
            _ => Self {
                since: now,
                count: 1,
            },
        }
    }
}

/// The passwords checked slowly, by source and in all. Only the windows that have not ended are
/// kept, and every one other than a loopback address's holds an attempt that [`ALL_ATTEMPTS`]
/// allowed, so there are few.
#[derive(Default)]
struct Attempts {
    all: Option<Window>,
    sources: HashMap<IpAddr, Window>,
}

impl Attempts {
    /// How long until a password from `source` may be checked at `now`, if it may not be yet.
    fn wait(&self, source: Option<IpAddr>, now: Instant) -> Option<Duration> {
        // Attempts from elsewhere cannot keep this host's own clients out.
        let all = self
            .all
            .filter(|_| source.is_none_or(|source| !source.to_canonical().is_loopback()))
            .and_then(|all| all.wait(ALL_ATTEMPTS, now));
        let one = source
            .and_then(|source| self.sources.get(&network(source)))
            .and_then(|window| window.wait(SOURCE_ATTEMPTS, now));
        all.max(one)
    }

    /// Counts a check of a password from `source` at `now`, unless [`Attempts::wait`] says to
    /// wait, which it returns instead.
    fn attempt(&mut self, source: Option<IpAddr>, now: Instant) -> Option<Duration> {
        if let Some(wait) = self.wait(source, now) {
            return Some(wait);
        }
        self.sources
            .retain(|_, window| now < window.since + ATTEMPT_WINDOW);
        self.all = Some(Window::after(self.all, now));
        if let Some(source) = source {
            let source = network(source);
            let window = Window::after(self.sources.get(&source).copied(), now);
            self.sources.insert(source, window);
        }
        None
    }
}

/// The source that attempts from `address` count against: the address, or for IPv6 its /64
/// network, from which one host can usually take addresses at will.
fn network(address: IpAddr) -> IpAddr {
    match address.to_canonical() {
        IpAddr::V6(address) => {
            IpAddr::V6(Ipv6Addr::from(address.to_bits() & !u128::from(u64::MAX)))
        }
        address => address,
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;

    /// Iterations that keep the tests quick.
    const CHEAP: u32 = 1_000;

    fn cheap(plain: &str) -> Password {
        Password::with_iterations(plain, CHEAP).unwrap()
    }

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    #[test]
    fn pbkdf2_matches_the_vectors_of_rfc_7914() {
        let vectors = [
            (
                "passwd",
                "salt",
                1,
                "55ac046e56e3089fec1691c22544b605f94185216dde0465e68b9d57c20dacbc\
                 49ca9cccf179b645991664b39d77ef317c71b845b1e30bd509112041d3a19783",
            ),
            (
                "Password",
                "NaCl",
                80_000,
                "4ddcd8f60b98be21830cee5ef22701f9641a4418d04c0414aeff08876b34ab56\
                 a1d425a1225833549adb841b51c9b3176a272bdebba1d078478f62b397f33c8d",
            ),
        ];
        for (secret, salt, iterations, expected) in vectors {
            let mut out = [0; 64];
            derive(
                NonZeroU32::new(iterations).unwrap(),
                salt.as_bytes(),
                secret.as_bytes(),
                &mut out,
            );
            assert_eq!(out.to_vec(), hex(expected), "{secret}");
        }
    }

    #[test]
    fn a_new_password_is_stored_with_the_recommended_iterations() {
        let password = Password::new("correct horse").unwrap();
        assert!(
            password.to_stored().starts_with("$pbkdf2-sha256$i=600000$"),
            "{}",
            password.to_stored()
        );
        assert!(password.verify("correct horse"));
    }

    #[test]
    fn a_password_verifies_itself_only() {
        let password = cheap("correct horse");
        assert!(password.verify("correct horse"));
        assert!(!password.verify("correct horse "));
        assert!(!password.verify(""));
        let other = cheap("correct horse");
        assert_ne!(password.to_stored(), other.to_stored());
    }

    #[test]
    fn a_password_must_be_sendable_in_a_header() {
        for invalid in ["pässword", "tab\there", " leading", "trailing ", "line\n"] {
            assert!(
                Password::with_iterations(invalid, CHEAP).is_err(),
                "{invalid:?}"
            );
        }
        for valid in ["with inner spaces", "!#$%&'()*+,-./:;<=>?@[]^_`{|}~", "x"] {
            assert!(Password::with_iterations(valid, CHEAP).is_ok(), "{valid:?}");
        }
        assert!(Password::with_iterations("x", 0).is_err());
    }

    #[test]
    fn a_stored_password_reads_back() {
        let password = cheap("secret");
        let stored = Password::parse(&format!("{}\n", password.to_stored())).unwrap();
        assert!(stored.verify("secret"));
        assert!(!stored.verify("Secret"));
        let hash = STANDARD_NO_PAD.encode([0; HASH_BYTES]);
        let salt = STANDARD_NO_PAD.encode([0; SALT_BYTES]);
        for invalid in [
            String::new(),
            "secret".to_string(),
            "md5:a:b".to_string(),
            "$pbkdf2-sha256$i=1000$!!$!!".to_string(),
            format!("$pbkdf2-sha256$i=0${salt}${hash}"),
            format!("$pbkdf2-sha256$i=x${salt}${hash}"),
            format!("$pbkdf2-sha256$1000${salt}${hash}"),
            format!("$pbkdf2-sha256$i=1000$${hash}"),
            format!("$pbkdf2-sha256$i=1000$AAAA${hash}"),
            format!("$pbkdf2-sha256$i=1000${salt}$AAAA"),
            format!("$pbkdf2-sha256$i=1000${salt}=${hash}"),
            format!("$pbkdf2-sha512$i=1000${salt}${hash}"),
            format!("$pbkdf2-sha256$i=1000${salt}${hash}$"),
        ] {
            let error = Password::from_stored(&invalid).err().unwrap();
            assert!(error.contains("$pbkdf2-sha256$i="), "{invalid}: {error}");
        }
        assert!(Password::parse(&format!("$pbkdf2-sha256$i=1000${salt}${hash}")).is_ok());
    }

    #[test]
    fn a_stored_password_must_name_iterations_neither_weak_nor_slow() {
        let hash = STANDARD_NO_PAD.encode([0; HASH_BYTES]);
        let salt = STANDARD_NO_PAD.encode([0; SALT_BYTES]);
        for iterations in [1_000, 599_999, 10_000_001, u32::MAX] {
            let error =
                Password::from_stored(&format!("$pbkdf2-sha256$i={iterations}${salt}${hash}"))
                    .err()
                    .unwrap();
            assert!(error.contains("lakeserve password --file PATH"), "{error}");
        }
        for iterations in [600_000, 10_000_000] {
            assert!(
                Password::from_stored(&format!("$pbkdf2-sha256$i={iterations}${salt}${hash}"))
                    .is_ok()
            );
        }
        let stored = cheap("secret").to_stored();
        assert!(Password::from_stored(&stored).is_err());
    }

    #[test]
    fn a_password_stored_as_sha256_is_refused_with_what_to_do() {
        let error = Password::from_stored("sha256:c2FsdA==:ZGlnZXN0\n")
            .err()
            .unwrap();
        assert!(error.contains("lakeserve password --file PATH"), "{error}");
    }

    #[test]
    fn requests_present_the_password_in_any_accepted_form() {
        let basic = format!("Basic {}", STANDARD.encode("anyone:pw:with:colons"));
        let expected = Some("pw:with:colons".to_string());
        assert_eq!(presented(Some(basic.as_str()), None), expected);
        assert_eq!(presented(Some("Bearer pw:with:colons"), None), expected);
        assert_eq!(presented(None, Some("pw:with:colons")), expected);
        assert_eq!(
            presented(Some("Bearer wrong"), Some("pw:with:colons")),
            expected
        );
        assert_eq!(presented(None, None), None);
        assert_eq!(
            presented(Some("Bearer wrong"), None),
            Some("wrong".to_string())
        );
        assert_eq!(
            presented(
                Some(&format!("Basic {}", STANDARD.encode("pw:with:colons"))),
                None
            ),
            Some("with:colons".to_string())
        );
        assert_eq!(
            presented(Some(&format!("Basic {}", STANDARD.encode("nocolon"))), None),
            None
        );
        assert_eq!(presented(Some("Basic !!!"), None), None);
        assert_eq!(presented(Some("pw:with:colons"), None), None);
    }

    fn source(address: &str) -> Option<IpAddr> {
        Some(address.parse().unwrap())
    }

    #[tokio::test]
    async fn an_accepted_password_is_recognised_without_a_slow_check() {
        let authenticator = Authenticator::new(cheap("secret")).unwrap();
        let client = source("192.0.2.1");
        assert_eq!(authenticator.check(None, client).await, Verdict::Refused);
        assert_eq!(
            authenticator.check(Some("wrong".to_string()), client).await,
            Verdict::Refused
        );
        assert!(authenticator.accepted.get().is_none());
        assert_eq!(
            authenticator
                .check(Some("secret".to_string()), client)
                .await,
            Verdict::Admitted
        );
        assert!(authenticator.accepted.get().is_some());
        // Every later request with the password is recognised, however many fail meanwhile.
        for _ in 0..SOURCE_ATTEMPTS {
            assert_ne!(
                authenticator
                    .check(Some("Secret".to_string()), client)
                    .await,
                Verdict::Admitted
            );
        }
        assert!(matches!(
            authenticator
                .check(Some("Secret".to_string()), client)
                .await,
            Verdict::Throttled { .. }
        ));
        assert_eq!(
            authenticator
                .check(Some("secret".to_string()), client)
                .await,
            Verdict::Admitted
        );
    }

    #[tokio::test]
    async fn too_many_attempts_from_one_address_stop_its_checks_only() {
        let authenticator = Authenticator::new(cheap("secret")).unwrap();
        let client = source("192.0.2.1");
        // Requests without a password do not count.
        for _ in 0..2 * SOURCE_ATTEMPTS {
            assert_eq!(authenticator.check(None, client).await, Verdict::Refused);
        }
        for _ in 0..SOURCE_ATTEMPTS {
            assert_eq!(
                authenticator.check(Some("wrong".to_string()), client).await,
                Verdict::Refused
            );
        }
        // Even the right password is not checked for the rest of the window.
        assert_eq!(
            authenticator
                .check(Some("secret".to_string()), client)
                .await,
            Verdict::Throttled { seconds: 10 }
        );
        assert_eq!(
            authenticator
                .check(Some("secret".to_string()), source("192.0.2.2"))
                .await,
            Verdict::Admitted
        );
        assert_eq!(
            authenticator
                .check(Some("secret".to_string()), client)
                .await,
            Verdict::Admitted
        );
    }

    #[test]
    fn attempts_are_limited_per_source_and_in_all_until_the_window_ends() {
        let start = Instant::now();
        let mut attempts = Attempts::default();
        let one = source("192.0.2.1");
        for _ in 0..SOURCE_ATTEMPTS {
            assert_eq!(attempts.attempt(one, start), None);
        }
        let later = start + Duration::from_secs(4);
        assert_eq!(attempts.attempt(one, later), Some(Duration::from_secs(6)));
        assert_eq!(attempts.wait(one, later), Some(Duration::from_secs(6)));
        // Another address and an unknown one go on.
        assert_eq!(attempts.wait(source("192.0.2.2"), later), None);
        assert_eq!(attempts.wait(None, later), None);
        // The penalty ends with the window, and a new window starts.
        let recovered = start + ATTEMPT_WINDOW;
        assert_eq!(attempts.wait(one, recovered), None);
        assert_eq!(attempts.attempt(one, recovered), None);
        assert_eq!(attempts.sources[&network(one.unwrap())].count, 1);

        // All addresses together are limited too, the addresses of one IPv6 /64 as one.
        let mut attempts = Attempts::default();
        for i in 0..SOURCE_ATTEMPTS {
            assert_eq!(
                attempts.attempt(source(&format!("2001:db8::{i}")), start),
                None
            );
        }
        assert!(attempts.wait(source("2001:db8::ffff"), start).is_some());
        assert_eq!(attempts.wait(source("2001:db8:0:1::1"), start), None);
        for i in SOURCE_ATTEMPTS..ALL_ATTEMPTS {
            assert_eq!(
                attempts.attempt(source(&format!("198.51.100.{i}")), start),
                None
            );
        }
        assert_eq!(
            attempts.attempt(source("203.0.113.1"), later),
            Some(Duration::from_secs(6))
        );
        // This host's own addresses are held back by their own limit only.
        assert_eq!(attempts.wait(source("127.0.0.1"), later), None);
        assert_eq!(attempts.wait(source("::ffff:127.0.0.1"), later), None);
        assert_eq!(attempts.attempt(source("::1"), start), None);
        assert!(attempts.wait(source("192.0.2.200"), later).is_some());
        assert_eq!(attempts.attempt(None, recovered), None);
        // Only windows that have not ended are kept.
        assert!(attempts.sources.is_empty());
    }
}
