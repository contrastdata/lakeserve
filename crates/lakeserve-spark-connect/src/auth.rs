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
//!
//! PostgreSQL clients prove the password with SCRAM-SHA-256 instead, which needs verifier
//! material of its own ([`ScramVerifier`]): PostgreSQL drivers refuse more than 100,000
//! iterations, and the PBKDF2 hash must not double as a credential. Lakeserve writes it beside the
//! password file, as `<file>.scram` ([`write_password_files`]), with its own salt and
//! PostgreSQL's 4,096 iterations.

use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Write};
use std::net::{IpAddr, Ipv6Addr};
use std::num::NonZeroU32;
use std::ops::RangeInclusive;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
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

/// The iterations of a new SCRAM-SHA-256 verifier: PostgreSQL's default `scram_iterations`.
const SCRAM_ITERATIONS: u32 = 4096;

/// The iterations that a stored SCRAM-SHA-256 verifier may name: up to 100,000, the most that
/// tokio-postgres, node-postgres and pgJDBC accept by default.
const SCRAM_STORED_ITERATIONS: RangeInclusive<u32> = SCRAM_ITERATIONS..=100_000;

/// The start of a stored SCRAM-SHA-256 verifier, as PostgreSQL's `pg_authid.rolpassword`.
const SCRAM_SCHEME: &str = "SCRAM-SHA-256";

/// The start of the line of a SCRAM file that authenticates its verifier by the password file
/// it goes with.
const SCRAM_BINDING: &str = "for ";

#[derive(Clone)]
pub struct Password {
    iterations: NonZeroU32,
    salt: Vec<u8>,
    hash: Vec<u8>,
    /// The SCRAM-SHA-256 verifier of the same password, if the server has one.
    scram: Option<ScramVerifier>,
    /// Why the SCRAM file beside the password file was not taken, if it was there.
    scram_problem: Option<String>,
}

impl Password {
    /// The password `plain`, with a new random salt, and its SCRAM-SHA-256 verifier with
    /// another. Clients send the password in a header or a metadata entry, whose values are ASCII
    /// and lose surrounding whitespace, so a password of anything but printable ASCII, or with a
    /// space at either end, is refused.
    pub fn new(plain: &str) -> Result<Self, String> {
        Self::with_iterations(plain, ITERATIONS)
    }

    /// The password `plain` hashed with `iterations`, which tests set low to run quickly, and its
    /// SCRAM-SHA-256 verifier; the server's own files are written by [`Password::new`].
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
            scram: Some(ScramVerifier::new(plain, SCRAM_ITERATIONS)?),
            scram_problem: None,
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
            scram: None,
            scram_problem: None,
        })
    }

    /// The PBKDF2 hash of the password in the form that [`Password::from_stored`] reads.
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
/// RFC 7677), as PostgreSQL clients present it: derived from the password with a salt and
/// iterations of its own, never from the PBKDF2 hash, and stored as PostgreSQL stores it,
/// `SCRAM-SHA-256$<iterations>:<salt>$<StoredKey>:<ServerKey>` in base64.
#[derive(Clone, PartialEq, Eq)]
pub struct ScramVerifier {
    pub salt: Vec<u8>,
    pub iterations: u32,
    /// `H(HMAC(salted password, "Client Key"))`, which a client's proof must reproduce.
    pub stored_key: Vec<u8>,
    /// `HMAC(salted password, "Server Key")`, which proves the server to the client.
    pub server_key: Vec<u8>,
}

impl std::fmt::Debug for ScramVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScramVerifier")
            .field("iterations", &self.iterations)
            .finish_non_exhaustive()
    }
}

impl ScramVerifier {
    /// The verifier of `plain` with a new random salt and `iterations`.
    fn new(plain: &str, iterations: u32) -> Result<Self, String> {
        let salt: [u8; SALT_BYTES] = ring::rand::generate(&SystemRandom::new())
            .map_err(|_| "cannot generate a salt".to_string())?
            .expose();
        Ok(Self::derive(plain, salt.to_vec(), iterations))
    }

    /// The verifier of `plain` with `salt` and `iterations`.
    #[doc(hidden)]
    pub fn derive(plain: &str, salt: Vec<u8>, iterations: u32) -> Self {
        let mut salted = [0u8; HASH_BYTES];
        derive(
            NonZeroU32::new(iterations).unwrap_or(NonZeroU32::MIN),
            &salt,
            plain.as_bytes(),
            &mut salted,
        );
        let salted = hmac::Key::new(hmac::HMAC_SHA256, &salted);
        let client_key = hmac::sign(&salted, b"Client Key");
        Self {
            salt,
            iterations,
            stored_key: digest::digest(&digest::SHA256, client_key.as_ref())
                .as_ref()
                .to_vec(),
            server_key: hmac::sign(&salted, b"Server Key").as_ref().to_vec(),
        }
    }

    /// The verifier in PostgreSQL's form.
    pub fn to_stored(&self) -> String {
        format!(
            "{SCRAM_SCHEME}${}:{}${}:{}",
            self.iterations,
            STANDARD.encode(&self.salt),
            STANDARD.encode(&self.stored_key),
            STANDARD.encode(&self.server_key)
        )
    }

    /// The verifier stored as `stored` by [`ScramVerifier::to_stored`].
    pub fn from_stored(stored: &str) -> Result<Self, String> {
        let invalid = || {
            format!(
                "the SCRAM verifier is not of the form                  {SCRAM_SCHEME}$<iterations>:<salt>$<StoredKey>:<ServerKey>"
            )
        };
        let rest = stored
            .trim()
            .strip_prefix(SCRAM_SCHEME)
            .and_then(|rest| rest.strip_prefix('$'))
            .ok_or_else(invalid)?;
        let (parameters, keys) = rest.split_once('$').ok_or_else(invalid)?;
        let (iterations, salt) = parameters.split_once(':').ok_or_else(invalid)?;
        let (stored_key, server_key) = keys.split_once(':').ok_or_else(invalid)?;
        let iterations: u32 = iterations.parse().map_err(|_| invalid())?;
        let decode = |text: &str, len: Option<usize>| {
            STANDARD
                .decode(text)
                .ok()
                .filter(|bytes| len.is_none_or(|len| bytes.len() == len) && !bytes.is_empty())
                .ok_or_else(invalid)
        };
        let verifier = Self {
            salt: decode(salt, None)?,
            iterations,
            stored_key: decode(stored_key, Some(HASH_BYTES))?,
            server_key: decode(server_key, Some(HASH_BYTES))?,
        };
        if verifier.salt.len() < SALT_BYTES {
            return Err(invalid());
        }
        if !SCRAM_STORED_ITERATIONS.contains(&iterations) {
            return Err(format!(
                "the SCRAM verifier is stored with {iterations} iterations, outside {} to {},                  which PostgreSQL drivers accept",
                SCRAM_STORED_ITERATIONS.start(),
                SCRAM_STORED_ITERATIONS.end()
            ));
        }
        Ok(verifier)
    }
}

impl Password {
    /// The SCRAM-SHA-256 verifier of the password, if the server has one: a password read from an
    /// older file has none.
    pub fn scram_verifier(&self) -> Option<&ScramVerifier> {
        self.scram.as_ref()
    }

    /// Why PostgreSQL clients cannot prove the password with SCRAM-SHA-256, if the SCRAM file
    /// beside its password file was there but could not be taken.
    pub fn scram_problem(&self) -> Option<&str> {
        self.scram_problem.as_deref()
    }

    /// What the SCRAM file of the password holds: the verifier, and its HMAC under the
    /// password's PBKDF2 hash, which only the password file holds, so that neither a SCRAM file
    /// left from another password nor one changed apart from the password file is taken.
    fn scram_file(&self) -> Option<String> {
        let verifier = self.scram.as_ref()?;
        Some(format!(
            "{}\n{SCRAM_BINDING}{}\n",
            verifier.to_stored(),
            self.binding(verifier)
        ))
    }

    fn binding(&self, verifier: &ScramVerifier) -> String {
        let key = hmac::Key::new(hmac::HMAC_SHA256, &self.hash);
        STANDARD_NO_PAD.encode(hmac::sign(&key, verifier.to_stored().as_bytes()))
    }

    /// The password with the verifier of its SCRAM file `contents`, as [`write_password_files`]
    /// wrote it.
    fn with_scram_file(mut self, contents: &str) -> Result<Self, String> {
        let mut lines = contents
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty());
        let verifier = ScramVerifier::from_stored(lines.next().unwrap_or_default())?;
        let binding = lines
            .next()
            .and_then(|line| line.strip_prefix(SCRAM_BINDING));
        if binding != Some(self.binding(&verifier).as_str()) || lines.next().is_some() {
            return Err(
                "the SCRAM verifier was written for another password: delete the password file \
                 and its .scram file and write them again with `lakeserve password --file PATH`"
                    .to_string(),
            );
        }
        self.scram = Some(verifier);
        Ok(self)
    }
}

/// The file of the SCRAM-SHA-256 verifier that goes with the password file `file`:
/// `<file>.scram`.
pub fn scram_file(file: &Path) -> PathBuf {
    let mut name = file.as_os_str().to_owned();
    name.push(".scram");
    PathBuf::from(name)
}

/// Writes `password` to `file` and its SCRAM-SHA-256 verifier to [`scram_file`], both readable
/// by their owner only. An existing password file is left as it is, and is an error; a SCRAM file
/// without its password file, left from an earlier one, is replaced.
///
/// Each is written whole under a name of its own first. The SCRAM file is put in place before
/// the password file, which appears whole or not at all: a password file never stands without
/// the verifier written with it, and a failure leaves no password file to stop a retry.
///
/// Writers of the same directory take turns, from the check for an existing password file to the
/// publication of both files, so that one writer cannot replace the SCRAM file of another whose
/// password file then wins.
pub fn write_password_files(file: &Path, password: &Password) -> Result<(), String> {
    let scram = password
        .scram_file()
        .ok_or("the password has no SCRAM verifier to write")?;
    let _claim = claim_directory(file).map_err(|e| {
        format!(
            "cannot create the password file {}: cannot lock its directory: {e}",
            file.display()
        )
    })?;
    if file.exists() {
        return Err(format!(
            "cannot create the password file {}: it exists",
            file.display()
        ));
    }
    let path = scram_file(file);
    let staged_scram = write_staged(&path, &scram)
        .map_err(|e| format!("cannot create the SCRAM file {}: {e}", path.display()))?;
    let staged_password = match write_staged(file, &format!("{}\n", password.to_stored())) {
        Ok(staged) => staged,
        Err(e) => {
            let _ = std::fs::remove_file(&staged_scram);
            return Err(format!(
                "cannot create the password file {}: {e}",
                file.display()
            ));
        }
    };
    if let Err(e) = std::fs::rename(&staged_scram, &path) {
        let _ = std::fs::remove_file(&staged_scram);
        let _ = std::fs::remove_file(&staged_password);
        return Err(format!(
            "cannot create the SCRAM file {}: {e}",
            path.display()
        ));
    }
    // A hard link puts the password file in place whole, and fails if one appeared meanwhile.
    let published = std::fs::hard_link(&staged_password, file);
    let _ = std::fs::remove_file(&staged_password);
    published.map_err(|e| format!("cannot create the password file {}: {e}", file.display()))
}

/// An exclusive lock on the directory of `file`, held until the returned file is dropped, which
/// the system also releases if the process dies, so that no lock is ever left behind.
fn claim_directory(file: &Path) -> std::io::Result<File> {
    let directory = match file.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let opened = File::open(directory)?;
    loop {
        // SAFETY: `flock` takes a descriptor that `opened` owns and keeps open, and an
        // operation flag; it touches no memory of the process.
        let locked =
            unsafe { libc::flock(std::os::fd::AsRawFd::as_raw_fd(&opened), libc::LOCK_EX) };
        if locked == 0 {
            return Ok(opened);
        }
        let error = std::io::Error::last_os_error();
        if error.kind() != std::io::ErrorKind::Interrupted {
            return Err(error);
        }
    }
}

/// Writes `contents` to a new file beside `path`, under a name of its own, readable by its owner
/// only, and returns its name.
fn write_staged(path: &Path, contents: &str) -> std::io::Result<PathBuf> {
    let mut suffix = [0u8; 8];
    SystemRandom::new()
        .fill(&mut suffix)
        .map_err(|_| std::io::Error::other("cannot generate a file name"))?;
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".{}.tmp", u64::from_be_bytes(suffix)));
    let staged = PathBuf::from(name);
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&staged)
        .and_then(|mut f| {
            f.write_all(contents.as_bytes())?;
            f.sync_all()
        });
    match written {
        Ok(()) => Ok(staged),
        Err(e) => {
            let _ = std::fs::remove_file(&staged);
            Err(e)
        }
    }
}

/// The contents of a credential file, which must be owned by the user the server runs as (or
/// by root) and writable by its owner only: a file that another user could change could change
/// the password the server accepts. The file opened is the one checked.
fn read_credential_file(path: &Path) -> std::io::Result<String> {
    let mut opened = File::open(path)?;
    let metadata = opened.metadata()?;
    // SAFETY: `geteuid` takes no arguments, cannot fail and only reads the process's user ID.
    let user = unsafe { libc::geteuid() };
    if metadata.uid() != user && metadata.uid() != 0 {
        return Err(std::io::Error::other(format!(
            "it is owned by the user ID {}, not by the user the server runs as ({user})",
            metadata.uid()
        )));
    }
    if metadata.mode() & 0o022 != 0 {
        return Err(std::io::Error::other(format!(
            "users other than its owner may write it (mode {:o}): make it writable by its \
             owner only, as with `chmod 600`",
            metadata.mode() & 0o777
        )));
    }
    if metadata.mode() & 0o044 != 0 {
        log::warn!(
            "{} is readable by users other than its owner (mode {:o}): make it readable by its \
             owner only, as with `chmod 600`",
            path.display(),
            metadata.mode() & 0o777
        );
    }
    let mut contents = String::new();
    opened.read_to_string(&mut contents)?;
    Ok(contents)
}

/// The password of `file`, as [`write_password_files`] wrote it, with the SCRAM-SHA-256
/// verifier of [`scram_file`] if there is one: a file written before Lakeserve wrote one has
/// none, and PostgreSQL clients cannot prove the password with SCRAM until it is written again.
/// A SCRAM file that cannot be taken fails only SCRAM, as [`Password::scram_problem`] tells: the
/// other endpoints, and PostgreSQL clients that send the password in clear, need none.
pub fn read_password_files(file: &Path) -> Result<Password, String> {
    let stored = read_credential_file(file)
        .map_err(|e| format!("cannot read the password from {}: {e}", file.display()))?;
    let password =
        Password::from_stored(&stored).map_err(|e| format!("{}: {e}", file.display()))?;
    let path = scram_file(file);
    let problem = match read_credential_file(&path) {
        Ok(contents) => match password.clone().with_scram_file(&contents) {
            Ok(password) => return Ok(password),
            Err(e) => format!("{}: {e}", path.display()),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(password),
        Err(e) => format!(
            "cannot read the SCRAM verifier from {}: {e}",
            path.display()
        ),
    };
    log::warn!("{problem}: PostgreSQL clients cannot prove the password with SCRAM-SHA-256");
    Ok(Password {
        scram_problem: Some(problem),
        ..password
    })
}

/// Why a PostgreSQL client cannot prove a password that has no SCRAM-SHA-256 verifier.
pub const NO_SCRAM_VERIFIER: &str = "the server's password has no SCRAM-SHA-256 verifier for \
     PostgreSQL clients, as its password file was written before Lakeserve wrote one: the operator \
     must write the password again with `lakeserve password --file PATH`, which also writes \
     PATH.scram, or set pg.password_auth = \"password\" for clients over TLS";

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
    /// itself with [`Authenticator::check_proof`], after asking [`Authenticator::throttled`]
    /// before the exchange starts; [`NO_SCRAM_VERIFIER`] if the password has none.
    pub fn scram_verifier(&self) -> Result<ScramVerifier, String> {
        match (
            self.password.scram_verifier(),
            self.password.scram_problem(),
        ) {
            (Some(verifier), _) => Ok(verifier.clone()),
            (None, Some(problem)) => Err(format!(
                "the server's SCRAM-SHA-256 verifier for PostgreSQL clients cannot be used: \
                 {problem}"
            )),
            (None, None) => Err(NO_SCRAM_VERIFIER.to_string()),
        }
    }

    /// The verdict on a client at `source` that has yet to prove the password, if too many
    /// passwords have been tried for it to try one now.
    pub fn throttled(&self, source: Option<IpAddr>) -> Option<Verdict> {
        self.attempts().wait(source, Instant::now()).map(throttled)
    }

    /// Checks a proof of the password from `source` that an endpoint verifies itself with
    /// `verify`, which is quick, against the attempts of `source` and of all addresses at once:
    /// no proof is verified once they are spent, however many exchanges passed
    /// [`Authenticator::throttled`] together, and one that fails counts as an attempt. One that
    /// succeeds does not count, as a pool's connections each prove the password; an exchange
    /// abandoned before its proof tested no guess and does not count either.
    pub fn check_proof(&self, source: Option<IpAddr>, verify: impl FnOnce() -> bool) -> Verdict {
        let mut attempts = self.attempts();
        let now = Instant::now();
        if let Some(wait) = attempts.wait(source, now) {
            return throttled(wait);
        }
        if verify() {
            return Verdict::Admitted;
        }
        let _ = attempts.attempt(source, now);
        Verdict::Refused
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

    #[test]
    fn a_scram_verifier_is_derived_as_postgresql_derives_it() {
        let salt = STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let stored = "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$\
                      WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:\
                      wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU=";
        let verifier = ScramVerifier::derive("pencil", salt, 4096);
        assert_eq!(verifier.to_stored(), stored);
        assert!(ScramVerifier::from_stored(stored).unwrap() == verifier);
    }

    #[test]
    fn a_new_password_has_a_scram_verifier_of_its_own_that_drivers_accept() {
        let password = Password::new("correct horse").unwrap();
        let verifier = password.scram_verifier().unwrap();
        assert_eq!(verifier.iterations, 4096);
        assert_ne!(verifier.salt, password.salt);
        // The PBKDF2 hash is not the salted password of SCRAM, so it proves nothing over SCRAM.
        let from_hash = hmac::sign(
            &hmac::Key::new(hmac::HMAC_SHA256, &password.hash),
            b"Client Key",
        );
        assert_ne!(
            digest::digest(&digest::SHA256, from_hash.as_ref()).as_ref(),
            verifier.stored_key.as_slice()
        );
        assert!(*verifier == ScramVerifier::derive("correct horse", verifier.salt.clone(), 4096));
        // A password read from its stored hash alone has none.
        assert!(
            Password::from_stored(&password.to_stored())
                .unwrap()
                .scram_verifier()
                .is_none()
        );
    }

    #[test]
    fn a_stored_scram_verifier_must_be_well_formed_and_acceptable_to_drivers() {
        let verifier = ScramVerifier::derive("pencil", vec![7; SALT_BYTES], 4096);
        let key = STANDARD.encode([1; HASH_BYTES]);
        let salt = STANDARD.encode([2; SALT_BYTES]);
        for invalid in [
            String::new(),
            "SCRAM-SHA-256".to_string(),
            format!("SCRAM-SHA-1$4096:{salt}${key}:{key}"),
            format!("SCRAM-SHA-256$4096:{salt}${key}"),
            format!("SCRAM-SHA-256$x:{salt}${key}:{key}"),
            format!("SCRAM-SHA-256$4096:AAAA${key}:{key}"),
            format!("SCRAM-SHA-256$4096:{salt}$AAAA:{key}"),
            format!("SCRAM-SHA-256$4096:{salt}${key}:!!"),
            format!("SCRAM-SHA-256$4095:{salt}${key}:{key}"),
            format!("SCRAM-SHA-256$100001:{salt}${key}:{key}"),
            format!("SCRAM-SHA-256$600000:{salt}${key}:{key}"),
        ] {
            assert!(ScramVerifier::from_stored(&invalid).is_err(), "{invalid}");
        }
        assert!(ScramVerifier::from_stored(&format!("{}\n", verifier.to_stored())).is_ok());
        assert!(
            ScramVerifier::from_stored(&format!("SCRAM-SHA-256$100000:{salt}${key}:{key}")).is_ok()
        );
    }

    #[test]
    fn password_files_carry_the_scram_verifier_of_their_own_password_only() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        // Read back, a password file must name the iterations a new password gets.
        let password = Password::new("secret").unwrap();
        write_password_files(&file, &password).unwrap();
        assert_eq!(scram_file(&file), dir.path().join("password.scram"));
        let read = read_password_files(&file).unwrap();
        assert!(read.verify("secret"));
        assert!(read.scram_verifier() == password.scram_verifier());
        let mode = |path: &Path| {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(path).unwrap().permissions().mode() & 0o777
        };
        assert_eq!(mode(&file), 0o600);
        assert_eq!(mode(&scram_file(&file)), 0o600);
        // The password file holds the PBKDF2 hash alone, as before, for any older reader.
        let stored = std::fs::read_to_string(&file).unwrap();
        assert_eq!(stored, format!("{}\n", password.to_stored()));
        // An existing password file is not replaced, nor its verifier.
        let scram = std::fs::read_to_string(scram_file(&file)).unwrap();
        assert!(write_password_files(&file, &cheap("other")).is_err());
        assert_eq!(std::fs::read_to_string(scram_file(&file)).unwrap(), scram);

        // A file from before has no verifier, which PostgreSQL clients are told about.
        std::fs::remove_file(scram_file(&file)).unwrap();
        let old = read_password_files(&file).unwrap();
        assert!(old.scram_verifier().is_none());
        let authenticator = Authenticator::new(old).unwrap();
        let error = authenticator.scram_verifier().err().unwrap();
        assert!(error.contains("lakeserve password --file PATH"), "{error}");

        // A verifier left from another password is refused, not used.
        std::fs::remove_file(&file).unwrap();
        write_password_files(&file, &Password::new("secret").unwrap()).unwrap();
        let stale = std::fs::read_to_string(scram_file(&file)).unwrap();
        std::fs::remove_file(&file).unwrap();
        std::fs::remove_file(scram_file(&file)).unwrap();
        write_password_files(&file, &Password::new("rotated").unwrap()).unwrap();
        std::fs::write(scram_file(&file), stale).unwrap();
        // It fails SCRAM only: Spark Connect, HTTP and passwords in clear need no verifier.
        let read = read_password_files(&file).unwrap();
        assert!(read.verify("rotated"));
        assert!(read.scram_verifier().is_none());
        let error = Authenticator::new(read)
            .unwrap()
            .scram_verifier()
            .err()
            .unwrap();
        assert!(error.contains("another password"), "{error}");
    }

    /// Writers racing for the same password file leave it with the verifier of the one that
    /// reported success, whichever wins.
    #[test]
    fn concurrent_writers_leave_the_winners_verifier() {
        // Read back, a password file must have the iterations a new password gets.
        let passwords = (0..8)
            .map(|writer| {
                let plain = format!("secret-{writer}");
                let password = Password::new(&plain).unwrap();
                (plain, password)
            })
            .collect::<Vec<_>>();
        for round in 0..10 {
            let dir = tempfile::tempdir().unwrap();
            let file = dir.path().join("password");
            let barrier = Arc::new(std::sync::Barrier::new(passwords.len()));
            let writers = passwords
                .iter()
                .cloned()
                .map(|(plain, password)| {
                    let (file, barrier) = (file.clone(), Arc::clone(&barrier));
                    std::thread::spawn(move || {
                        barrier.wait();
                        write_password_files(&file, &password).map(|()| plain)
                    })
                })
                .collect::<Vec<_>>();
            let winners = writers
                .into_iter()
                .filter_map(|writer| writer.join().unwrap().ok())
                .collect::<Vec<_>>();
            assert_eq!(winners.len(), 1, "round {round}: {winners:?}");
            let read = read_password_files(&file).unwrap();
            assert!(read.verify(&winners[0]), "round {round}");
            assert!(
                read.scram_problem().is_none(),
                "round {round}: {:?}",
                read.scram_problem()
            );
            assert!(read.scram_verifier().is_some(), "round {round}");
        }
    }

    #[test]
    fn a_scram_verifier_changed_apart_from_its_password_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        write_password_files(&file, &Password::new("secret").unwrap()).unwrap();
        // A verifier of another password with the line that binds it rewritten is not taken:
        // the binding is keyed by the password file's hash, which a writer of the SCRAM file
        // alone does not know.
        let forged = cheap("forged").scram.unwrap().to_stored();
        let contents = std::fs::read_to_string(scram_file(&file)).unwrap();
        let binding = contents.lines().nth(1).unwrap();
        std::fs::write(scram_file(&file), format!("{forged}\n{binding}\n")).unwrap();
        let read = read_password_files(&file).unwrap();
        assert!(read.scram_verifier().is_none());
        assert!(read.scram_problem().is_some());
    }

    #[test]
    fn credential_files_that_others_may_write_are_refused() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("password");
        write_password_files(&file, &Password::new("secret").unwrap()).unwrap();
        // The SCRAM file writable by others fails SCRAM only.
        std::fs::set_permissions(scram_file(&file), std::fs::Permissions::from_mode(0o666))
            .unwrap();
        let read = read_password_files(&file).unwrap();
        assert!(read.scram_verifier().is_none());
        assert!(read.scram_problem().unwrap().contains("write"));
        // The password file writable by others is refused.
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o620)).unwrap();
        let error = read_password_files(&file).err().unwrap();
        assert!(error.contains("write"), "{error}");
    }

    #[test]
    fn a_failed_write_leaves_no_password_file_and_no_staged_files() {
        let dir = tempfile::tempdir().unwrap();
        // The SCRAM file cannot be put in place over a directory of its name.
        let file = dir.path().join("password");
        std::fs::create_dir(scram_file(&file)).unwrap();
        std::fs::write(scram_file(&file).join("keep"), "x").unwrap();
        assert!(write_password_files(&file, &cheap("secret")).is_err());
        assert!(!file.exists());
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("password.scram")]);
        // Once the obstacle is gone, a retry succeeds.
        std::fs::remove_dir_all(scram_file(&file)).unwrap();
        write_password_files(&file, &Password::new("secret").unwrap()).unwrap();
        assert!(
            read_password_files(&file)
                .unwrap()
                .scram_verifier()
                .is_some()
        );
    }

    #[test]
    fn a_proof_is_checked_against_the_attempts_when_it_is_verified() {
        let authenticator = Authenticator::new(cheap("secret")).unwrap();
        let client = source("192.0.2.1");
        // Exchanges that all passed the check before they started are each held to the limit
        // as their proofs arrive.
        for _ in 0..SOURCE_ATTEMPTS {
            assert!(authenticator.throttled(client).is_none());
        }
        for _ in 0..SOURCE_ATTEMPTS {
            assert_eq!(
                authenticator.check_proof(client, || false),
                Verdict::Refused
            );
        }
        let mut verified = false;
        let verdict = authenticator.check_proof(client, || {
            verified = true;
            true
        });
        assert!(matches!(verdict, Verdict::Throttled { .. }), "{verdict:?}");
        assert!(
            !verified,
            "a proof is not verified once the attempts are spent"
        );
        // Proofs that succeed do not count, so a pool may open many connections at once.
        let other = source("192.0.2.2");
        for _ in 0..3 * ALL_ATTEMPTS {
            assert_eq!(authenticator.check_proof(other, || true), Verdict::Admitted);
        }
    }
}
