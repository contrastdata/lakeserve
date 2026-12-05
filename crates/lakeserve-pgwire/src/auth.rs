//! SCRAM-SHA-256 (RFC 5802, RFC 7677) as PostgreSQL's clients speak it, checked against the
//! verifier of Lakeserve's stored password.

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use lakeserve_spark_connect::auth::ScramVerifier;
use ring::rand::{SecureRandom, SystemRandom};
use ring::{digest, hmac};

use crate::error::{PgError, code};

pub(crate) const MECHANISM: &str = "SCRAM-SHA-256";

/// A SCRAM exchange in progress, after the client's first message.
pub(crate) struct ScramExchange {
    verifier: ScramVerifier,
    client_first_bare: String,
    server_first: String,
    nonce: String,
    gs2_header: String,
}

fn invalid(message: &str) -> PgError {
    PgError::fatal(
        code::PROTOCOL_VIOLATION,
        format!("malformed SCRAM message: {message}"),
    )
}

impl ScramExchange {
    /// Starts an exchange from the client's first message, and returns the server's first.
    pub fn start(verifier: ScramVerifier, client_first: &str) -> Result<(Self, String), PgError> {
        let mut nonce = [0u8; 18];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| PgError::internal("cannot generate a nonce"))?;
        Self::start_with_nonce(verifier, client_first, &STANDARD.encode(nonce))
    }

    fn start_with_nonce(
        verifier: ScramVerifier,
        client_first: &str,
        server_nonce: &str,
    ) -> Result<(Self, String), PgError> {
        // `gs2-cbind-flag , [authzid] , client-first-bare`.
        let mut parts = client_first.splitn(3, ',');
        let flag = parts.next().ok_or_else(|| invalid("no GS2 header"))?;
        let authzid = parts.next().ok_or_else(|| invalid("no GS2 header"))?;
        let bare = parts
            .next()
            .ok_or_else(|| invalid("no client-first-bare"))?;
        match flag {
            "n" | "y" => {}
            flag if flag.starts_with("p=") => {
                return Err(PgError::fatal(
                    code::PROTOCOL_VIOLATION,
                    "channel binding is not supported: connect with channel_binding=disable or prefer",
                ));
            }
            _ => return Err(invalid("unknown channel binding flag")),
        }
        let client_nonce = bare
            .split(',')
            .find_map(|attribute| attribute.strip_prefix("r="))
            .filter(|nonce| !nonce.is_empty())
            .ok_or_else(|| invalid("no client nonce"))?;
        let nonce = format!("{client_nonce}{server_nonce}");
        let server_first = format!(
            "r={nonce},s={},i={}",
            STANDARD.encode(&verifier.salt),
            verifier.iterations
        );
        Ok((
            Self {
                verifier,
                client_first_bare: bare.to_string(),
                server_first: server_first.clone(),
                nonce,
                gs2_header: format!("{flag},{authzid},"),
            },
            server_first,
        ))
    }

    /// Checks the client's final message: `Ok(Some(server_final))` if it proves the password,
    /// `Ok(None)` if it does not.
    pub fn finish(self, client_final: &str) -> Result<Option<String>, PgError> {
        let (without_proof, proof) = client_final
            .rsplit_once(",p=")
            .ok_or_else(|| invalid("no proof"))?;
        let mut binding = None;
        let mut nonce = None;
        for attribute in without_proof.split(',') {
            if let Some(value) = attribute.strip_prefix("c=") {
                binding = Some(value);
            } else if let Some(value) = attribute.strip_prefix("r=") {
                nonce = Some(value);
            }
        }
        let binding = STANDARD
            .decode(binding.ok_or_else(|| invalid("no channel binding"))?)
            .map_err(|_| invalid("channel binding is not base64"))?;
        if binding != self.gs2_header.as_bytes() || nonce != Some(self.nonce.as_str()) {
            return Ok(None);
        }
        let proof = STANDARD
            .decode(proof)
            .map_err(|_| invalid("proof is not base64"))?;
        if proof.len() != self.verifier.stored_key.len() {
            return Ok(None);
        }
        let auth_message = format!(
            "{},{},{without_proof}",
            self.client_first_bare, self.server_first
        );
        let stored = hmac::Key::new(hmac::HMAC_SHA256, &self.verifier.stored_key);
        let signature = hmac::sign(&stored, auth_message.as_bytes());
        let client_key: Vec<u8> = proof
            .iter()
            .zip(signature.as_ref())
            .map(|(p, s)| p ^ s)
            .collect();
        let computed = digest::digest(&digest::SHA256, &client_key);
        // Compared in constant time, as an HMAC's verification compares.
        let key = hmac::Key::new(hmac::HMAC_SHA256, b"scram comparison");
        let expected = hmac::sign(&key, &self.verifier.stored_key);
        if hmac::verify(&key, computed.as_ref(), expected.as_ref()).is_err() {
            return Ok(None);
        }
        let server = hmac::Key::new(hmac::HMAC_SHA256, &self.verifier.server_key);
        let server_signature = hmac::sign(&server, auth_message.as_bytes());
        Ok(Some(format!(
            "v={}",
            STANDARD.encode(server_signature.as_ref())
        )))
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use std::num::NonZeroU32;

    use ring::pbkdf2;

    use super::*;

    /// The verifier of `password` with `salt` and `iterations`, as the server derives it from
    /// its stored hash.
    fn verifier(password: &str, salt: &[u8], iterations: u32) -> ScramVerifier {
        let mut salted = [0u8; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            NonZeroU32::new(iterations).unwrap(),
            salt,
            password.as_bytes(),
            &mut salted,
        );
        let key = hmac::Key::new(hmac::HMAC_SHA256, &salted);
        let client_key = hmac::sign(&key, b"Client Key");
        ScramVerifier {
            salt: salt.to_vec(),
            iterations,
            stored_key: digest::digest(&digest::SHA256, client_key.as_ref())
                .as_ref()
                .to_vec(),
            server_key: hmac::sign(&key, b"Server Key").as_ref().to_vec(),
        }
    }

    #[test]
    fn the_exchange_of_rfc_7677_succeeds() {
        let salt = STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let (exchange, server_first) = ScramExchange::start_with_nonce(
            verifier("pencil", &salt, 4096),
            "n,,n=user,r=rOprNGfwEbeRWgbNEkqO",
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap();
        assert_eq!(
            server_first,
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
        );
        let server_final = exchange
            .finish(
                "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                 p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            )
            .unwrap();
        assert_eq!(
            server_final.as_deref(),
            Some("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
        );
    }

    #[test]
    fn a_wrong_proof_is_refused() {
        let salt = STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let (exchange, _) = ScramExchange::start_with_nonce(
            verifier("not pencil", &salt, 4096),
            "n,,n=user,r=rOprNGfwEbeRWgbNEkqO",
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap();
        let outcome = exchange
            .finish(
                "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                 p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            )
            .unwrap();
        assert_eq!(outcome, None);
    }
}
