//! SCRAM-SHA-256 (RFC 5802, RFC 7677) as PostgreSQL's clients speak it, checked against the
//! SCRAM verifier that Lakeserve keeps for its password.

use std::collections::HashSet;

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

/// The client's final message, parsed.
pub(crate) struct ClientFinal {
    without_proof: String,
    binding: Vec<u8>,
    nonce: String,
    proof: Vec<u8>,
}

fn invalid(message: &str) -> PgError {
    PgError::fatal(
        code::PROTOCOL_VIOLATION,
        format!("malformed SCRAM message: {message}"),
    )
}

fn unsupported(message: &str) -> PgError {
    PgError::fatal(code::FEATURE_NOT_SUPPORTED, message.to_string())
}

/// The attributes of a SCRAM message, `name=value` with single-letter names, checked to name
/// each attribute once.
fn attributes(message: &str) -> Result<Vec<(char, &str)>, PgError> {
    let mut seen = HashSet::new();
    message
        .split(',')
        .map(|attribute| {
            let mut chars = attribute.chars();
            let (Some(name), Some('=')) = (chars.next(), chars.next()) else {
                return Err(invalid("an attribute is not of the form name=value"));
            };
            if !name.is_ascii_alphabetic() {
                return Err(invalid("an attribute name is not a letter"));
            }
            if !seen.insert(name) {
                return Err(invalid(&format!("the attribute {name} appears twice")));
            }
            Ok((name, &attribute[2..]))
        })
        .collect()
}

/// Whether `nonce` is printable ASCII without commas, as RFC 5802's `c-nonce`.
fn is_nonce(nonce: &str) -> bool {
    !nonce.is_empty()
        && nonce
            .bytes()
            .all(|b| (0x21..=0x7e).contains(&b) && b != b',')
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
        if authzid.starts_with("a=") {
            return Err(unsupported(
                "client uses an authorization identity, which is not supported",
            ));
        }
        if !authzid.is_empty() {
            return Err(invalid(
                "the authorization identity is not of the form a=name",
            ));
        }
        // `[reserved-mext ,] username , nonce [, extensions]`.
        let attributes = attributes(bare)?;
        if attributes.first().is_some_and(|(name, _)| *name == 'm') {
            return Err(unsupported(
                "client requires a SCRAM extension, which is not supported",
            ));
        }
        let client_nonce = match attributes.as_slice() {
            [('n', _), ('r', nonce), ..] => *nonce,
            [('n', _), ..] => return Err(invalid("no client nonce")),
            _ => return Err(invalid("no user name")),
        };
        if !is_nonce(client_nonce) {
            return Err(invalid("the client nonce is not printable"));
        }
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

    /// Parses the client's final message,
    /// `channel-binding , nonce [, extensions] , proof`.
    pub fn parse_final(client_final: &str) -> Result<ClientFinal, PgError> {
        let (without_proof, _) = client_final
            .rsplit_once(',')
            .ok_or_else(|| invalid("no proof"))?;
        let attributes = attributes(client_final)?;
        let (binding, nonce, proof) = match attributes.as_slice() {
            [('c', binding), ('r', nonce), extensions @ .., ('p', proof)]
                if extensions
                    .iter()
                    .all(|(name, _)| !matches!(name, 'c' | 'r' | 'p')) =>
            {
                (*binding, *nonce, *proof)
            }
            [('c', _), ('r', _), .., ('p', _)] => {
                return Err(invalid("an attribute appears twice"));
            }
            [('c', _), ('r', _), ..] => return Err(invalid("no proof")),
            [('c', _), ..] => return Err(invalid("no nonce")),
            _ => return Err(invalid("no channel binding")),
        };
        Ok(ClientFinal {
            without_proof: without_proof.to_string(),
            binding: STANDARD
                .decode(binding)
                .map_err(|_| invalid("channel binding is not base64"))?,
            nonce: nonce.to_string(),
            proof: STANDARD
                .decode(proof)
                .map_err(|_| invalid("proof is not base64"))?,
        })
    }

    /// Checks the client's final message: the server's final if it proves the password, `None`
    /// if it does not. This is quick, and called under the server's count of attempts.
    pub fn verify(&self, client_final: &ClientFinal) -> Option<String> {
        if client_final.binding != self.gs2_header.as_bytes() || client_final.nonce != self.nonce {
            return None;
        }
        let proof = &client_final.proof;
        if proof.len() != self.verifier.stored_key.len() {
            return None;
        }
        let auth_message = format!(
            "{},{},{}",
            self.client_first_bare, self.server_first, client_final.without_proof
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
            return None;
        }
        let server = hmac::Key::new(hmac::HMAC_SHA256, &self.verifier.server_key);
        let server_signature = hmac::sign(&server, auth_message.as_bytes());
        Some(format!("v={}", STANDARD.encode(server_signature.as_ref())))
    }

    /// Parses and checks the client's final message: `Ok(Some(server_final))` if it proves the
    /// password, `Ok(None)` if it does not.
    #[cfg(test)]
    pub fn finish(self, client_final: &str) -> Result<Option<String>, PgError> {
        Ok(self.verify(&Self::parse_final(client_final)?))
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

    fn start(client_first: &str) -> Result<(ScramExchange, String), PgError> {
        let salt = STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        ScramExchange::start_with_nonce(
            verifier("pencil", &salt, 4096),
            client_first,
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
    }

    #[test]
    fn a_first_message_outside_the_grammar_of_rfc_5802_is_refused() {
        for (client_first, sqlstate) in [
            // An authorization identity, which Lakeserve does not support.
            ("n,a=admin,n=user,r=abc", code::FEATURE_NOT_SUPPORTED),
            // A mandatory extension.
            ("n,,m=ext,n=user,r=abc", code::FEATURE_NOT_SUPPORTED),
            ("n,x,n=user,r=abc", code::PROTOCOL_VIOLATION),
            ("n,,n=user,r=abc,r=def", code::PROTOCOL_VIOLATION),
            ("n,,n=user,n=other,r=abc", code::PROTOCOL_VIOLATION),
            ("n,,n=user,r=abc,x=1,x=2", code::PROTOCOL_VIOLATION),
            ("n,,r=abc,n=user", code::PROTOCOL_VIOLATION),
            ("n,,n=user", code::PROTOCOL_VIOLATION),
            ("n,,n=user,r=", code::PROTOCOL_VIOLATION),
            ("n,,n=user,r=a\u{7f}", code::PROTOCOL_VIOLATION),
            ("n,,n=user,r=abc,junk", code::PROTOCOL_VIOLATION),
            ("q,,n=user,r=abc", code::PROTOCOL_VIOLATION),
        ] {
            let error = start(client_first).err().unwrap();
            assert_eq!(error.code, sqlstate, "{client_first}: {}", error.message);
        }
        // Extensions that are not mandatory are allowed, as is an empty user name, which
        // PostgreSQL's clients send.
        assert!(start("n,,n=,r=abc,x=1").is_ok());
        assert!(start("y,,n=user,r=abc").is_ok());
    }

    #[test]
    fn a_final_message_outside_the_grammar_of_rfc_5802_is_refused() {
        let nonce = "rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
        let proof = "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        for client_final in [
            format!("r={nonce},c=biws,{proof}"),
            format!("c=biws,c=biws,r={nonce},{proof}"),
            format!("c=biws,r={nonce},r={nonce},{proof}"),
            format!("c=biws,r={nonce},{proof},{proof}"),
            format!("c=biws,r={nonce},x=1,x=2,{proof}"),
            format!("c=biws,r={nonce}"),
            format!("c=biws,{proof}"),
            format!("c=biws,r={nonce},{proof},x=1"),
            format!("c=!!,r={nonce},{proof}"),
            format!("c=biws,r={nonce},p=!!"),
        ] {
            let error = ScramExchange::parse_final(&client_final).err().unwrap();
            assert_eq!(error.code, code::PROTOCOL_VIOLATION, "{client_final}");
        }
        // An extension between the nonce and the proof is part of the signed message.
        let (exchange, _) = start("n,,n=user,r=rOprNGfwEbeRWgbNEkqO").unwrap();
        let parsed = ScramExchange::parse_final(&format!("c=biws,r={nonce},x=1,{proof}")).unwrap();
        assert_eq!(exchange.verify(&parsed), None);
    }
}
