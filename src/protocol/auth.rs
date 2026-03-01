//! Authentication logic using Ed25519 signatures

use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use rand::RngCore;

/// Authenticator handles challenge-response authentication
pub struct Authenticator;

impl Authenticator {
    /// Generate a random 32-byte challenge
    pub fn generate_challenge() -> [u8; 32] {
        let mut nonce = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut nonce);
        nonce
    }

    /// Verify an Ed25519 signature over a challenge
    ///
    /// The peer_id is the Ed25519 public key (32 bytes).
    /// The signature should be the Ed25519 signature (64 bytes) over the challenge.
    pub fn verify_signature(
        peer_id: &[u8; 32],
        challenge: &[u8; 32],
        signature: &[u8; 64],
    ) -> bool {
        // Parse the public key
        let verifying_key = match VerifyingKey::from_bytes(peer_id) {
            Ok(key) => key,
            Err(_) => return false,
        };

        // Parse the signature
        let sig = Signature::from_bytes(signature);

        // Verify
        verifying_key.verify(challenge, &sig).is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};

    fn generate_signing_key() -> SigningKey {
        let mut secret = [0u8; 32];
        rand::thread_rng().fill_bytes(&mut secret);
        SigningKey::from_bytes(&secret)
    }

    #[test]
    fn test_generate_unique_challenges() {
        let c1 = Authenticator::generate_challenge();
        let c2 = Authenticator::generate_challenge();
        let c3 = Authenticator::generate_challenge();

        // Challenges should be unique (extremely unlikely to collide)
        assert_ne!(c1, c2);
        assert_ne!(c2, c3);
        assert_ne!(c1, c3);
    }

    #[test]
    fn test_valid_signature_verifies() {
        // Generate a keypair
        let signing_key = generate_signing_key();
        let verifying_key = signing_key.verifying_key();

        // Generate a challenge and sign it
        let challenge = Authenticator::generate_challenge();
        let signature = signing_key.sign(&challenge);

        // Verify should succeed
        let peer_id: [u8; 32] = verifying_key.to_bytes();
        let sig_bytes: [u8; 64] = signature.to_bytes();

        assert!(Authenticator::verify_signature(
            &peer_id, &challenge, &sig_bytes
        ));
    }

    #[test]
    fn test_invalid_signature_fails() {
        // Generate a keypair
        let signing_key = generate_signing_key();
        let verifying_key = signing_key.verifying_key();

        // Generate a challenge
        let challenge = Authenticator::generate_challenge();

        // Create an invalid signature (all zeros)
        let invalid_sig = [0u8; 64];

        // Verify should fail
        let peer_id: [u8; 32] = verifying_key.to_bytes();

        assert!(!Authenticator::verify_signature(
            &peer_id,
            &challenge,
            &invalid_sig
        ));
    }

    #[test]
    fn test_wrong_challenge_fails() {
        // Generate a keypair
        let signing_key = generate_signing_key();
        let verifying_key = signing_key.verifying_key();

        // Generate two different challenges
        let challenge1 = Authenticator::generate_challenge();
        let challenge2 = Authenticator::generate_challenge();

        // Sign challenge1
        let signature = signing_key.sign(&challenge1);

        // Verify with challenge2 should fail
        let peer_id: [u8; 32] = verifying_key.to_bytes();
        let sig_bytes: [u8; 64] = signature.to_bytes();

        assert!(!Authenticator::verify_signature(
            &peer_id,
            &challenge2,
            &sig_bytes
        ));
    }
}
