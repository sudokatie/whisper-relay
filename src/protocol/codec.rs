//! Binary codec for protocol messages

use super::types::{MessageType, RelayMessage, SendStatus};
use std::io::{Cursor, Read};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum CodecError {
    #[error("Invalid message type: {0}")]
    InvalidMessageType(u8),
    #[error("Invalid send status: {0}")]
    InvalidSendStatus(u8),
    #[error("Message too short: expected {expected}, got {actual}")]
    TooShort { expected: usize, actual: usize },
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Invalid UTF-8: {0}")]
    Utf8(#[from] std::string::FromUtf8Error),
}

pub struct RelayCodec;

impl RelayCodec {
    pub fn encode(msg: &RelayMessage) -> Vec<u8> {
        let mut buf = Vec::new();
        match msg {
            RelayMessage::AuthChallenge { nonce } => {
                buf.push(MessageType::AuthChallenge as u8);
                buf.extend_from_slice(nonce);
            }
            RelayMessage::AuthResponse { peer_id, signature } => {
                buf.push(MessageType::AuthResponse as u8);
                buf.extend_from_slice(peer_id);
                buf.extend_from_slice(signature);
            }
            RelayMessage::AuthSuccess => {
                buf.push(MessageType::AuthSuccess as u8);
            }
            RelayMessage::AuthFailure { reason } => {
                buf.push(MessageType::AuthFailure as u8);
                let bytes = reason.as_bytes();
                buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
                buf.extend_from_slice(bytes);
            }
            RelayMessage::Send {
                recipient,
                message_id,
                payload,
            } => {
                buf.push(MessageType::Send as u8);
                buf.extend_from_slice(recipient);
                buf.extend_from_slice(message_id);
                buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                buf.extend_from_slice(payload);
            }
            RelayMessage::Receive {
                sender,
                message_id,
                timestamp,
                payload,
            } => {
                buf.push(MessageType::Receive as u8);
                buf.extend_from_slice(sender);
                buf.extend_from_slice(message_id);
                buf.extend_from_slice(&timestamp.to_be_bytes());
                buf.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                buf.extend_from_slice(payload);
            }
            RelayMessage::Ack { message_id } => {
                buf.push(MessageType::Ack as u8);
                buf.extend_from_slice(message_id);
            }
            RelayMessage::SendAck { message_id, status } => {
                buf.push(MessageType::SendAck as u8);
                buf.extend_from_slice(message_id);
                buf.push(*status as u8);
            }
            RelayMessage::FetchPending => {
                buf.push(MessageType::FetchPending as u8);
            }
            RelayMessage::PendingCount { count } => {
                buf.push(MessageType::PendingCount as u8);
                buf.extend_from_slice(&count.to_be_bytes());
            }
            RelayMessage::Error { code, message } => {
                buf.push(MessageType::Error as u8);
                buf.push(*code);
                let bytes = message.as_bytes();
                buf.extend_from_slice(&(bytes.len() as u16).to_be_bytes());
                buf.extend_from_slice(bytes);
            }
            RelayMessage::Ping => {
                buf.push(MessageType::Ping as u8);
            }
            RelayMessage::Pong => {
                buf.push(MessageType::Pong as u8);
            }
        }
        buf
    }

    pub fn decode(data: &[u8]) -> Result<RelayMessage, CodecError> {
        if data.is_empty() {
            return Err(CodecError::TooShort {
                expected: 1,
                actual: 0,
            });
        }

        let msg_type =
            MessageType::try_from(data[0]).map_err(|_| CodecError::InvalidMessageType(data[0]))?;

        let payload = &data[1..];
        let mut cursor = Cursor::new(payload);

        match msg_type {
            MessageType::AuthChallenge => {
                let mut nonce = [0u8; 32];
                cursor.read_exact(&mut nonce)?;
                Ok(RelayMessage::AuthChallenge { nonce })
            }
            MessageType::AuthResponse => {
                let mut peer_id = [0u8; 32];
                let mut signature = [0u8; 64];
                cursor.read_exact(&mut peer_id)?;
                cursor.read_exact(&mut signature)?;
                Ok(RelayMessage::AuthResponse { peer_id, signature })
            }
            MessageType::AuthSuccess => Ok(RelayMessage::AuthSuccess),
            MessageType::AuthFailure => {
                let mut len_buf = [0u8; 2];
                cursor.read_exact(&mut len_buf)?;
                let len = u16::from_be_bytes(len_buf) as usize;
                let mut reason_buf = vec![0u8; len];
                cursor.read_exact(&mut reason_buf)?;
                let reason = String::from_utf8(reason_buf)?;
                Ok(RelayMessage::AuthFailure { reason })
            }
            MessageType::Send => {
                let mut recipient = [0u8; 32];
                let mut message_id = [0u8; 16];
                cursor.read_exact(&mut recipient)?;
                cursor.read_exact(&mut message_id)?;
                let mut len_buf = [0u8; 4];
                cursor.read_exact(&mut len_buf)?;
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut payload = vec![0u8; len];
                cursor.read_exact(&mut payload)?;
                Ok(RelayMessage::Send {
                    recipient,
                    message_id,
                    payload,
                })
            }
            MessageType::Receive => {
                let mut sender = [0u8; 32];
                let mut message_id = [0u8; 16];
                let mut ts_buf = [0u8; 8];
                cursor.read_exact(&mut sender)?;
                cursor.read_exact(&mut message_id)?;
                cursor.read_exact(&mut ts_buf)?;
                let timestamp = u64::from_be_bytes(ts_buf);
                let mut len_buf = [0u8; 4];
                cursor.read_exact(&mut len_buf)?;
                let len = u32::from_be_bytes(len_buf) as usize;
                let mut payload = vec![0u8; len];
                cursor.read_exact(&mut payload)?;
                Ok(RelayMessage::Receive {
                    sender,
                    message_id,
                    timestamp,
                    payload,
                })
            }
            MessageType::Ack => {
                let mut message_id = [0u8; 16];
                cursor.read_exact(&mut message_id)?;
                Ok(RelayMessage::Ack { message_id })
            }
            MessageType::SendAck => {
                let mut message_id = [0u8; 16];
                let mut status_buf = [0u8; 1];
                cursor.read_exact(&mut message_id)?;
                cursor.read_exact(&mut status_buf)?;
                let status = SendStatus::try_from(status_buf[0])
                    .map_err(|_| CodecError::InvalidSendStatus(status_buf[0]))?;
                Ok(RelayMessage::SendAck { message_id, status })
            }
            MessageType::FetchPending => Ok(RelayMessage::FetchPending),
            MessageType::PendingCount => {
                let mut count_buf = [0u8; 4];
                cursor.read_exact(&mut count_buf)?;
                let count = u32::from_be_bytes(count_buf);
                Ok(RelayMessage::PendingCount { count })
            }
            MessageType::Error => {
                let mut code_buf = [0u8; 1];
                cursor.read_exact(&mut code_buf)?;
                let code = code_buf[0];
                let mut len_buf = [0u8; 2];
                cursor.read_exact(&mut len_buf)?;
                let len = u16::from_be_bytes(len_buf) as usize;
                let mut msg_buf = vec![0u8; len];
                cursor.read_exact(&mut msg_buf)?;
                let message = String::from_utf8(msg_buf)?;
                Ok(RelayMessage::Error { code, message })
            }
            MessageType::Ping => Ok(RelayMessage::Ping),
            MessageType::Pong => Ok(RelayMessage::Pong),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_auth_challenge_roundtrip() {
        let nonce = [42u8; 32];
        let msg = RelayMessage::AuthChallenge { nonce };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::AuthChallenge { nonce: n } => assert_eq!(n, nonce),
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_auth_response_roundtrip() {
        let peer_id = [1u8; 32];
        let signature = [2u8; 64];
        let msg = RelayMessage::AuthResponse { peer_id, signature };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::AuthResponse {
                peer_id: p,
                signature: s,
            } => {
                assert_eq!(p, peer_id);
                assert_eq!(s, signature);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_auth_success_roundtrip() {
        let msg = RelayMessage::AuthSuccess;
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        assert!(matches!(decoded, RelayMessage::AuthSuccess));
    }

    #[test]
    fn test_auth_failure_roundtrip() {
        let reason = "Invalid signature".to_string();
        let msg = RelayMessage::AuthFailure {
            reason: reason.clone(),
        };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::AuthFailure { reason: r } => assert_eq!(r, reason),
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_send_roundtrip() {
        let recipient = [3u8; 32];
        let message_id = [4u8; 16];
        let payload = vec![5u8; 100];
        let msg = RelayMessage::Send {
            recipient,
            message_id,
            payload: payload.clone(),
        };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::Send {
                recipient: r,
                message_id: m,
                payload: p,
            } => {
                assert_eq!(r, recipient);
                assert_eq!(m, message_id);
                assert_eq!(p, payload);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_receive_roundtrip() {
        let sender = [6u8; 32];
        let message_id = [7u8; 16];
        let timestamp = 1234567890u64;
        let payload = vec![8u8; 50];
        let msg = RelayMessage::Receive {
            sender,
            message_id,
            timestamp,
            payload: payload.clone(),
        };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::Receive {
                sender: s,
                message_id: m,
                timestamp: t,
                payload: p,
            } => {
                assert_eq!(s, sender);
                assert_eq!(m, message_id);
                assert_eq!(t, timestamp);
                assert_eq!(p, payload);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_ack_roundtrip() {
        let message_id = [9u8; 16];
        let msg = RelayMessage::Ack { message_id };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::Ack { message_id: m } => assert_eq!(m, message_id),
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_send_ack_all_statuses() {
        for status in [
            SendStatus::Queued,
            SendStatus::Delivered,
            SendStatus::Rejected,
        ] {
            let message_id = [10u8; 16];
            let msg = RelayMessage::SendAck { message_id, status };
            let encoded = RelayCodec::encode(&msg);
            let decoded = RelayCodec::decode(&encoded).unwrap();
            match decoded {
                RelayMessage::SendAck {
                    message_id: m,
                    status: s,
                } => {
                    assert_eq!(m, message_id);
                    assert_eq!(s, status);
                }
                _ => panic!("Wrong message type"),
            }
        }
    }

    #[test]
    fn test_fetch_pending_roundtrip() {
        let msg = RelayMessage::FetchPending;
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        assert!(matches!(decoded, RelayMessage::FetchPending));
    }

    #[test]
    fn test_pending_count_roundtrip() {
        let count = 42u32;
        let msg = RelayMessage::PendingCount { count };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::PendingCount { count: c } => assert_eq!(c, count),
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_error_roundtrip() {
        let code = 0x42;
        let message = "Something went wrong".to_string();
        let msg = RelayMessage::Error {
            code,
            message: message.clone(),
        };
        let encoded = RelayCodec::encode(&msg);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        match decoded {
            RelayMessage::Error {
                code: c,
                message: m,
            } => {
                assert_eq!(c, code);
                assert_eq!(m, message);
            }
            _ => panic!("Wrong message type"),
        }
    }

    #[test]
    fn test_ping_pong_roundtrip() {
        let ping = RelayMessage::Ping;
        let encoded = RelayCodec::encode(&ping);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        assert!(matches!(decoded, RelayMessage::Ping));

        let pong = RelayMessage::Pong;
        let encoded = RelayCodec::encode(&pong);
        let decoded = RelayCodec::decode(&encoded).unwrap();
        assert!(matches!(decoded, RelayMessage::Pong));
    }

    #[test]
    fn test_decode_invalid_message_type() {
        let data = [0x99u8]; // Invalid type
        let result = RelayCodec::decode(&data);
        assert!(result.is_err());
    }

    #[test]
    fn test_decode_empty_data() {
        let data: [u8; 0] = [];
        let result = RelayCodec::decode(&data);
        assert!(result.is_err());
    }
}
