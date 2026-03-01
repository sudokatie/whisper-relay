//! Protocol message types

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    AuthChallenge = 0x01,
    AuthResponse = 0x02,
    AuthSuccess = 0x03,
    AuthFailure = 0x04,
    Send = 0x10,
    Receive = 0x11,
    Ack = 0x12,
    SendAck = 0x13,
    FetchPending = 0x20,
    PendingCount = 0x21,
    Error = 0xF0,
    Ping = 0xFE,
    Pong = 0xFF,
}

impl TryFrom<u8> for MessageType {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, <Self as TryFrom<u8>>::Error> {
        match value {
            0x01 => Ok(Self::AuthChallenge),
            0x02 => Ok(Self::AuthResponse),
            0x03 => Ok(Self::AuthSuccess),
            0x04 => Ok(Self::AuthFailure),
            0x10 => Ok(Self::Send),
            0x11 => Ok(Self::Receive),
            0x12 => Ok(Self::Ack),
            0x13 => Ok(Self::SendAck),
            0x20 => Ok(Self::FetchPending),
            0x21 => Ok(Self::PendingCount),
            0xF0 => Ok(Self::Error),
            0xFE => Ok(Self::Ping),
            0xFF => Ok(Self::Pong),
            _ => Err(()),
        }
    }
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendStatus {
    Queued = 0x00,
    Delivered = 0x01,
    Rejected = 0x02,
}

impl TryFrom<u8> for SendStatus {
    type Error = ();

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0x00 => Ok(Self::Queued),
            0x01 => Ok(Self::Delivered),
            0x02 => Ok(Self::Rejected),
            _ => Err(()),
        }
    }
}

#[derive(Debug, Clone)]
pub enum RelayMessage {
    AuthChallenge {
        nonce: [u8; 32],
    },
    AuthResponse {
        peer_id: [u8; 32],
        signature: [u8; 64],
    },
    AuthSuccess,
    AuthFailure {
        reason: String,
    },
    Send {
        recipient: [u8; 32],
        message_id: [u8; 16],
        payload: Vec<u8>,
    },
    Receive {
        sender: [u8; 32],
        message_id: [u8; 16],
        timestamp: u64,
        payload: Vec<u8>,
    },
    Ack {
        message_id: [u8; 16],
    },
    SendAck {
        message_id: [u8; 16],
        status: SendStatus,
    },
    FetchPending,
    PendingCount {
        count: u32,
    },
    Error {
        code: u8,
        message: String,
    },
    Ping,
    Pong,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_message_type_from_u8() {
        assert_eq!(MessageType::try_from(0x01), Ok(MessageType::AuthChallenge));
        assert_eq!(MessageType::try_from(0x10), Ok(MessageType::Send));
        assert_eq!(MessageType::try_from(0xFF), Ok(MessageType::Pong));
        assert!(MessageType::try_from(0x99).is_err());
    }

    #[test]
    fn test_send_status_from_u8() {
        assert_eq!(SendStatus::try_from(0x00), Ok(SendStatus::Queued));
        assert_eq!(SendStatus::try_from(0x01), Ok(SendStatus::Delivered));
        assert_eq!(SendStatus::try_from(0x02), Ok(SendStatus::Rejected));
        assert!(SendStatus::try_from(0x99).is_err());
    }

    #[test]
    fn test_relay_message_construction() {
        let msg = RelayMessage::AuthChallenge { nonce: [0u8; 32] };
        assert!(matches!(msg, RelayMessage::AuthChallenge { .. }));

        let msg = RelayMessage::SendAck {
            message_id: [0u8; 16],
            status: SendStatus::Delivered,
        };
        assert!(matches!(msg, RelayMessage::SendAck { .. }));
    }
}
