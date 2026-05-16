use tokio::io::AsyncReadExt;

use crate::error::PulseError;

/// A length-prefixed frame used for all communication on the wire.
///
/// Wire format: [ 4-byte big-endian u32 length ][ payload bytes ]
///
/// Length-prefix framing is used instead of delimiter framing because
/// payload bytes can contain any byte value, including the delimiter
/// itself. This matters especially for binary or encrypted payloads.
pub struct Frame {
    pub payload: Vec<u8>,
}

impl Frame {
    /// Create a frame from a raw payload.
    pub fn new(payload: Vec<u8>) -> Self {
        Self { payload }
    }

    /// Create a pre-built HEARTBEAT frame.
    /// Sent by the server when a client has been silent for the heartbeat interval.
    pub fn heartbeat() -> Self {
        Self {
            payload: b"HEARTBEAT".to_vec(),
        }
    }

    /// Encode the frame into bytes ready to write to the wire.
    /// Returns: 4-byte big-endian length prefix followed by payload bytes.
    pub fn encode(&self) -> Vec<u8> {
        let mut frame = Vec::new();
        frame.extend_from_slice(&(self.payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(&self.payload);
        frame
    }

    /// Decode a frame from a byte slice.
    /// Expects: 4-byte big-endian length prefix followed by exactly that many payload bytes.
    /// Returns DecodingError if the slice is too short to contain a valid length prefix.
    pub fn decode(bytes: &[u8]) -> Result<Self, PulseError> {
        if bytes.len() < 4 {
            return Err(PulseError::DecodingError);
        }

        let len_bytes: [u8; 4] = bytes[0..4]
            .try_into()
            .map_err(|_| PulseError::DecodingError)?;

        let len = u32::from_be_bytes(len_bytes) as usize;
        let payload = bytes[4..(4 + len)].to_vec();

        Ok(Self { payload })
    }

    /// Read a complete length-prefixed frame from an async reader.
    ///
    /// Reads the 4-byte length prefix first, then reads exactly that many
    /// payload bytes. Returns an error if the reader closes mid-frame.
    ///
    /// This is the method used by the live server, it drives framing logic
    /// directly from the stream. `decode` is the in-memory equivalent used
    /// for testing and serialisation.
    pub async fn read_from<R: AsyncReadExt + Unpin>(reader: &mut R) -> Result<Self, PulseError> {
        let mut len_buf = [0u8; 4];
        reader.read_exact(&mut len_buf).await?;

        let len = u32::from_be_bytes(len_buf) as usize;

        if len > 10 * 1024 * 1024 {
            // 10 MB max frame size
            return Err(PulseError::FrameTooLarge);
        }

        let mut payload_buf = vec![0u8; len];
        reader.read_exact(&mut payload_buf).await?;

        Ok(Frame {
            payload: payload_buf,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ----------------------------------------------------------
    // encode
    // ----------------------------------------------------------

    #[test]
    fn encode_produces_correct_length_prefix() {
        let frame = Frame::new(b"HELLO".to_vec());
        assert_eq!(&frame.encode()[0..4], &[0, 0, 0, 5]);
    }

    #[test]
    fn encode_produces_correct_payload() {
        let frame = Frame::new(b"HELLO".to_vec());
        assert_eq!(&frame.encode()[4..], b"HELLO");
    }

    #[test]
    fn encode_full_frame() {
        let frame = Frame::new(b"HELLO".to_vec());
        assert_eq!(
            frame.encode(),
            vec![0, 0, 0, 5, b'H', b'E', b'L', b'L', b'O']
        );
    }

    #[test]
    fn encode_empty_payload() {
        let frame = Frame::new(vec![]);
        assert_eq!(frame.encode(), vec![0, 0, 0, 0]);
    }

    #[test]
    fn encode_single_byte_payload() {
        let frame = Frame::new(vec![b'X']);
        assert_eq!(frame.encode(), vec![0, 0, 0, 1, b'X']);
    }

    #[test]
    fn encode_binary_payload() {
        // Payloads can contain any byte value including 0x00.
        // This is why length-prefix framing is correct, a delimiter
        // framing strategy would break on 0x0A (newline) appearing in payload.
        let frame = Frame::new(vec![0x00, 0xFF, 0x0A, 0x00]);
        assert_eq!(&frame.encode()[0..4], &[0, 0, 0, 4]);
        assert_eq!(&frame.encode()[4..], &[0x00, 0xFF, 0x0A, 0x00]);
    }

    #[test]
    fn encode_frame_total_length_is_payload_plus_four() {
        let payload = b"RUSTLANG".to_vec();
        let len = payload.len();
        let frame = Frame::new(payload);
        assert_eq!(frame.encode().len(), len + 4);
    }

    #[test]
    fn heartbeat_frame_encodes_correctly() {
        let frame = Frame::heartbeat();
        assert_eq!(&frame.encode()[0..4], &[0, 0, 0, 9]);
        assert_eq!(&frame.encode()[4..], b"HEARTBEAT");
    }

    // ----------------------------------------------------------
    // decode
    // ----------------------------------------------------------

    #[test]
    fn decode_extracts_correct_payload() {
        let bytes = &[0, 0, 0, 5, b'H', b'E', b'L', b'L', b'O'];
        assert_eq!(Frame::decode(bytes).unwrap().payload, b"HELLO");
    }

    #[test]
    fn decode_empty_payload() {
        let bytes = &[0u8, 0, 0, 0];
        assert_eq!(Frame::decode(bytes).unwrap().payload, Vec::<u8>::new());
    }

    #[test]
    fn decode_single_byte_payload() {
        let bytes = &[0, 0, 0, 1, b'Z'];
        assert_eq!(Frame::decode(bytes).unwrap().payload, vec![b'Z']);
    }

    #[test]
    fn decode_binary_payload() {
        let bytes = vec![0, 0, 0, 4, 0x00, 0xFF, 0x0A, 0x00];
        assert_eq!(
            Frame::decode(&bytes).unwrap().payload,
            vec![0x00, 0xFF, 0x0A, 0x00]
        );
    }

    #[test]
    fn decode_fails_if_input_shorter_than_four_bytes() {
        let bytes = &[0, 0, 0];
        assert!(matches!(
            Frame::decode(bytes),
            Err(PulseError::DecodingError)
        ));
    }

    #[test]
    fn decode_fails_on_empty_input() {
        assert!(matches!(Frame::decode(&[]), Err(PulseError::DecodingError)));
    }

    // ----------------------------------------------------------
    // round trips
    // ----------------------------------------------------------

    #[test]
    fn roundtrip_ascii() {
        let original = b"pulsar".to_vec();
        let encoded = Frame::new(original.clone()).encode();
        assert_eq!(Frame::decode(&encoded).unwrap().payload, original);
    }

    #[test]
    fn roundtrip_binary_data() {
        let original: Vec<u8> = (0u8..=255).collect();
        let encoded = Frame::new(original.clone()).encode();
        assert_eq!(Frame::decode(&encoded).unwrap().payload, original);
    }

    #[test]
    fn roundtrip_empty_payload() {
        let original: Vec<u8> = vec![];
        let encoded = Frame::new(original.clone()).encode();
        assert_eq!(Frame::decode(&encoded).unwrap().payload, original);
    }

    #[test]
    fn roundtrip_heartbeat() {
        let frame = Frame::heartbeat();
        let encoded = frame.encode();
        assert_eq!(Frame::decode(&encoded).unwrap().payload, b"HEARTBEAT");
    }
}
