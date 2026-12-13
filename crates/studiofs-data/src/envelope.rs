//! SFEC v1 encrypted remote object envelope.
//!
//! This module owns the outer encrypted-object wire format. It intentionally
//! does not implement the XChaCha20-Poly1305 transform; crypto wiring belongs
//! to the follow-up encryption/decryption layer.

use bytes::{Buf, BufMut, Bytes};
use opendal::Buffer;
use thiserror::Error;

/// Magic bytes for the encrypted StudioFS object envelope ("SFEC").
pub const SFEC_MAGIC: &[u8; 4] = b"SFEC";

/// Current SFEC envelope format version.
pub const SFEC_VERSION: u16 = 1;

/// Default plaintext frame size for encrypted remote objects.
pub const DEFAULT_SFEC_FRAME_SIZE: usize = 1024 * 1024;

/// Plaintext frame size for compressed (STFS v3) encrypted objects (ADR 0015).
pub const SMALL_SFEC_FRAME_SIZE: usize = 64 * 1024;

/// XChaCha20-Poly1305 authentication tag length appended to each frame.
pub const SFEC_FRAME_TAG_LEN: usize = 16;

/// Number of bytes in the fixed SFEC v1 header prefix.
pub const SFEC_HEADER_FIXED_LEN: usize = 40;
const SUPPORTED_SFEC_FLAGS: u16 = 0;
const XCHACHA20_POLY1305_V1_ID: u16 = 1;

/// Supported SFEC encryption algorithm.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SfecAlgorithm {
    /// XChaCha20-Poly1305 envelope format v1.
    XChaCha20Poly1305V1,
}

impl SfecAlgorithm {
    /// Authentication tag length appended to each encrypted frame.
    pub fn tag_len(self) -> usize {
        match self {
            Self::XChaCha20Poly1305V1 => SFEC_FRAME_TAG_LEN,
        }
    }

    fn wire_id(self) -> u16 {
        match self {
            Self::XChaCha20Poly1305V1 => XCHACHA20_POLY1305_V1_ID,
        }
    }

    fn from_wire_id(id: u16) -> Result<Self, SfecError> {
        match id {
            XCHACHA20_POLY1305_V1_ID => Ok(Self::XChaCha20Poly1305V1),
            other => Err(SfecError::UnsupportedAlgorithm(other)),
        }
    }
}

/// Errors returned by strict SFEC envelope parsing and serialization.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SfecError {
    /// Header magic bytes do not match the expected SFEC marker.
    #[error("invalid SFEC magic bytes")]
    InvalidMagic,
    /// The serialized envelope uses an unsupported version.
    #[error("unsupported SFEC version: {0}")]
    UnsupportedVersion(u16),
    /// The serialized envelope uses an unsupported algorithm identifier.
    #[error("unsupported SFEC algorithm: {0}")]
    UnsupportedAlgorithm(u16),
    /// The declared header length is invalid.
    #[error("invalid SFEC header length: {0}")]
    InvalidHeaderLength(u32),
    /// The active key identifier is invalid.
    #[error("invalid SFEC key id: {0}")]
    InvalidKeyId(u32),
    /// The serialized envelope uses unsupported flags.
    #[error("unsupported SFEC flags: {0:#06x}")]
    UnsupportedFlags(u16),
    /// A variable-length header field is too large for the SFEC v1 wire format.
    #[error("SFEC field too large: {0}")]
    FieldTooLarge(&'static str),
    /// The declared plaintext frame size is invalid.
    #[error("invalid SFEC frame size: {0}")]
    InvalidFrameSize(u32),
    /// The declared frame count is inconsistent or cannot be represented safely.
    #[error("SFEC frame count overflow")]
    FrameCountOverflow,
    /// The declared plaintext or ciphertext object length overflows supported sizes.
    #[error("SFEC object length overflow")]
    ObjectLengthOverflow,
    /// The envelope ends before the full declared header is available.
    #[error("truncated SFEC header")]
    TruncatedHeader,
    /// The envelope ends before all encrypted frames are available.
    #[error("truncated SFEC ciphertext")]
    TruncatedCiphertext,
    /// The envelope contains bytes past the expected encrypted frames.
    #[error("trailing malformed SFEC data")]
    TrailingMalformedData,
    /// The plaintext range is empty, reversed, or outside the object.
    #[error("invalid SFEC plaintext range")]
    InvalidRange,
}

/// Parsed SFEC v1 header.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SfecHeader {
    algorithm: SfecAlgorithm,
    flags: u16,
    key_id: u32,
    plaintext_len: u64,
    frame_size: u32,
    frame_count: u32,
    wrap_nonce: Bytes,
    data_nonce_prefix: Bytes,
    wrapped_dek: Bytes,
}

/// Validated SFEC header geometry derived from the fixed 40-byte prefix.
///
/// Lets callers map plaintext ranges to ciphertext byte ranges before reading
/// the variable header tail or any frame. Shares its range math with
/// [`SfecHeader::ciphertext_range`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SfecHeaderLayout {
    header_len: usize,
    algorithm: SfecAlgorithm,
    flags: u16,
    key_id: u32,
    plaintext_len: u64,
    frame_size: u32,
    frame_count: u32,
    wrap_nonce_len: usize,
    data_nonce_prefix_len: usize,
    wrapped_dek_len: usize,
}

impl SfecHeaderLayout {
    /// Validate the fixed 40-byte prefix and return the header geometry it declares.
    ///
    /// `prefix` must contain at least the complete fixed header; only its first
    /// 40 bytes are read.
    pub fn from_prefix(prefix: &[u8]) -> Result<Self, SfecError> {
        if prefix.len() < SFEC_HEADER_FIXED_LEN {
            return Err(SfecError::TruncatedHeader);
        }
        if &prefix[..4] != SFEC_MAGIC {
            return Err(SfecError::InvalidMagic);
        }
        let mut fixed = &prefix[4..SFEC_HEADER_FIXED_LEN];
        let version = fixed.get_u16_le();
        if version != SFEC_VERSION {
            return Err(SfecError::UnsupportedVersion(version));
        }
        let declared_header_len = fixed.get_u32_le();
        let algorithm = SfecAlgorithm::from_wire_id(fixed.get_u16_le())?;
        let flags = fixed.get_u16_le();
        let key_id = fixed.get_u32_le();
        let plaintext_len = fixed.get_u64_le();
        let frame_size = fixed.get_u32_le();
        let frame_count = fixed.get_u32_le();
        let wrap_nonce_len = usize::from(fixed.get_u16_le());
        let data_nonce_prefix_len = usize::from(fixed.get_u16_le());
        let wrapped_dek_len = usize::from(fixed.get_u16_le());
        let header_len = SFEC_HEADER_FIXED_LEN
            .checked_add(wrap_nonce_len)
            .and_then(|len| len.checked_add(data_nonce_prefix_len))
            .and_then(|len| len.checked_add(wrapped_dek_len))
            .ok_or(SfecError::ObjectLengthOverflow)?;
        if usize::try_from(declared_header_len).ok() != Some(header_len) {
            return Err(SfecError::InvalidHeaderLength(declared_header_len));
        }
        validate_fixed_shape(key_id, flags, plaintext_len, frame_size, frame_count)?;

        Ok(Self {
            header_len,
            algorithm,
            flags,
            key_id,
            plaintext_len,
            frame_size,
            frame_count,
            wrap_nonce_len,
            data_nonce_prefix_len,
            wrapped_dek_len,
        })
    }

    /// Serialized header length in bytes, including the fixed prefix and variable fields.
    pub fn header_len(&self) -> usize {
        self.header_len
    }

    /// Plaintext STFS object length declared by the prefix.
    pub fn plaintext_len(&self) -> u64 {
        self.plaintext_len
    }

    /// Plaintext frame size declared by the prefix.
    pub fn frame_size(&self) -> u32 {
        self.frame_size
    }

    pub(crate) fn frame_count(&self) -> u32 {
        self.frame_count
    }

    /// Map a nonempty plaintext range to the absolute ciphertext range covering
    /// all intersecting frames, including the serialized header offset.
    pub fn ciphertext_range(
        &self,
        range: std::ops::Range<u64>,
    ) -> Result<std::ops::Range<u64>, SfecError> {
        if range.start >= range.end || range.end > self.plaintext_len {
            return Err(SfecError::InvalidRange);
        }
        let frame_size = u64::from(self.frame_size);
        let first_frame = range.start / frame_size;
        let last_frame_exclusive = (range.end - 1) / frame_size + 1;
        let frame_stride = frame_size
            .checked_add(self.algorithm.tag_len() as u64)
            .ok_or(SfecError::ObjectLengthOverflow)?;
        let header_len =
            u64::try_from(self.header_len).map_err(|_| SfecError::ObjectLengthOverflow)?;
        let ciphertext_start = first_frame
            .checked_mul(frame_stride)
            .and_then(|offset| offset.checked_add(header_len))
            .ok_or(SfecError::ObjectLengthOverflow)?;
        let ciphertext_end = if last_frame_exclusive == u64::from(self.frame_count) {
            let len = u64::try_from(self.expected_ciphertext_len()?)
                .map_err(|_| SfecError::ObjectLengthOverflow)?;
            header_len.checked_add(len)
        } else {
            last_frame_exclusive
                .checked_mul(frame_stride)
                .and_then(|offset| offset.checked_add(header_len))
        }
        .ok_or(SfecError::ObjectLengthOverflow)?;
        Ok(ciphertext_start..ciphertext_end)
    }

    fn encrypted_frame_len(&self, frame_index: u32) -> Option<usize> {
        if frame_index >= self.frame_count {
            return None;
        }
        let full_frame_size = u64::from(self.frame_size);
        let start = u64::from(frame_index).checked_mul(full_frame_size)?;
        let remaining = self.plaintext_len.checked_sub(start)?;
        let plaintext_frame_len = remaining.min(full_frame_size);
        usize::try_from(plaintext_frame_len)
            .ok()?
            .checked_add(self.algorithm.tag_len())
    }

    pub(crate) fn expected_ciphertext_len(&self) -> Result<usize, SfecError> {
        if self.frame_count == 0 {
            return Ok(0);
        }

        let full_frames = self.frame_count - 1;
        let full_frame_cipher_len = usize::try_from(self.frame_size)
            .ok()
            .and_then(|frame_size| frame_size.checked_add(self.algorithm.tag_len()))
            .ok_or(SfecError::ObjectLengthOverflow)?;
        let full_frames_len = usize::try_from(full_frames)
            .map_err(|_| SfecError::ObjectLengthOverflow)?
            .checked_mul(full_frame_cipher_len)
            .ok_or(SfecError::ObjectLengthOverflow)?;
        let final_frame_len = self
            .encrypted_frame_len(full_frames)
            .ok_or(SfecError::ObjectLengthOverflow)?;

        full_frames_len
            .checked_add(final_frame_len)
            .ok_or(SfecError::ObjectLengthOverflow)
    }

    fn into_header(self, header_bytes: Bytes) -> Result<SfecHeader, SfecError> {
        let wrap_nonce_end = SFEC_HEADER_FIXED_LEN + self.wrap_nonce_len;
        let data_nonce_prefix_end = wrap_nonce_end + self.data_nonce_prefix_len;
        let wrapped_dek_end = data_nonce_prefix_end + self.wrapped_dek_len;
        let header = SfecHeader {
            algorithm: self.algorithm,
            flags: self.flags,
            key_id: self.key_id,
            plaintext_len: self.plaintext_len,
            frame_size: self.frame_size,
            frame_count: self.frame_count,
            wrap_nonce: header_bytes.slice(SFEC_HEADER_FIXED_LEN..wrap_nonce_end),
            data_nonce_prefix: header_bytes.slice(wrap_nonce_end..data_nonce_prefix_end),
            wrapped_dek: header_bytes.slice(data_nonce_prefix_end..wrapped_dek_end),
        };
        header.header_len()?;
        header.expected_ciphertext_len()?;
        Ok(header)
    }
}

impl SfecHeader {
    /// Parse exactly one SFEC header, without requiring any encrypted frames.
    pub fn parse(data: impl Into<Buffer>) -> Result<Self, SfecError> {
        let data = data.into();
        let prefix = data
            .slice(..data.len().min(SFEC_HEADER_FIXED_LEN))
            .to_bytes();
        let parsed_prefix = SfecHeaderLayout::from_prefix(&prefix)?;
        let header_len = parsed_prefix.header_len;
        if data.len() < header_len {
            return Err(SfecError::TruncatedHeader);
        }
        if data.len() > header_len {
            return Err(SfecError::TrailingMalformedData);
        }
        parsed_prefix.into_header(data.to_bytes())
    }

    fn layout(&self) -> Result<SfecHeaderLayout, SfecError> {
        Ok(SfecHeaderLayout {
            header_len: self.header_len()?,
            algorithm: self.algorithm,
            flags: self.flags,
            key_id: self.key_id,
            plaintext_len: self.plaintext_len,
            frame_size: self.frame_size,
            frame_count: self.frame_count,
            wrap_nonce_len: self.wrap_nonce.len(),
            data_nonce_prefix_len: self.data_nonce_prefix.len(),
            wrapped_dek_len: self.wrapped_dek.len(),
        })
    }

    /// Build a current SFEC header and derive frame count from plaintext length.
    pub fn new(
        algorithm: SfecAlgorithm,
        key_id: u32,
        plaintext_len: u64,
        frame_size: usize,
        wrap_nonce: Bytes,
        data_nonce_prefix: Bytes,
        wrapped_dek: Bytes,
    ) -> Result<Self, SfecError> {
        let frame_size = u32::try_from(frame_size).map_err(|_| SfecError::ObjectLengthOverflow)?;
        validate_variable_len("wrap_nonce", wrap_nonce.len())?;
        validate_variable_len("data_nonce_prefix", data_nonce_prefix.len())?;
        validate_variable_len("wrapped_dek", wrapped_dek.len())?;

        let frame_count = expected_frame_count(plaintext_len, frame_size)?;
        let header = Self {
            algorithm,
            flags: 0,
            key_id,
            plaintext_len,
            frame_size,
            frame_count,
            wrap_nonce,
            data_nonce_prefix,
            wrapped_dek,
        };
        header.validate_shape()?;
        Ok(header)
    }

    /// Encryption algorithm declared by the envelope.
    pub fn algorithm(&self) -> SfecAlgorithm {
        self.algorithm
    }

    /// Active key identifier needed to unwrap/decrypt this object.
    pub fn key_id(&self) -> u32 {
        self.key_id
    }

    /// Plaintext STFS object length before encryption.
    pub fn plaintext_len(&self) -> u64 {
        self.plaintext_len
    }

    /// Plaintext frame size in bytes.
    pub fn frame_size(&self) -> u32 {
        self.frame_size
    }

    /// Number of encrypted frames stored after the header.
    pub fn frame_count(&self) -> u32 {
        self.frame_count
    }

    /// Wrapped data-encryption-key nonce bytes.
    pub fn wrap_nonce(&self) -> &[u8] {
        self.wrap_nonce.as_ref()
    }

    /// Data frame nonce prefix bytes.
    pub fn data_nonce_prefix(&self) -> &[u8] {
        self.data_nonce_prefix.as_ref()
    }

    /// Wrapped data-encryption key bytes.
    pub fn wrapped_dek(&self) -> &[u8] {
        self.wrapped_dek.as_ref()
    }

    /// Serialize the exact SFEC header bytes.
    ///
    /// The encryption layer must authenticate these bytes as AEAD associated
    /// data when wrapping or unwrapping the data encryption key.
    pub fn serialized_header(&self) -> Result<Bytes, SfecError> {
        serialize_header(self)
    }

    /// Encrypted frame length including AEAD tag for a frame index.
    pub fn encrypted_frame_len(&self, frame_index: u32) -> Option<usize> {
        self.layout().ok()?.encrypted_frame_len(frame_index)
    }

    /// Map a nonempty plaintext range to the absolute ciphertext range covering
    /// all intersecting frames, including the serialized header offset.
    pub fn ciphertext_range(
        &self,
        range: std::ops::Range<u64>,
    ) -> Result<std::ops::Range<u64>, SfecError> {
        self.layout()?.ciphertext_range(range)
    }

    fn header_len(&self) -> Result<usize, SfecError> {
        SFEC_HEADER_FIXED_LEN
            .checked_add(self.wrap_nonce.len())
            .and_then(|len| len.checked_add(self.data_nonce_prefix.len()))
            .and_then(|len| len.checked_add(self.wrapped_dek.len()))
            .ok_or(SfecError::ObjectLengthOverflow)
    }

    fn expected_ciphertext_len(&self) -> Result<usize, SfecError> {
        self.layout()?.expected_ciphertext_len()
    }

    fn validate_shape(&self) -> Result<(), SfecError> {
        self.validate_fixed_shape()?;
        self.header_len()?;
        self.expected_ciphertext_len()?;
        Ok(())
    }

    fn validate_fixed_shape(&self) -> Result<(), SfecError> {
        validate_fixed_shape(
            self.key_id,
            self.flags,
            self.plaintext_len,
            self.frame_size,
            self.frame_count,
        )
    }
}

fn validate_fixed_shape(
    key_id: u32,
    flags: u16,
    plaintext_len: u64,
    frame_size: u32,
    frame_count: u32,
) -> Result<(), SfecError> {
    if key_id == 0 {
        return Err(SfecError::InvalidKeyId(key_id));
    }
    if flags & !SUPPORTED_SFEC_FLAGS != 0 {
        return Err(SfecError::UnsupportedFlags(flags));
    }
    let expected = expected_frame_count(plaintext_len, frame_size)?;
    if expected != frame_count {
        return Err(SfecError::FrameCountOverflow);
    }
    Ok(())
}

/// Parsed SFEC envelope: strict header plus encrypted frame bytes.
#[derive(Debug, Clone)]
pub struct SfecEnvelope {
    header: SfecHeader,
    header_bytes: Bytes,
    ciphertext: Buffer,
}

impl SfecEnvelope {
    /// Serialize a validated SFEC header followed by encrypted frames.
    pub fn serialize(header: &SfecHeader, ciphertext: &[u8]) -> Result<Bytes, SfecError> {
        let header_bytes = serialize_header(header)?;
        validate_ciphertext_len(header, ciphertext.len())?;
        let header_len = header_bytes.len();
        let mut bytes = Vec::with_capacity(header_len + ciphertext.len());
        bytes.put_slice(&header_bytes);
        bytes.put_slice(ciphertext);
        Ok(Bytes::from(bytes))
    }

    /// Serialize as header and ciphertext chunks without copying ciphertext bytes.
    pub fn serialize_buffer(header: &SfecHeader, ciphertext: Bytes) -> Result<Buffer, SfecError> {
        let header_bytes = serialize_header(header)?;
        validate_ciphertext_len(header, ciphertext.len())?;
        Ok(Buffer::from(vec![header_bytes, ciphertext]))
    }

    /// Parse and strictly validate a complete SFEC envelope.
    ///
    /// Only the small header is made contiguous; chunked ciphertext stays as
    /// the caller's `Buffer` chunks.
    pub fn parse(data: impl Into<Buffer>) -> Result<Self, SfecError> {
        let data = data.into();
        let prefix = data
            .slice(..data.len().min(SFEC_HEADER_FIXED_LEN))
            .to_bytes();
        let parsed_prefix = SfecHeaderLayout::from_prefix(&prefix)?;
        let header_len = parsed_prefix.header_len;
        if data.len() < header_len {
            return Err(SfecError::TruncatedHeader);
        }
        let header_bytes = data.slice(..header_len).to_bytes();
        let header = parsed_prefix.into_header(header_bytes.clone())?;
        let ciphertext = data.slice(header_len..);
        validate_ciphertext_len(&header, ciphertext.len())?;

        Ok(Self {
            header,
            header_bytes,
            ciphertext,
        })
    }

    /// Parsed SFEC header.
    pub fn header(&self) -> &SfecHeader {
        &self.header
    }

    /// Exact serialized header bytes to authenticate as AEAD associated data.
    pub fn header_bytes(&self) -> &Bytes {
        &self.header_bytes
    }

    /// Encrypted frame bytes following the header, possibly chunked.
    pub fn ciphertext(&self) -> &Buffer {
        &self.ciphertext
    }
}

fn serialize_header(header: &SfecHeader) -> Result<Bytes, SfecError> {
    header.validate_shape()?;

    let header_len = header.header_len()?;
    let header_len_u32 = u32::try_from(header_len).map_err(|_| SfecError::ObjectLengthOverflow)?;
    let wrap_nonce_len = checked_u16_len("wrap_nonce", header.wrap_nonce.len())?;
    let data_nonce_prefix_len =
        checked_u16_len("data_nonce_prefix", header.data_nonce_prefix.len())?;
    let wrapped_dek_len = checked_u16_len("wrapped_dek", header.wrapped_dek.len())?;

    let mut bytes = Vec::with_capacity(header_len);
    bytes.put_slice(SFEC_MAGIC);
    bytes.put_u16_le(SFEC_VERSION);
    bytes.put_u32_le(header_len_u32);
    bytes.put_u16_le(header.algorithm.wire_id());
    bytes.put_u16_le(header.flags);
    bytes.put_u32_le(header.key_id);
    bytes.put_u64_le(header.plaintext_len);
    bytes.put_u32_le(header.frame_size);
    bytes.put_u32_le(header.frame_count);
    bytes.put_u16_le(wrap_nonce_len);
    bytes.put_u16_le(data_nonce_prefix_len);
    bytes.put_u16_le(wrapped_dek_len);
    bytes.put_slice(&header.wrap_nonce);
    bytes.put_slice(&header.data_nonce_prefix);
    bytes.put_slice(&header.wrapped_dek);
    Ok(Bytes::from(bytes))
}

fn checked_u16_len(field: &'static str, len: usize) -> Result<u16, SfecError> {
    u16::try_from(len).map_err(|_| SfecError::FieldTooLarge(field))
}

fn validate_variable_len(field: &'static str, len: usize) -> Result<(), SfecError> {
    checked_u16_len(field, len).map(|_| ())
}

fn expected_frame_count(plaintext_len: u64, frame_size: u32) -> Result<u32, SfecError> {
    if frame_size as usize != SMALL_SFEC_FRAME_SIZE
        && frame_size as usize != DEFAULT_SFEC_FRAME_SIZE
    {
        return Err(SfecError::InvalidFrameSize(frame_size));
    }
    if plaintext_len == 0 {
        return Ok(0);
    }
    let frame_size = u64::from(frame_size);
    let frames = plaintext_len.div_ceil(frame_size);
    u32::try_from(frames).map_err(|_| SfecError::ObjectLengthOverflow)
}

fn validate_ciphertext_len(header: &SfecHeader, actual_len: usize) -> Result<(), SfecError> {
    let expected_len = header.expected_ciphertext_len()?;
    match actual_len.cmp(&expected_len) {
        std::cmp::Ordering::Less => Err(SfecError::TruncatedCiphertext),
        std::cmp::Ordering::Greater => Err(SfecError::TrailingMalformedData),
        std::cmp::Ordering::Equal => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const FRAME: u64 = SMALL_SFEC_FRAME_SIZE as u64;
    const STRIDE: u64 = FRAME + SFEC_FRAME_TAG_LEN as u64;
    const PLAINTEXT_LEN: u64 = 2 * FRAME + 3;

    fn header() -> SfecHeader {
        SfecHeader::new(
            SfecAlgorithm::XChaCha20Poly1305V1,
            7,
            19,
            DEFAULT_SFEC_FRAME_SIZE,
            Bytes::from_static(b"wrapnonce"),
            Bytes::from_static(b"nonce-prefix-123"),
            Bytes::from_static(b"wrapped-dek-material"),
        )
        .unwrap()
    }

    #[test]
    fn header_parser_accepts_exact_bytes_and_rejects_frame_data() {
        let encoded = header().serialized_header().unwrap();
        assert_eq!(SfecHeader::parse(encoded.clone()).unwrap(), header());

        let mut with_trailing = encoded.to_vec();
        with_trailing.push(0);
        assert_eq!(
            SfecHeader::parse(Bytes::from(with_trailing)),
            Err(SfecError::TrailingMalformedData)
        );
        assert_eq!(
            SfecHeader::parse(encoded.slice(..encoded.len() - 1)),
            Err(SfecError::TruncatedHeader)
        );
    }

    #[test]
    fn header_prefix_length_checks_fixed_fields_and_variable_lengths() {
        let encoded = header().serialized_header().unwrap();
        assert_eq!(
            SfecHeaderLayout::from_prefix(&encoded[..SFEC_HEADER_FIXED_LEN])
                .map(|layout| layout.header_len()),
            Ok(encoded.len())
        );
        assert_eq!(
            SfecHeaderLayout::from_prefix(&encoded[..SFEC_HEADER_FIXED_LEN - 1])
                .map(|layout| layout.header_len()),
            Err(SfecError::TruncatedHeader)
        );

        let mut bad_length = encoded.to_vec();
        bad_length[6..10].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            SfecHeaderLayout::from_prefix(&bad_length[..SFEC_HEADER_FIXED_LEN])
                .map(|layout| layout.header_len()),
            Err(SfecError::InvalidHeaderLength(_))
        ));
    }

    #[test]
    fn prefix_layout_maps_ranges_without_the_full_header() {
        let encoded = header_for_layout().serialized_header().unwrap();
        assert_eq!(encoded.len(), 85);
        let layout = SfecHeaderLayout::from_prefix(&encoded[..SFEC_HEADER_FIXED_LEN]).unwrap();
        assert_eq!(layout.header_len(), 85);
        assert_eq!(layout.ciphertext_range(1..3), Ok(85..85 + STRIDE));
        assert_eq!(
            layout.ciphertext_range(FRAME..FRAME + 2),
            Ok(85 + STRIDE..85 + 2 * STRIDE)
        );
        assert_eq!(
            layout.ciphertext_range(2 * FRAME - 1..PLAINTEXT_LEN),
            Ok(85 + STRIDE..85 + 2 * STRIDE + 19)
        );
        assert_eq!(
            layout.ciphertext_range(FRAME - 1..FRAME + 2),
            Ok(85..85 + 2 * STRIDE)
        );
        assert_eq!(layout.ciphertext_range(0..0), Err(SfecError::InvalidRange));
    }

    fn header_for_layout() -> SfecHeader {
        SfecHeader::new(
            SfecAlgorithm::XChaCha20Poly1305V1,
            7,
            PLAINTEXT_LEN,
            FRAME as usize,
            Bytes::from_static(b"wrapnonce"),
            Bytes::from_static(b"nonce-prefix-123"),
            Bytes::from_static(b"wrapped-dek-material"),
        )
        .unwrap()
    }

    #[test]
    fn ciphertext_range_includes_header_and_only_covering_frames() {
        let header = header_for_layout();
        let header_len = header.serialized_header().unwrap().len() as u64;

        assert_eq!(
            header.ciphertext_range(1..3).unwrap(),
            header_len..header_len + STRIDE
        );
        assert_eq!(
            header.ciphertext_range(FRAME..FRAME + 2).unwrap(),
            header_len + STRIDE..header_len + 2 * STRIDE
        );
        assert_eq!(
            header
                .ciphertext_range(2 * FRAME - 1..PLAINTEXT_LEN)
                .unwrap(),
            header_len + STRIDE..header_len + 2 * STRIDE + 19
        );
        assert_eq!(
            header.ciphertext_range(FRAME - 1..FRAME + 2).unwrap(),
            header_len..header_len + 2 * STRIDE
        );
        assert_eq!(
            header.ciphertext_range(0..PLAINTEXT_LEN).unwrap().start,
            header_len
        );
        assert_eq!(header.ciphertext_range(0..0), Err(SfecError::InvalidRange));
        assert_eq!(
            header.ciphertext_range(PLAINTEXT_LEN - 1..PLAINTEXT_LEN + 1),
            Err(SfecError::InvalidRange)
        );
    }
}
