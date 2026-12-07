use lsm_engine::{Error, Result};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Tweet {
    pub id: i64,
    pub user_id: i64,
    pub created_ts: i64,
    pub payload: String,
}

impl Tweet {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(16 + self.payload.len());
        bytes.extend_from_slice(&self.user_id.to_le_bytes());
        bytes.extend_from_slice(&self.created_ts.to_le_bytes());
        bytes.extend_from_slice(self.payload.as_bytes());
        bytes
    }

    pub(crate) fn decode(key: &[u8], value: Vec<u8>) -> Result<Self> {
        let (header, payload) = value
            .split_at_checked(16)
            .ok_or_else(|| corrupt("short tweet value"))?;
        Ok(Self {
            id: decode_key(key)?,
            user_id: i64::from_le_bytes(header[..8].try_into().unwrap()),
            created_ts: i64::from_le_bytes(header[8..].try_into().unwrap()),
            payload: std::str::from_utf8(payload)
                .map_err(|_| corrupt("invalid UTF-8 payload"))?
                .to_owned(),
        })
    }
}

pub(crate) fn key(id: i64) -> [u8; 8] {
    ((id as u64) ^ (1 << 63)).to_be_bytes()
}

pub(crate) fn decode_key(bytes: &[u8]) -> Result<i64> {
    let bytes = bytes
        .try_into()
        .map_err(|_| corrupt("invalid signed key length"))?;
    Ok((u64::from_be_bytes(bytes) ^ (1 << 63)) as i64)
}

pub(crate) fn secondary_key(user: i64, id: i64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[..8].copy_from_slice(&key(user));
    bytes[8..].copy_from_slice(&key(id));
    bytes
}

pub(crate) fn sequence(bytes: &[u8]) -> Result<u64> {
    Ok(u64::from_le_bytes(
        bytes
            .try_into()
            .map_err(|_| corrupt("invalid PKI sequence"))?,
    ))
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct IndexStamp {
    pub(crate) primary: u64,
    pub(crate) pki: u64,
}

impl IndexStamp {
    pub(crate) fn encode(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.primary.to_le_bytes());
        bytes[8..].copy_from_slice(&self.pki.to_le_bytes());
        bytes
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self> {
        let (primary, pki) = bytes
            .split_at_checked(8)
            .ok_or_else(|| corrupt("short index stamp"))?;
        Ok(Self {
            primary: sequence(primary)?,
            pki: sequence(pki)?,
        })
    }
}

pub(crate) const END: &[u8] = &[255; 17];

pub(crate) fn corrupt(message: &str) -> Error {
    Error::Corruption(message.into())
}
