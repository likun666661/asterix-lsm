use lsm_engine::{Error, Result};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct BlueskyRow {
    pub pk: String,
    pub did: String,
    pub collection: String,
    pub kind: String,
    pub operation: String,
    pub time_us: i64,
    pub raw_json: String,
}

pub(crate) struct RowRef<'a> {
    pub(crate) pk: &'a str,
    pub(crate) did: &'a str,
    pub(crate) collection: &'a str,
    pub(crate) kind: &'a str,
    pub(crate) operation: &'a str,
    pub(crate) time_us: i64,
    pub(crate) raw_json: &'a str,
}

impl BlueskyRow {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let fields = [&self.did, &self.collection, &self.kind, &self.operation];
        let mut value = Vec::with_capacity(
            24 + self.raw_json.len() + fields.iter().map(|s| s.len()).sum::<usize>(),
        );
        value.extend_from_slice(&self.time_us.to_le_bytes());
        for field in fields {
            value.extend_from_slice(&(field.len() as u32).to_le_bytes());
            value.extend_from_slice(field.as_bytes());
        }
        value.extend_from_slice(self.raw_json.as_bytes());
        value
    }
}

impl<'a> RowRef<'a> {
    pub(crate) fn decode(pk: &'a [u8], value: &'a [u8]) -> Result<Self> {
        let (time, mut rest) = value.split_first_chunk::<8>().ok_or_else(short_record)?;
        let mut field = || {
            let (len, bytes) = rest.split_first_chunk::<4>().ok_or_else(short_record)?;
            let (field, next) = bytes
                .split_at_checked(u32::from_le_bytes(*len) as usize)
                .ok_or_else(short_record)?;
            rest = next;
            utf8(field)
        };
        Ok(Self {
            pk: utf8(pk)?,
            time_us: i64::from_le_bytes(*time),
            did: field()?,
            collection: field()?,
            kind: field()?,
            operation: field()?,
            raw_json: utf8(rest)?,
        })
    }

    pub(crate) fn into_owned(self) -> BlueskyRow {
        BlueskyRow {
            pk: self.pk.to_owned(),
            did: self.did.to_owned(),
            collection: self.collection.to_owned(),
            kind: self.kind.to_owned(),
            operation: self.operation.to_owned(),
            time_us: self.time_us,
            raw_json: self.raw_json.to_owned(),
        }
    }
}

fn short_record() -> Error {
    corrupt("short Bluesky primary value")
}

pub(crate) fn corrupt(message: &str) -> Error {
    Error::Corruption(message.into())
}

pub(crate) fn utf8(bytes: &[u8]) -> Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| corrupt("invalid UTF-8 in Bluesky tree"))
}
