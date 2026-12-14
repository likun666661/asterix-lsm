//! Native column codecs for ASTRSC06. Wire integers are little endian.
pub mod dict_fsst;
pub mod fastlanes;
pub mod fsst12;
pub mod fsst8;
pub mod german;
mod symbols;

pub use dict_fsst::{DictFsst12Column, Fsst12PrefixColumn};
pub use fastlanes::{FastLanesI64, FastLanesU32};
pub use fsst8::{Fsst8Decoder, Fsst8Encoder};
pub use fsst12::{Fsst12Decoder, Fsst12Encoder};
pub use german::{FilterStats, GermanString, GermanStringColumn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidData;
impl std::fmt::Display for InvalidData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid FastLanes column")
    }
}
impl std::error::Error for InvalidData {}
pub type Result<T> = std::result::Result<T, InvalidData>;

fn take<'a>(src: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    src.split_off(..len).ok_or(InvalidData)
}
fn read32(src: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_le_bytes(take(src, 4)?.try_into().unwrap()) as usize)
}
