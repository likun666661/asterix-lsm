//! Streaming raw_json UDF for FixedPAX. Unselected fields are skipped
//! with serde's IgnoredAny and never become an allocated document tree.

use std::fmt;

use lsm_engine::schemaless::PathStep;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};

pub enum Match<'a> {
    Str(&'a str),
    Object,
}

pub fn visit(
    raw: &[u8],
    path: &[PathStep],
    apply: &mut impl FnMut(Match<'_>),
) -> serde_json::Result<()> {
    let mut input = serde_json::Deserializer::from_slice(raw);
    Seed { path, apply }.deserialize(&mut input)?;
    input.end()
}

struct Seed<'p, 'a, F> {
    path: &'p [PathStep],
    apply: &'a mut F,
}

impl<'de, F: FnMut(Match<'_>)> DeserializeSeed<'de> for Seed<'_, '_, F> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de, F: FnMut(Match<'_>)> Visitor<'de> for Seed<'_, '_, F> {
    type Value = ();

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON value")
    }

    fn visit_str<E>(self, value: &str) -> Result<(), E> {
        if self.path.is_empty() {
            (self.apply)(Match::Str(value));
        }
        Ok(())
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }
    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }
    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }
    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }
    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        if let Some((PathStep::Each, tail)) = self.path.split_first() {
            while seq
                .next_element_seed(Seed {
                    path: tail,
                    apply: self.apply,
                })?
                .is_some()
            {}
        } else {
            while seq.next_element::<IgnoredAny>()?.is_some() {}
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        if let Some((PathStep::Field(name), tail)) = self.path.split_first() {
            let mut found = false;
            while let Some(key_matches) = map.next_key_seed(Key(name))? {
                if key_matches && !found {
                    map.next_value_seed(Seed {
                        path: tail,
                        apply: self.apply,
                    })?;
                    found = true;
                } else {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        } else {
            if self.path.is_empty() {
                (self.apply)(Match::Object);
            }
            while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        }
        Ok(())
    }
}

struct Key<'a>(&'a str);

impl<'de> DeserializeSeed<'de> for Key<'_> {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<bool, D::Error> {
        de.deserialize_str(self)
    }
}

impl Visitor<'_> for Key<'_> {
    type Value = bool;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a JSON object key")
    }

    fn visit_str<E>(self, key: &str) -> Result<bool, E> {
        Ok(key == self.0)
    }
}
