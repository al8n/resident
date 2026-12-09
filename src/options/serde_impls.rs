use core::fmt;

use serde_core::{Deserialize, Deserializer, Serialize, Serializer, de};

use super::{Limit, ParseLimitError};

/// A limit is its one string: `unlimited`, or a duration in `jiff`'s friendly format.
impl Serialize for Limit {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(self)
  }
}

/// A limit is read from its one string, through [`FromStr`](core::str::FromStr). A unit and a
/// `None` are refused with the `null` refusal: neither reads as no limit.
impl<'de> Deserialize<'de> for Limit {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(LimitVisitor)
  }
}

/// Reads a limit's one string. A format whose `deserialize_str` meets a unit forwards it to
/// `visit_unit`, where serde's own answer is a generic "invalid type": this one names the refusal.
struct LimitVisitor;

impl de::Visitor<'_> for LimitVisitor {
  type Value = Limit;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a limit: `unlimited`, or a duration such as `30s`")
  }

  fn visit_str<E: de::Error>(self, text: &str) -> Result<Limit, E> {
    text.parse().map_err(E::custom)
  }

  fn visit_unit<E: de::Error>(self) -> Result<Limit, E> {
    Err(E::custom(ParseLimitError::word_null()))
  }

  fn visit_none<E: de::Error>(self) -> Result<Limit, E> {
    Err(E::custom(ParseLimitError::word_null()))
  }
}
