use serde_core::{
  Deserialize, Deserializer, Serialize, Serializer, de::DeserializeSeed, ser::SerializeStruct,
};

use super::Options;
use crate::{
  TeamLane,
  keyed::serde_impls::{FIELDS, KeyedReader, write_fields},
};

/// A keyed team's fields, flat, and `window` after them where one is set.
impl<L: TeamLane> Serialize for Options<L> {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let fields = FIELDS.len() + usize::from(self.window.is_some());
    let mut state = serializer.serialize_struct("Options", fields)?;
    write_fields(&self.keyed, &mut state)?;
    match self.window {
      Some(window) => state.serialize_field("window", &window)?,
      None => state.skip_field("window")?,
    }
    state.end()
  }
}

/// A keyed team's document, with `window` beside its fields: it may be left out, and is then the
/// width, read at `resolve`.
impl<'de, L: TeamLane> Deserialize<'de> for Options<L> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let (keyed, window) = KeyedReader::<L>::pipelined().deserialize(deserializer)?;
    Ok(Self { keyed, window })
  }
}
