use core::{
  fmt,
  marker::PhantomData,
  num::{NonZeroU32, NonZeroUsize},
};

use fairlane::PerLane;
use serde::{
  Deserialize, Deserializer, Serialize, Serializer,
  de::{self, DeserializeSeed, MapAccess, Visitor},
  ser::SerializeStruct,
};

use super::Options;
use crate::{
  Limit, TeamLane, TeamOptions,
  options::serde_impls::{
    LaneTable, Named, NumberOrUnlimited, apply, duration_of, limit_of, read_optional,
    read_required, read_table,
  },
};

/// A keyed team's fields, in the order they are written.
pub(crate) const FIELDS: &[&str] = &[
  "team",
  "depth",
  "max_streams",
  "released_scopes",
  "pass_limit",
  "max_wait",
];

/// A pipelined team's fields: a keyed team's, and the window.
const PIPELINED_FIELDS: &[&str] = &[
  "team",
  "depth",
  "max_streams",
  "released_scopes",
  "pass_limit",
  "max_wait",
  "window",
];

/// Every field is written, every lane of each table with it; no most streams as `unlimited`.
impl<L: TeamLane> Serialize for Options<L> {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let mut state = serializer.serialize_struct("Options", FIELDS.len())?;
    write_fields(self, &mut state)?;
    state.end()
  }
}

/// Writes a keyed team's fields into `state`, in their order: a pipelined team's writer writes
/// them too, and its window after them.
pub(crate) fn write_fields<L: TeamLane, S: SerializeStruct>(
  options: &Options<L>,
  state: &mut S,
) -> Result<(), S::Error> {
  state.serialize_field("team", &options.team)?;
  state.serialize_field("depth", &options.depth)?;
  state.serialize_field("max_streams", &NumberOrUnlimited(options.max_streams))?;
  state.serialize_field("released_scopes", &options.released_scopes)?;
  let table = LaneTable::new(&options.pass_limit, |&limit| Some(NumberOrUnlimited(limit)));
  state.serialize_field("pass_limit", &table)?;
  let table = LaneTable::new(&options.max_wait, |&wait| Some(limit_of(wait)));
  state.serialize_field("max_wait", &table)
}

/// `team` and `depth` are required, and every other field may be left out; `window` is a
/// pipelined team's, and an unknown field here. The options are built through `Options::new`, and
/// each value a lane table names is put at the position whose lane bears its name: no lane's own
/// index is read.
impl<'de, L: TeamLane> Deserialize<'de> for Options<L> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    KeyedReader::<L>::keyed()
      .deserialize(deserializer)
      .map(|(options, _)| options)
  }
}

/// Reads a keyed team's document, or a pipelined team's: a keyed team's, flat, with the window
/// beside its fields. It answers the keyed options, and the window where one was read.
pub(crate) struct KeyedReader<L> {
  window: bool,
  lane: PhantomData<fn() -> L>,
}

impl<L> KeyedReader<L> {
  /// A keyed team's reader, to which a window is an unknown field.
  const fn keyed() -> Self {
    Self {
      window: false,
      lane: PhantomData,
    }
  }

  /// A pipelined team's reader, which reads the window too.
  pub(crate) const fn pipelined() -> Self {
    Self {
      window: true,
      lane: PhantomData,
    }
  }
}

impl<'de, L: TeamLane> DeserializeSeed<'de> for KeyedReader<L> {
  type Value = (Options<L>, Option<NonZeroUsize>);

  fn deserialize<D: Deserializer<'de>>(
    self,
    deserializer: D,
  ) -> Result<(Options<L>, Option<NonZeroUsize>), D::Error> {
    let fields = if self.window {
      PIPELINED_FIELDS
    } else {
      FIELDS
    };
    deserializer.deserialize_struct("Options", fields, self)
  }
}

impl<'de, L: TeamLane> Visitor<'de> for KeyedReader<L> {
  type Value = (Options<L>, Option<NonZeroUsize>);

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    if self.window {
      f.write_str("a pipelined team's options: `team` and `depth`, and any of the others")
    } else {
      f.write_str("a keyed team's options: `team` and `depth`, and any of the others")
    }
  }

  fn visit_map<A: MapAccess<'de>>(
    self,
    mut map: A,
  ) -> Result<(Options<L>, Option<NonZeroUsize>), A::Error> {
    let mut team: Option<TeamOptions> = None;
    let mut depth: Option<PerLane<NonZeroUsize, L>> = None;
    let mut max_streams: Option<NumberOrUnlimited<NonZeroUsize>> = None;
    let mut released_scopes: Option<usize> = None;
    let mut pass_limit: Option<Named<NumberOrUnlimited<NonZeroU32>, L>> = None;
    let mut max_wait: Option<Named<Limit, L>> = None;
    let mut window: Option<NonZeroUsize> = None;
    let key = FieldKey {
      window: self.window,
    };
    while let Some(field) = map.next_key_seed(key)? {
      match field {
        Field::Team => read_required(&mut map, &mut team, "team")?,
        Field::Depth => read_required(&mut map, &mut depth, "depth")?,
        Field::MaxStreams => read_optional(&mut map, &mut max_streams, "max_streams")?,
        Field::ReleasedScopes => {
          read_optional(&mut map, &mut released_scopes, "released_scopes")?;
        }
        Field::PassLimit => read_table(&mut map, &mut pass_limit, "pass_limit")?,
        Field::MaxWait => read_table(&mut map, &mut max_wait, "max_wait")?,
        Field::Window => read_optional(&mut map, &mut window, "window")?,
      }
    }
    let team = team.ok_or_else(|| de::Error::missing_field("team"))?;
    let depth = depth.ok_or_else(|| de::Error::missing_field("depth"))?;
    let mut options = Options::new(team, depth);
    if let Some(max_streams) = max_streams {
      options = options.with_max_streams(max_streams.0);
    }
    if let Some(released_scopes) = released_scopes {
      options = options.with_released_scopes(released_scopes);
    }
    apply(&mut options.pass_limit, pass_limit.as_ref(), |limit| {
      limit.0
    })
    .map_err(<A::Error as de::Error>::custom)?;
    apply(&mut options.max_wait, max_wait.as_ref(), duration_of)
      .map_err(<A::Error as de::Error>::custom)?;
    Ok((options, window))
  }
}

/// A field of a keyed or a pipelined team's map.
enum Field {
  Team,
  Depth,
  MaxStreams,
  ReleasedScopes,
  PassLimit,
  MaxWait,
  Window,
}

/// Reads a key as the field it names. `window` is a field of a pipelined team's document alone.
#[derive(Clone, Copy)]
struct FieldKey {
  window: bool,
}

impl<'de> DeserializeSeed<'de> for FieldKey {
  type Value = Field;

  fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Field, D::Error> {
    deserializer.deserialize_identifier(self)
  }
}

impl Visitor<'_> for FieldKey {
  type Value = Field;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a field of a keyed or a pipelined team's options")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<Field, E> {
    match name {
      "team" => Ok(Field::Team),
      "depth" => Ok(Field::Depth),
      "max_streams" => Ok(Field::MaxStreams),
      "released_scopes" => Ok(Field::ReleasedScopes),
      "pass_limit" => Ok(Field::PassLimit),
      "max_wait" => Ok(Field::MaxWait),
      "window" if self.window => Ok(Field::Window),
      _ => {
        let fields = if self.window {
          PIPELINED_FIELDS
        } else {
          FIELDS
        };
        Err(E::unknown_field(name, fields))
      }
    }
  }
}
