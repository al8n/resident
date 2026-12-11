use core::{
  fmt,
  marker::PhantomData,
  num::{NonZeroU32, NonZeroUsize},
};

use serde_core::{
  Deserialize, Deserializer, Serialize, Serializer,
  de::{self, MapAccess, Visitor},
  ser::SerializeStruct,
};

use super::Options;
use crate::{
  Limit, TeamLane, TeamOptions,
  options::serde_impls::{
    LaneTable, Named, NumberOrUnlimited, apply, duration_of, limit_of, read_required, read_table,
  },
};

/// A pooled team's fields, in the order they are written.
const FIELDS: &[&str] = &[
  "team",
  "lanes",
  "batch",
  "batch_ceiling",
  "pass_limit",
  "max_wait",
];

/// Every field is written, every lane of each table with it, but `batch_ceiling`: it holds the
/// lanes that have a ceiling, and is left out where none has.
impl<L: TeamLane> Serialize for Options<L> {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let ceilings = self.ceiling.iter().any(|(_, ceiling)| ceiling.is_some());
    let fields = FIELDS.len() - usize::from(!ceilings);
    let mut state = serializer.serialize_struct("Options", fields)?;
    state.serialize_field("team", &self.team)?;
    state.serialize_field("lanes", &self.lanes)?;
    state.serialize_field("batch", &LaneTable::new(&self.batch, |&batch| Some(batch)))?;
    if ceilings {
      let table = LaneTable::new(&self.ceiling, |&ceiling| ceiling);
      state.serialize_field("batch_ceiling", &table)?;
    } else {
      state.skip_field("batch_ceiling")?;
    }
    let table = LaneTable::new(&self.pass_limit, |&limit| Some(NumberOrUnlimited(limit)));
    state.serialize_field("pass_limit", &table)?;
    let table = LaneTable::new(&self.max_wait, |&wait| Some(limit_of(wait)));
    state.serialize_field("max_wait", &table)?;
    state.end()
  }
}

/// `team` and `lanes` are required; each lane table names any of the lanes, and a lane it leaves
/// out keeps its default. The options are built through `Options::new`, and each value a lane table
/// names is put at the position whose lane bears its name: no lane's own index is read.
impl<'de, L: TeamLane> Deserialize<'de> for Options<L> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_struct("Options", FIELDS, OptionsVisitor(PhantomData))
  }
}

/// Reads a pooled team's map.
struct OptionsVisitor<L>(PhantomData<fn() -> L>);

impl<'de, L: TeamLane> Visitor<'de> for OptionsVisitor<L> {
  type Value = Options<L>;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a pooled team's options: `team` and `lanes`, and any of the lane tables")
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Options<L>, A::Error> {
    let mut team: Option<TeamOptions> = None;
    let mut lanes: Option<fairlane::Options<L>> = None;
    let mut batch: Option<Named<NonZeroUsize, L>> = None;
    let mut batch_ceiling: Option<Named<NonZeroUsize, L>> = None;
    let mut pass_limit: Option<Named<NumberOrUnlimited<NonZeroU32>, L>> = None;
    let mut max_wait: Option<Named<Limit, L>> = None;
    while let Some(field) = map.next_key::<Field>()? {
      match field {
        Field::Team => read_required(&mut map, &mut team, "team")?,
        Field::Lanes => read_required(&mut map, &mut lanes, "lanes")?,
        Field::Batch => read_table(&mut map, &mut batch, "batch")?,
        Field::BatchCeiling => read_table(&mut map, &mut batch_ceiling, "batch_ceiling")?,
        Field::PassLimit => read_table(&mut map, &mut pass_limit, "pass_limit")?,
        Field::MaxWait => read_table(&mut map, &mut max_wait, "max_wait")?,
      }
    }
    let team = team.ok_or_else(|| de::Error::missing_field("team"))?;
    let lanes = lanes.ok_or_else(|| de::Error::missing_field("lanes"))?;
    let mut options = Options::new(team, lanes);
    apply(&mut options.batch, batch.as_ref(), |cap| cap)
      .map_err(<A::Error as de::Error>::custom)?;
    apply(&mut options.ceiling, batch_ceiling.as_ref(), Some)
      .map_err(<A::Error as de::Error>::custom)?;
    apply(&mut options.pass_limit, pass_limit.as_ref(), |limit| {
      limit.0
    })
    .map_err(<A::Error as de::Error>::custom)?;
    apply(&mut options.max_wait, max_wait.as_ref(), duration_of)
      .map_err(<A::Error as de::Error>::custom)?;
    Ok(options)
  }
}

/// A field of a pooled team's map.
enum Field {
  Team,
  Lanes,
  Batch,
  BatchCeiling,
  PassLimit,
  MaxWait,
}

impl<'de> Deserialize<'de> for Field {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(FieldVisitor)
  }
}

struct FieldVisitor;

impl Visitor<'_> for FieldVisitor {
  type Value = Field;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a field of a pooled team's options")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<Field, E> {
    match name {
      "team" => Ok(Field::Team),
      "lanes" => Ok(Field::Lanes),
      "batch" => Ok(Field::Batch),
      "batch_ceiling" => Ok(Field::BatchCeiling),
      "pass_limit" => Ok(Field::PassLimit),
      "max_wait" => Ok(Field::MaxWait),
      _ => Err(E::unknown_field(name, FIELDS)),
    }
  }
}
