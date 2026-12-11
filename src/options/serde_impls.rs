use core::{
  fmt,
  marker::PhantomData,
  num::{NonZeroU64, NonZeroUsize},
  time::Duration,
};

use fairlane::{Lane, PerLane};
use jiff::fmt::{
  StdFmtWrite,
  friendly::{SpanParser, SpanPrinter},
};
use serde_core::{
  Deserialize, Deserializer, Serialize, Serializer,
  de::{self, DeserializeSeed, MapAccess, Visitor},
  ser::{self, SerializeMap, SerializeStruct},
};
use smol_bytes::Utf8Bytes;
use typenum::Unsigned;

use super::{Limit, ParseLimitError, Share, TeamOptions, Tier, Tiered, UNLIMITED, Width};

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

/// Reads one option's value through `seed`, and refuses a `null` by the option's name: a `null`
/// is no value, and never reads as a default or as no limit.
///
/// Every value of a document of the crate's own is read through it. JSON and YAML answer
/// `deserialize_option` with `visit_none` for a `null`, and with `visit_some` otherwise; TOML has
/// no `null`, and always answers `visit_some`.
struct NotNull<S> {
  seed: S,
  of: Of,
}

/// Whose value a `null` stood in for, which its refusal names.
#[derive(Clone, Copy)]
enum Of {
  /// A required option's.
  Required(&'static str),
  /// An option's that may be left out.
  Optional(&'static str),
  /// A lane's, in a lane table: the lane's name, and the table's.
  Lane {
    lane: &'static str,
    option: &'static str,
  },
}

impl Of {
  /// The option's name.
  const fn option(self) -> &'static str {
    match self {
      Self::Required(option) | Self::Optional(option) | Self::Lane { option, .. } => option,
    }
  }
}

impl fmt::Display for Of {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Required(option) => write!(f, "`{option}` is `null`, which is no value: write one"),
      Self::Optional(option) => {
        write!(
          f,
          "`{option}` is `null`, which is no value: write one, or leave it out"
        )
      }
      Self::Lane { lane, option } => write!(
        f,
        "lane `{lane}` of `{option}` is `null`, which is no value: write one, or leave it out"
      ),
    }
  }
}

impl<'de, S: DeserializeSeed<'de>> DeserializeSeed<'de> for NotNull<S> {
  type Value = S::Value;

  fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<S::Value, D::Error> {
    deserializer.deserialize_option(self)
  }
}

impl<'de, S: DeserializeSeed<'de>> Visitor<'de> for NotNull<S> {
  type Value = S::Value;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "a value of `{}`", self.of.option())
  }

  fn visit_none<E: de::Error>(self) -> Result<S::Value, E> {
    Err(E::custom(self.of))
  }

  fn visit_unit<E: de::Error>(self) -> Result<S::Value, E> {
    Err(E::custom(self.of))
  }

  fn visit_some<D: Deserializer<'de>>(self, deserializer: D) -> Result<S::Value, D::Error> {
    self.seed.deserialize(deserializer)
  }
}

/// Reads the value of the required field `option` into `slot`. A `null` is refused by the field's
/// name, and so is the field written a second time, with serde's `duplicate_field`.
pub(crate) fn read_required<'de, A: MapAccess<'de>, T: Deserialize<'de>>(
  map: &mut A,
  slot: &mut Option<T>,
  option: &'static str,
) -> Result<(), A::Error> {
  let seed = NotNull {
    seed: PhantomData::<T>,
    of: Of::Required(option),
  };
  read(map, slot, seed)
}

/// Reads the value of the field `option`, which may be left out, into `slot`, with the same two
/// refusals as `read_required`.
pub(crate) fn read_optional<'de, A: MapAccess<'de>, T: Deserialize<'de>>(
  map: &mut A,
  slot: &mut Option<T>,
  option: &'static str,
) -> Result<(), A::Error> {
  let seed = NotNull {
    seed: PhantomData::<T>,
    of: Of::Optional(option),
  };
  read(map, slot, seed)
}

/// Reads one field's value into `slot` through `seed`: refused with serde's `duplicate_field`
/// where `slot` already holds one.
fn read<'de, A: MapAccess<'de>, S: DeserializeSeed<'de>>(
  map: &mut A,
  slot: &mut Option<S::Value>,
  seed: NotNull<S>,
) -> Result<(), A::Error> {
  if slot.is_some() {
    return Err(de::Error::duplicate_field(seed.of.option()));
  }
  *slot = Some(map.next_value_seed(seed)?);
  Ok(())
}

/// Reads the lane table `option` into `slot`, with the same two refusals as `read_optional`. The
/// table holds a value at each position whose lane the document named, and none elsewhere.
pub(crate) fn read_table<'de, A: MapAccess<'de>, V: Deserialize<'de>, L: Lane>(
  map: &mut A,
  slot: &mut Option<Named<V, L>>,
  option: &'static str,
) -> Result<(), A::Error> {
  let seed = NotNull {
    seed: TableReader::<V, L> {
      option,
      values: PhantomData,
    },
    of: Of::Optional(option),
  };
  read(map, slot, seed)
}

/// A lane table as a document wrote it: at each position of the lanes, in their order, the lane
/// that `from_index` answers there, and the value the document named for it, if any.
///
/// A name is matched to the first position whose lane bears it, as `fairlane` reads a whole table,
/// and its value is stored there. No lane's own index is read: `resolve` checks it once the options
/// are read, and refuses by name one that does not round-trip.
pub(crate) struct Named<V, L> {
  /// The table's name in the document.
  option: &'static str,
  positions: Vec<(L, Option<V>)>,
}

/// Writes into `table` what `write` makes of each value that `named` holds, at that value's
/// position; every other position keeps its value. Nothing changes where the table was left out.
///
/// Each value stays at the position its name was matched at: no lane is looked for again, by its
/// own index or by `Eq`, which a hand-written vocabulary may answer alike for two lanes. A
/// `PerLane` is made only through `from_fn`, whose calls `fairlane` documents in no order. So the
/// values are handed over in the lanes' order, one at each call, and the table is taken only where
/// `iter`, which `fairlane` documents in the lanes' order, reads each position back with its own.
///
/// # Errors
///
/// [`Unordered`], where `from_fn` handed the positions over in another order: nothing is written,
/// and the document is refused by the table's name.
pub(crate) fn apply<T: Copy + PartialEq, V: Copy, L: Lane>(
  table: &mut PerLane<T, L>,
  named: Option<&Named<V, L>>,
  write: impl Fn(V) -> T,
) -> Result<(), Unordered> {
  let Some(named) = named else {
    return Ok(());
  };
  // Each position's value, in the lanes' order: the one named there, or the one it holds.
  let values: Vec<T> = table
    .iter()
    .zip(&named.positions)
    .map(|((_, &held), &(_, value))| match value {
      Some(value) => write(value),
      None => held,
    })
    .collect();
  let Some(&first) = values.first() else {
    return Ok(());
  };
  let mut handed = values.iter().copied();
  let built: PerLane<T, L> = PerLane::from_fn(|_| handed.next().unwrap_or(first));
  if built
    .iter()
    .map(|(_, &value)| value)
    .ne(values.iter().copied())
  {
    return Err(Unordered(named.option));
  }
  *table = built;
  Ok(())
}

/// A lane table that `PerLane::from_fn` did not build in its lanes' order: the table's name.
pub(crate) struct Unordered(&'static str);

impl fmt::Display for Unordered {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "the lane table `{}` was not built in its lanes' order",
      self.0
    )
  }
}

/// Reads a lane table: a map keyed by lane name, that names any of the lanes. Each value is read
/// through the `null` reader, with its lane's name in the refusal, and stored at the first position
/// whose lane bears that name. A name that is no lane's, and a lane named twice, are refused in
/// `fairlane`'s own words.
struct TableReader<V, L> {
  option: &'static str,
  values: PhantomData<fn() -> (V, L)>,
}

impl<'de, V: Deserialize<'de>, L: Lane> DeserializeSeed<'de> for TableReader<V, L> {
  type Value = Named<V, L>;

  fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Named<V, L>, D::Error> {
    deserializer.deserialize_map(self)
  }
}

impl<'de, V: Deserialize<'de>, L: Lane> Visitor<'de> for TableReader<V, L> {
  type Value = Named<V, L>;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "a table of `{}`: a map keyed by lane name", self.option)
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Named<V, L>, A::Error> {
    let mut positions: Vec<(L, Option<V>)> = lanes::<L>().map(|lane| (lane, None)).collect();
    while let Some(name) = map.next_key::<Utf8Bytes>()? {
      // The first position whose lane bears the name: never the lane's own index, which only
      // `resolve` checks.
      let Some((lane, value)) = positions
        .iter_mut()
        .find(|(lane, _)| lane.as_str() == name.as_str())
      else {
        return Err(de::Error::custom(UnknownLane::<L> {
          name: name.as_str(),
          lane: PhantomData,
        }));
      };
      if value.is_some() {
        return Err(de::Error::custom(format_args!(
          "duplicate lane `{}`",
          lane.as_str()
        )));
      }
      let of = Of::Lane {
        lane: lane.as_str(),
        option: self.option,
      };
      *value = Some(map.next_value_seed(NotNull {
        seed: PhantomData::<V>,
        of,
      })?);
    }
    Ok(Named {
      option: self.option,
      positions,
    })
  }
}

/// Every lane of `L`, in its order.
fn lanes<L: Lane>() -> impl Iterator<Item = L> {
  (0..<L::N as Unsigned>::USIZE).filter_map(L::from_index)
}

/// A name that is no lane's, refused in `fairlane`'s own words, which name every lane.
struct UnknownLane<'a, L> {
  name: &'a str,
  lane: PhantomData<fn() -> L>,
}

impl<L: Lane> fmt::Display for UnknownLane<'_, L> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "unknown lane `{}`, expected one of", self.name)?;
    for (position, lane) in lanes::<L>().enumerate() {
      let separator = if position == 0 { " " } else { ", " };
      write!(f, "{separator}`{}`", lane.as_str())?;
    }
    Ok(())
  }
}

/// A lane table as it is written: a map keyed by lane name, in the lanes' order. Each lane's value
/// is what `write` makes of it, and a lane for which `write` answers `None` is left out.
pub(crate) struct LaneTable<'a, T, V, L: Lane> {
  table: &'a PerLane<T, L>,
  write: fn(&T) -> Option<V>,
}

impl<'a, T, V, L: Lane> LaneTable<'a, T, V, L> {
  /// `table`, each lane's value written as `write` makes it.
  pub(crate) fn new(table: &'a PerLane<T, L>, write: fn(&T) -> Option<V>) -> Self {
    Self { table, write }
  }
}

/// Each lane under its name, in the lanes' order; a lane left out is not written.
impl<T, V: Serialize, L: Lane> Serialize for LaneTable<'_, T, V, L> {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let written = self
      .table
      .iter()
      .filter(|&(_, value)| (self.write)(value).is_some())
      .count();
    let mut map = serializer.serialize_map(Some(written))?;
    for (lane, value) in self.table.iter() {
      if let Some(value) = (self.write)(value) {
        map.serialize_entry(lane.as_str(), &value)?;
      }
    }
    map.end()
  }
}

/// A duration, as its text in `jiff`'s friendly format, the text a `Limit` writes for a time:
/// `30s`, `1h 30m`, `500ms`. It is read in that format alone.
pub(crate) struct Friendly(pub(crate) Duration);

impl fmt::Display for Friendly {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    SpanPrinter::new()
      .print_unsigned_duration(&self.0, StdFmtWrite(f))
      .map_err(|_| fmt::Error)
  }
}

/// A duration is its text in `jiff`'s friendly format.
impl Serialize for Friendly {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(self)
  }
}

/// A duration is read from its text in `jiff`'s friendly format alone.
impl<'de> Deserialize<'de> for Friendly {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_str(FriendlyVisitor)
  }
}

/// Reads a duration's text, with `jiff`'s own reason where it is none.
struct FriendlyVisitor;

impl Visitor<'_> for FriendlyVisitor {
  type Value = Friendly;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a duration such as `30s` or `1h 30m`")
  }

  fn visit_str<E: de::Error>(self, text: &str) -> Result<Friendly, E> {
    SpanParser::new()
      .parse_unsigned_duration(text)
      .map(Friendly)
      .map_err(|reason| E::custom(format_args!("not a duration: {reason}")))
  }
}

/// The `Limit` a duration that may be none is written as: `unlimited` for none.
pub(crate) const fn limit_of(duration: Option<Duration>) -> Limit {
  match duration {
    Some(duration) => Limit::After(duration),
    None => Limit::Unlimited,
  }
}

/// The duration a `Limit` read for such an option names: none for `unlimited`.
pub(crate) const fn duration_of(limit: Limit) -> Option<Duration> {
  match limit {
    Limit::After(duration) => Some(duration),
    Limit::Unlimited => None,
  }
}

/// A number above zero, or no most: written as the number, or as the word `unlimited`.
#[derive(Clone, Copy)]
pub(crate) struct NumberOrUnlimited<N>(pub(crate) Option<N>);

/// The number, or the word `unlimited` for none.
impl<N: Serialize> Serialize for NumberOrUnlimited<N> {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    match &self.0 {
      Some(number) => number.serialize(serializer),
      None => serializer.serialize_str(UNLIMITED),
    }
  }
}

/// A number above zero that fits `N`, or the word `unlimited` for none.
impl<'de, N: TryFrom<NonZeroU64>> Deserialize<'de> for NumberOrUnlimited<N> {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_any(NumberOrUnlimitedVisitor(PhantomData))
  }
}

/// Reads a number or the word `unlimited`. A format hands an integer to `visit_u64`, or to
/// `visit_i64`, as TOML does with every integer.
struct NumberOrUnlimitedVisitor<N>(PhantomData<fn() -> N>);

impl<N: TryFrom<NonZeroU64>> Visitor<'_> for NumberOrUnlimitedVisitor<N> {
  type Value = NumberOrUnlimited<N>;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("`unlimited`, or a number above zero")
  }

  fn visit_u64<E: de::Error>(self, number: u64) -> Result<NumberOrUnlimited<N>, E> {
    NonZeroU64::new(number)
      .and_then(|number| N::try_from(number).ok())
      .map(|number| NumberOrUnlimited(Some(number)))
      .ok_or_else(|| E::invalid_value(de::Unexpected::Unsigned(number), &self))
  }

  fn visit_i64<E: de::Error>(self, number: i64) -> Result<NumberOrUnlimited<N>, E> {
    match u64::try_from(number) {
      Ok(number) => self.visit_u64(number),
      Err(_) => Err(E::invalid_value(de::Unexpected::Signed(number), &self)),
    }
  }

  fn visit_str<E: de::Error>(self, text: &str) -> Result<NumberOrUnlimited<N>, E> {
    if text == UNLIMITED {
      Ok(NumberOrUnlimited(None))
    } else {
      Err(E::invalid_value(de::Unexpected::Str(text), &self))
    }
  }
}

/// A width's two keys.
const WIDTHS: &[&str] = &["fixed", "cores"];

/// A width is a map of one entry, in every format: `fixed`, a number, or `cores`, a share.
impl Serialize for Width {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(1))?;
    match self {
      Self::Fixed(width) => map.serialize_entry("fixed", width)?,
      Self::Cores(share) => map.serialize_entry("cores", share)?,
    }
    map.end()
  }
}

/// A width is read from a map of exactly one entry, `fixed` or `cores`: a bare number, a map of no
/// entry and a map of two are each refused.
impl<'de> Deserialize<'de> for Width {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_map(WidthVisitor)
  }
}

/// Reads a width's map.
struct WidthVisitor;

impl<'de> Visitor<'de> for WidthVisitor {
  type Value = Width;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a width: a map of one entry, `fixed` or `cores`")
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Width, A::Error> {
    let width = match map.next_key::<WidthKey>()? {
      Some(WidthKey::Fixed) => Width::Fixed(map.next_value_seed(NotNull {
        seed: PhantomData::<NonZeroUsize>,
        of: Of::Required("fixed"),
      })?),
      Some(WidthKey::Cores) => Width::Cores(map.next_value_seed(NotNull {
        seed: PhantomData::<Share>,
        of: Of::Required("cores"),
      })?),
      None => return Err(de::Error::invalid_length(0, &self)),
    };
    if map.next_key::<WidthKey>()?.is_some() {
      return Err(de::Error::invalid_length(2, &self));
    }
    Ok(width)
  }
}

/// A key of a width's map.
enum WidthKey {
  Fixed,
  Cores,
}

impl<'de> Deserialize<'de> for WidthKey {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(WidthKeyVisitor)
  }
}

struct WidthKeyVisitor;

impl Visitor<'_> for WidthKeyVisitor {
  type Value = WidthKey;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("`fixed` or `cores`")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<WidthKey, E> {
    match name {
      "fixed" => Ok(WidthKey::Fixed),
      "cores" => Ok(WidthKey::Cores),
      _ => Err(E::unknown_field(name, WIDTHS)),
    }
  }
}

/// A share's fields, in the order they are written.
const SHARE_FIELDS: &[&str] = &["per", "at_most"];

/// A share is written `per`, then `at_most`: a number, or `unlimited` where it sets no most.
impl Serialize for Share {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let mut state = serializer.serialize_struct("Share", SHARE_FIELDS.len())?;
    state.serialize_field("per", &self.per)?;
    state.serialize_field("at_most", &NumberOrUnlimited(self.at_most))?;
    state.end()
  }
}

/// `per` is required, and `at_most` may be left out, which sets no most. An unknown field is
/// refused.
impl<'de> Deserialize<'de> for Share {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_struct("Share", SHARE_FIELDS, ShareVisitor)
  }
}

/// Reads a share's map.
struct ShareVisitor;

impl<'de> Visitor<'de> for ShareVisitor {
  type Value = Share;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a share of the cores: `per`, and optionally `at_most`")
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Share, A::Error> {
    let mut per: Option<NonZeroUsize> = None;
    let mut at_most: Option<NumberOrUnlimited<NonZeroUsize>> = None;
    while let Some(field) = map.next_key::<ShareField>()? {
      match field {
        ShareField::Per => read_required(&mut map, &mut per, "per")?,
        ShareField::AtMost => read_optional(&mut map, &mut at_most, "at_most")?,
      }
    }
    let share = Share::new(per.ok_or_else(|| de::Error::missing_field("per"))?);
    Ok(
      at_most
        .and_then(|at_most| at_most.0)
        .map_or(share, |most| share.at_most(most)),
    )
  }
}

/// A field of a share's map.
enum ShareField {
  Per,
  AtMost,
}

impl<'de> Deserialize<'de> for ShareField {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(ShareFieldVisitor)
  }
}

struct ShareFieldVisitor;

impl Visitor<'_> for ShareFieldVisitor {
  type Value = ShareField;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("`per` or `at_most`")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<ShareField, E> {
    match name {
      "per" => Ok(ShareField::Per),
      "at_most" => Ok(ShareField::AtMost),
      _ => Err(E::unknown_field(name, SHARE_FIELDS)),
    }
  }
}

/// A team's fields, in the order they are written.
const TEAM_FIELDS: &[&str] = &[
  "label",
  "width",
  "stall_timeout",
  "build_timeout",
  "restart_limit",
  "backoff",
  "max_backoff",
  "stall_notice",
  "sample_period",
  "quarantine",
  "stack_size",
];

/// Every option is written, its default included, but the stack size where it is the
/// platform's. Each timeout is written as its first tier, and a value in which a higher tier wrote
/// either timeout is refused by name before anything is written.
impl Serialize for TeamOptions {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    let stall_timeout = first_tier::<S::Error>("stall_timeout", &self.stall_timeout)?;
    let build_timeout = first_tier::<S::Error>("build_timeout", &self.build_timeout)?;
    let fields = TEAM_FIELDS.len() - usize::from(self.stack_size.is_none());
    let mut state = serializer.serialize_struct("TeamOptions", fields)?;
    state.serialize_field("label", &self.label)?;
    state.serialize_field("width", &self.width)?;
    state.serialize_field("stall_timeout", &stall_timeout)?;
    state.serialize_field("build_timeout", &build_timeout)?;
    state.serialize_field("restart_limit", &self.restart_limit)?;
    state.serialize_field("backoff", &Friendly(self.backoff))?;
    state.serialize_field("max_backoff", &Friendly(self.max_backoff))?;
    state.serialize_field("stall_notice", &limit_of(self.stall_notice))?;
    state.serialize_field("sample_period", &Friendly(self.sample_period))?;
    state.serialize_field("quarantine", &self.quarantine)?;
    match self.stack_size {
      Some(stack_size) => state.serialize_field("stack_size", &stack_size)?,
      None => state.skip_field("stack_size")?,
    }
    state.end()
  }
}

/// The team kind's own word for `timeout`, its first tier. Where a higher tier wrote one it is
/// refused by name: an options value has no form for the tiers.
fn first_tier<E: ser::Error>(option: &'static str, timeout: &Tiered<Limit>) -> Result<Limit, E> {
  let effective = timeout.effective();
  match effective.tier() {
    Tier::Default => Ok(effective.value()),
    tier @ (Tier::Declaration | Tier::Document | Tier::Live) => {
      Err(E::custom(HigherTier { option, tier }))
    }
  }
}

/// A timeout whose word in force was written by a tier above the team kind's default.
struct HigherTier {
  option: &'static str,
  tier: Tier,
}

impl fmt::Display for HigherTier {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(
      f,
      "`{}` has a word of {}: an options value is written with the team kind's default alone",
      self.option, self.tier
    )
  }
}

/// `width`, `stall_timeout` and `build_timeout` are required. Every other option may be left out,
/// and then takes its default; a label left out is the empty label. The two timeouts are read as
/// their first tier, the team kind's default.
impl<'de> Deserialize<'de> for TeamOptions {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_struct("TeamOptions", TEAM_FIELDS, TeamVisitor)
  }
}

/// Reads a team's map, and builds the options through `TeamOptions::new` and each `with_…`.
struct TeamVisitor;

impl<'de> Visitor<'de> for TeamVisitor {
  type Value = TeamOptions;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a team's options: `width`, `stall_timeout` and `build_timeout`, and any others")
  }

  fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<TeamOptions, A::Error> {
    let mut label: Option<Utf8Bytes> = None;
    let mut width: Option<Width> = None;
    let mut stall_timeout: Option<Limit> = None;
    let mut build_timeout: Option<Limit> = None;
    let mut restart_limit: Option<u32> = None;
    let mut backoff: Option<Friendly> = None;
    let mut max_backoff: Option<Friendly> = None;
    let mut stall_notice: Option<Limit> = None;
    let mut sample_period: Option<Friendly> = None;
    let mut quarantine: Option<usize> = None;
    let mut stack_size: Option<NonZeroUsize> = None;
    while let Some(field) = map.next_key::<TeamField>()? {
      match field {
        TeamField::Label => read_optional(&mut map, &mut label, "label")?,
        TeamField::Width => read_required(&mut map, &mut width, "width")?,
        TeamField::StallTimeout => read_required(&mut map, &mut stall_timeout, "stall_timeout")?,
        TeamField::BuildTimeout => read_required(&mut map, &mut build_timeout, "build_timeout")?,
        TeamField::RestartLimit => read_optional(&mut map, &mut restart_limit, "restart_limit")?,
        TeamField::Backoff => read_optional(&mut map, &mut backoff, "backoff")?,
        TeamField::MaxBackoff => read_optional(&mut map, &mut max_backoff, "max_backoff")?,
        TeamField::StallNotice => read_optional(&mut map, &mut stall_notice, "stall_notice")?,
        TeamField::SamplePeriod => read_optional(&mut map, &mut sample_period, "sample_period")?,
        TeamField::Quarantine => read_optional(&mut map, &mut quarantine, "quarantine")?,
        TeamField::StackSize => read_optional(&mut map, &mut stack_size, "stack_size")?,
      }
    }
    let width = width.ok_or_else(|| de::Error::missing_field("width"))?;
    let stall_timeout = stall_timeout.ok_or_else(|| de::Error::missing_field("stall_timeout"))?;
    let build_timeout = build_timeout.ok_or_else(|| de::Error::missing_field("build_timeout"))?;
    let label = label.unwrap_or_default();
    let mut options = TeamOptions::new(label, width, stall_timeout, build_timeout);
    if let Some(limit) = restart_limit {
      options = options.with_restart_limit(limit);
    }
    if let Some(Friendly(backoff)) = backoff {
      options = options.with_backoff(backoff);
    }
    if let Some(Friendly(max_backoff)) = max_backoff {
      options = options.with_max_backoff(max_backoff);
    }
    if let Some(notice) = stall_notice {
      options = options.with_stall_notice(duration_of(notice));
    }
    if let Some(Friendly(period)) = sample_period {
      options = options.with_sample_period(period);
    }
    if let Some(quarantine) = quarantine {
      options = options.with_quarantine(quarantine);
    }
    if let Some(stack_size) = stack_size {
      options = options.with_stack_size(Some(stack_size));
    }
    Ok(options)
  }
}

/// A field of a team's map.
enum TeamField {
  Label,
  Width,
  StallTimeout,
  BuildTimeout,
  RestartLimit,
  Backoff,
  MaxBackoff,
  StallNotice,
  SamplePeriod,
  Quarantine,
  StackSize,
}

impl<'de> Deserialize<'de> for TeamField {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    deserializer.deserialize_identifier(TeamFieldVisitor)
  }
}

struct TeamFieldVisitor;

impl Visitor<'_> for TeamFieldVisitor {
  type Value = TeamField;

  fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a field of a team's options")
  }

  fn visit_str<E: de::Error>(self, name: &str) -> Result<TeamField, E> {
    match name {
      "label" => Ok(TeamField::Label),
      "width" => Ok(TeamField::Width),
      "stall_timeout" => Ok(TeamField::StallTimeout),
      "build_timeout" => Ok(TeamField::BuildTimeout),
      "restart_limit" => Ok(TeamField::RestartLimit),
      "backoff" => Ok(TeamField::Backoff),
      "max_backoff" => Ok(TeamField::MaxBackoff),
      "stall_notice" => Ok(TeamField::StallNotice),
      "sample_period" => Ok(TeamField::SamplePeriod),
      "quarantine" => Ok(TeamField::Quarantine),
      "stack_size" => Ok(TeamField::StackSize),
      _ => Err(E::unknown_field(name, TEAM_FIELDS)),
    }
  }
}

// Not under Miri: these tests reach no `unsafe`, which the crate forbids, and the JSON reader's
// own error path trips Miri's symbolic alignment check on some targets, which Miri itself calls a
// possible false positive.
#[cfg(all(test, not(miri)))]
mod tests;
