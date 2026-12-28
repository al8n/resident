use fairlane::{LaneOptions, Malformed, PerLane};
use proptest::prelude::*;

use super::*;
use crate::{keyed, pipelined, pooled};

const fn cap(n: usize) -> NonZeroUsize {
  match NonZeroUsize::new(n) {
    Some(n) => n,
    None => panic!("zero"),
  }
}

const fn after(secs: u64) -> Limit {
  Limit::After(Duration::from_secs(secs))
}

/// The team the laws start from: two members, and the team kind's stall timeout of 30 s and build
/// timeout of 3 m.
fn team() -> TeamOptions {
  TeamOptions::new("decode", Width::Fixed(cap(2)), after(30), after(180))
}

fn machine() -> Machine {
  Machine::with_cores(cap(8))
}

/// Each lane holds `capacity` items.
fn lanes<L: fairlane::Lane>(capacity: usize) -> fairlane::Options<L> {
  fairlane::Options::from_fn(|_| LaneOptions::new(cap(capacity)))
}

/// Each lane's streams hold `depth` items.
fn depths<L: fairlane::Lane>(depth: usize) -> PerLane<NonZeroUsize, L> {
  PerLane::from_fn(|_| cap(depth))
}

/// A vocabulary of `N` lanes, written by hand. It is never serialized, so one name serves every
/// lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Wide<const N: usize>(u16);

/// A vocabulary of no lane, written by hand: no derived one can be empty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Nothing {}

impl fairlane::Lane for Nothing {
  type N = typenum::U0;

  fn index(self) -> usize {
    match self {}
  }

  fn from_index(_: usize) -> Option<Self> {
    None
  }

  fn as_str(self) -> &'static str {
    match self {}
  }
}

/// One lane, written by hand and safe, that breaks `Lane`'s contract: `from_index(0)` answers a
/// lane whose own index is 1, past the count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Askew;

impl fairlane::Lane for Askew {
  type N = typenum::U1;

  fn index(self) -> usize {
    1
  }

  fn from_index(index: usize) -> Option<Self> {
    (index == 0).then_some(Self)
  }

  fn as_str(self) -> &'static str {
    "askew"
  }
}

macro_rules! wide {
  ($n:literal, $size:ty) => {
    impl fairlane::Lane for Wide<$n> {
      type N = $size;

      fn index(self) -> usize {
        self.0.into()
      }

      fn from_index(index: usize) -> Option<Self> {
        u16::try_from(index).ok().filter(|_| index < $n).map(Self)
      }

      fn as_str(self) -> &'static str {
        "wide"
      }
    }
  };
}

wide!(254, typenum::U254);
wide!(255, typenum::U255);
wide!(256, typenum::U256);
wide!(257, typenum::U257);

fn limits() -> impl Strategy<Value = Limit> {
  prop_oneof![
    Just(Limit::Unlimited),
    (any::<u64>(), 0..1_000_000_000_u32)
      .prop_map(|(secs, nanos)| Limit::After(Duration::new(secs, nanos))),
  ]
}

fn overrides() -> impl Strategy<Value = Override> {
  prop_oneof![Just(Override::Declaration), Just(Override::Document)]
}

/// A lower tier written after a higher one does not decide. The document wrote first, and
/// the declaration after it: the document's word is in force.
#[test]
fn o1_a_declaration_written_after_the_document_does_not_decide() {
  let options = team()
    .with_stall_timeout(Override::Document, after(60))
    .with_stall_timeout(Override::Declaration, after(120));
  let timeout = options.stall_timeout();
  assert_eq!(
    timeout.effective(),
    Effective {
      value: after(60),
      tier: Tier::Document,
    }
  );
  assert_eq!(timeout.written(Tier::Declaration), Some(after(120)));
  assert_eq!(timeout.written(Tier::Default), Some(after(30)));
}

/// A tier written twice keeps its later word.
#[test]
fn o1_a_tier_written_twice_keeps_its_later_word() {
  let options = team()
    .with_build_timeout(Override::Declaration, after(120))
    .with_build_timeout(Override::Declaration, after(90));
  assert_eq!(
    options.build_timeout().effective(),
    Effective {
      value: after(90),
      tier: Tier::Declaration,
    }
  );
}

proptest! {
  /// Over every set of tiers that write, in every order of writing, the highest tier that
  /// wrote a word decides, and its tier is that tier. A tier written twice keeps its later word.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn o1_the_highest_tier_that_wrote_decides(
    default in limits(),
    writes in proptest::collection::vec((overrides(), limits()), 0..8),
  ) {
    let mut options = TeamOptions::new("decode", Width::Fixed(cap(1)), default, default);
    let (mut declaration, mut document) = (None, None);
    for &(tier, limit) in &writes {
      options = options.with_stall_timeout(tier, limit).with_build_timeout(tier, limit);
      match tier {
        Override::Declaration => declaration = Some(limit),
        Override::Document => document = Some(limit),
      }
    }
    let expected = match (document, declaration) {
      (Some(value), _) => Effective { value, tier: Tier::Document },
      (None, Some(value)) => Effective { value, tier: Tier::Declaration },
      (None, None) => Effective { value: default, tier: Tier::Default },
    };
    for timeout in [options.stall_timeout(), options.build_timeout()] {
      prop_assert_eq!(timeout.effective(), expected);
      prop_assert_eq!(timeout.written(Tier::Default), Some(default));
      prop_assert_eq!(timeout.written(Tier::Declaration), declaration);
      prop_assert_eq!(timeout.written(Tier::Document), document);
      prop_assert_eq!(timeout.written(Tier::Live), None);
    }
  }

  /// The effective limit is `Unlimited` exactly where the deciding tier wrote it, and a tier
  /// that wrote nothing reads nothing.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn o2_unlimited_only_where_the_deciding_tier_wrote_it(
    default in limits(),
    writes in proptest::collection::vec((overrides(), limits()), 0..8),
  ) {
    let mut options = TeamOptions::new("decode", Width::Fixed(cap(1)), default, default);
    for &(tier, limit) in &writes {
      options = options.with_stall_timeout(tier, limit);
    }
    let last = |wanted: Override| writes.iter().rev().find(|&&(tier, _)| tier == wanted);
    let deciding = last(Override::Document)
      .or_else(|| last(Override::Declaration))
      .map_or(default, |&(_, limit)| limit);
    let timeout = options.stall_timeout();
    prop_assert_eq!(
      timeout.effective().value() == Limit::Unlimited,
      deciding == Limit::Unlimited
    );
    for tier in [Override::Declaration, Override::Document] {
      prop_assert_eq!(timeout.written(Tier::from(tier)).is_some(), last(tier).is_some());
    }
    prop_assert_eq!(timeout.written(Tier::Live), None);
  }

  /// The text: no text but `unlimited` reads as `Unlimited`.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn o2_only_the_word_unlimited_reads_as_unlimited(text in any::<String>()) {
    prop_assert_eq!(
      text.parse::<Limit>() == Ok(Limit::Unlimited),
      text == "unlimited"
    );
  }

  /// The round trip: for every limit, parsing what `Display` wrote gives it back.
  #[test]
  #[cfg_attr(miri, ignore)]
  fn limit_text_round_trips(limit in limits()) {
    prop_assert_eq!(limit.to_string().parse::<Limit>(), Ok(limit));
  }
}

/// A default of 30 s, a declaration of 120 s, and a silent document. The document wrote
/// nothing, and reads nothing: the declaration's word is in force, and the team is watched.
#[test]
fn o2_a_silent_document_leaves_the_declaration_in_force() {
  let options = team().with_stall_timeout(Override::Declaration, after(120));
  let timeout = options.stall_timeout();
  assert_eq!(timeout.written(Tier::Document), None);
  assert_eq!(timeout.written(Tier::Live), None);
  assert_eq!(
    timeout.effective(),
    Effective {
      value: after(120),
      tier: Tier::Declaration,
    }
  );
}

/// No constructor yields `Unlimited` unasked.
#[test]
fn o2_no_constructor_yields_unlimited() {
  let options = team();
  for timeout in [options.stall_timeout(), options.build_timeout()] {
    assert_ne!(timeout.effective().value(), Limit::Unlimited);
    assert_eq!(timeout.effective().tier(), Tier::Default);
    for tier in [Tier::Declaration, Tier::Document, Tier::Live] {
      assert_eq!(timeout.written(tier), None);
    }
  }
  assert_eq!(
    Tiered::new(after(30)).effective(),
    Effective {
      value: after(30),
      tier: Tier::Default,
    }
  );
}

/// `unlimited` is read by name.
#[test]
fn o2_unlimited_is_read_by_name() {
  assert_eq!("unlimited".parse::<Limit>(), Ok(Limit::Unlimited));
}

/// The word `none` is refused by name, and never reads as no limit.
#[test]
fn o2_none_is_refused_by_name() {
  let parsed = "none".parse::<Limit>();
  assert_eq!(parsed, Err(ParseLimitError::word_none()));
  assert_eq!(
    parsed.map_err(|refused| refused.to_string()),
    Err("`none` is not a limit: write `unlimited`".to_owned())
  );
}

/// An empty text is refused by name.
#[test]
fn o2_an_empty_text_is_refused_by_name() {
  assert_eq!("".parse::<Limit>(), Err(ParseLimitError::empty()));
}

/// The word `null` is refused by name.
#[test]
fn o2_null_is_refused_by_name() {
  assert_eq!("null".parse::<Limit>(), Err(ParseLimitError::word_null()));
}

/// Each refusal has a message of its own.
#[test]
fn o2_each_refusal_has_its_own_message() {
  let messages =
    ["none", "", "null"].map(|text| text.parse::<Limit>().map_err(|refused| refused.to_string()));
  assert_eq!(
    messages,
    [
      Err("`none` is not a limit: write `unlimited`".to_owned()),
      Err("an empty text is not a limit: write `unlimited`, or a duration".to_owned()),
      Err("`null` is not a limit: write `unlimited`, or a duration".to_owned()),
    ]
  );
}

/// Words are matched exactly, and nothing is trimmed: any other text is read as a duration, and
/// refused as one, with `jiff`'s own message.
#[test]
fn o2_words_are_matched_exactly() {
  for text in [
    "None",
    "NULL",
    "Unlimited",
    " unlimited",
    "unlimited ",
    "forever",
  ] {
    let reason = SpanParser::new()
      .parse_unsigned_duration(text)
      .expect_err(text);
    assert_eq!(
      text.parse::<Limit>().map_err(|refused| refused.to_string()),
      Err(format!("neither `unlimited` nor a duration: {reason}")),
      "{text:?}"
    );
  }
}

/// Behind `serde`, a unit is refused with the `null` refusal.
#[cfg(feature = "serde")]
#[test]
fn o2_serde_refuses_a_unit_by_name() {
  use serde::{
    Deserialize,
    de::{
      IntoDeserializer,
      value::{Error, UnitDeserializer},
    },
  };

  let unit: UnitDeserializer<Error> = ().into_deserializer();
  assert_eq!(
    Limit::deserialize(unit).map_err(|refused| refused.to_string()),
    Err("`null` is not a limit: write `unlimited`, or a duration".to_owned())
  );
}

/// Behind `serde`, a `None` is refused with the `null` refusal.
#[cfg(feature = "serde")]
#[test]
fn o2_serde_refuses_none_by_name() {
  use serde::Deserialize;

  assert_eq!(
    Limit::deserialize(NoneDeserializer).map_err(|refused| refused.to_string()),
    Err("`null` is not a limit: write `unlimited`, or a duration".to_owned())
  );
}

/// Behind `serde`, a limit is read from its one string, as `FromStr` reads it.
#[cfg(feature = "serde")]
#[test]
fn a_limit_is_read_from_its_one_string() {
  use serde::{
    Deserialize,
    de::{
      IntoDeserializer,
      value::{Error, StrDeserializer},
    },
  };

  let read = |text: &str| {
    let string: StrDeserializer<'_, Error> = text.into_deserializer();
    Limit::deserialize(string).map_err(|refused| refused.to_string())
  };
  assert_eq!(read("unlimited"), Ok(Limit::Unlimited));
  assert_eq!(read("1h 30m"), Ok(after(5400)));
  assert_eq!(
    read("none"),
    Err("`none` is not a limit: write `unlimited`".to_owned())
  );
}

/// A deserializer that holds a `None`: it answers every request with `visit_none`.
#[cfg(feature = "serde")]
struct NoneDeserializer;

#[cfg(feature = "serde")]
impl<'de> serde::Deserializer<'de> for NoneDeserializer {
  type Error = serde::de::value::Error;

  fn deserialize_any<V: serde::de::Visitor<'de>>(
    self,
    visitor: V,
  ) -> Result<V::Value, Self::Error> {
    visitor.visit_none()
  }

  serde::forward_to_deserialize_any! {
    bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string bytes byte_buf option
    unit unit_struct newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
  }
}

/// The round trip, below a second: a limit of 1500 ms reads back as 1500 ms.
#[test]
fn limit_text_keeps_the_units_below_a_second() {
  let limit = Limit::After(Duration::from_millis(1500));
  assert_eq!(limit.to_string(), "1s 500ms");
  assert_eq!(limit.to_string().parse::<Limit>(), Ok(limit));
}

/// A limit's text is `jiff`'s friendly format, both ways.
#[test]
fn limit_text_is_jiffs_friendly_format() {
  for (limit, text) in [
    (after(30), "30s"),
    (after(120), "2m"),
    (after(5400), "1h 30m"),
    (Limit::After(Duration::from_millis(500)), "500ms"),
    (Limit::After(Duration::ZERO), "0s"),
    (Limit::Unlimited, "unlimited"),
  ] {
    assert_eq!(limit.to_string(), text);
    assert_eq!(text.parse::<Limit>(), Ok(limit));
  }
  assert_eq!("5min".parse::<Limit>(), Ok(after(300)));
}

/// A tier is named in words, and a value in force names the tier it came from.
#[test]
fn an_effective_limit_names_its_tier() {
  assert_eq!(
    [Tier::Default, Tier::Declaration, Tier::Document, Tier::Live].map(|tier| tier.to_string()),
    [
      "the team kind's default",
      "the declaration",
      "the deployment document",
      "a live change",
    ]
  );
  let options = team().with_stall_timeout(Override::Document, Limit::Unlimited);
  assert_eq!(
    options.stall_timeout().effective().to_string(),
    "unlimited (from the deployment document)"
  );
  assert_eq!(
    options.build_timeout().effective().to_string(),
    "3m (from the team kind's default)"
  );
}

/// Each kind's `Resolved` answers the same two `Effective`s as its options, where the default,
/// the declaration and the document decide in turn.
#[test]
fn o5_resolve_keeps_the_tiers() {
  let teams = [
    (team(), Tier::Default),
    (
      team()
        .with_stall_timeout(Override::Declaration, after(120))
        .with_build_timeout(Override::Declaration, after(60)),
      Tier::Declaration,
    ),
    (
      team()
        .with_stall_timeout(Override::Declaration, after(120))
        .with_stall_timeout(Override::Document, Limit::Unlimited)
        .with_build_timeout(Override::Document, after(240)),
      Tier::Document,
    ),
  ];
  for (options, tier) in teams {
    let stall = options.stall_timeout().effective();
    let build = options.build_timeout().effective();
    assert_eq!((stall.tier(), build.tier()), (tier, tier));

    let pooled = pooled::Options::new(options.clone(), lanes::<Priority>(64))
      .resolve(&machine())
      .expect("pooled");
    assert_eq!(
      (pooled.stall_timeout(), pooled.build_timeout()),
      (stall, build)
    );

    let keyed = keyed::Options::new(options.clone(), depths::<Priority>(8))
      .resolve(&machine())
      .expect("keyed");
    assert_eq!(
      (keyed.stall_timeout(), keyed.build_timeout()),
      (stall, build)
    );

    let pipelined = pipelined::Options::new(options, depths::<Priority>(8))
      .resolve(&machine())
      .expect("pipelined");
    assert_eq!(
      (pipelined.stall_timeout(), pipelined.build_timeout()),
      (stall, build)
    );
  }
}

/// `resolve` reads the machine once: a fixed width is its number, and a share of the cores is
/// rounded down, to at least one, and to at most its most.
#[test]
fn a_width_is_read_at_resolve() {
  let share = Share::new(cap(2)).at_most(cap(4));
  for (cores, width) in [(1, 1), (3, 1), (4, 2), (8, 4), (16, 4)] {
    assert_eq!(
      Width::Cores(share).resolve(&Machine::with_cores(cap(cores))),
      Ok(cap(width))
    );
  }
  assert_eq!(
    Width::Cores(Share::new(cap(2))).resolve(&Machine::with_cores(cap(16))),
    Ok(cap(8))
  );
  assert_eq!(
    Width::Fixed(cap(5)).resolve(&Machine::with_cores(cap(1))),
    Ok(cap(5))
  );
  let team = TeamOptions::new("decode", Width::Cores(share), after(30), after(180));
  let resolved = pooled::Options::new(team, lanes::<Priority>(64))
    .resolve(&Machine::with_cores(cap(16)))
    .expect("resolves");
  assert_eq!(resolved.width(), cap(4));
}

/// The options' plain defaults, and what each `with_` writes.
#[test]
fn team_options_have_their_defaults() {
  let options = team();
  assert_eq!(options.label().as_str(), "decode");
  assert_eq!(options.width(), Width::Fixed(cap(2)));
  assert_eq!(options.restart_limit(), DEFAULT_RESTART_LIMIT);
  assert_eq!(options.backoff(), DEFAULT_BACKOFF);
  assert_eq!(options.max_backoff(), DEFAULT_MAX_BACKOFF);
  assert_eq!(options.stall_notice(), Some(DEFAULT_STALL_NOTICE));
  assert_eq!(options.sample_period(), DEFAULT_SAMPLE_PERIOD);
  assert_eq!(options.quarantine(), DEFAULT_QUARANTINE);
  assert_eq!(options.stack_size(), None);

  let options = options
    .with_restart_limit(2)
    .with_backoff(Duration::from_millis(10))
    .with_max_backoff(Duration::from_secs(5))
    .with_stall_notice(None)
    .with_sample_period(Duration::ZERO)
    .with_quarantine(8)
    .with_stack_size(Some(cap(1 << 20)));
  assert_eq!(options.restart_limit(), 2);
  assert_eq!(options.backoff(), Duration::from_millis(10));
  assert_eq!(options.max_backoff(), Duration::from_secs(5));
  assert_eq!(options.stall_notice(), None);
  assert_eq!(options.sample_period(), Duration::ZERO);
  assert_eq!(options.quarantine(), 8);
  assert_eq!(options.stack_size(), Some(cap(1 << 20)));
}

/// The policy's numbers are `fairlane`'s own defaults, and `None` takes a rule off a lane.
#[test]
fn the_policy_numbers_are_fairlanes_defaults() {
  let pooled = pooled::Options::new(team(), lanes::<Priority>(64))
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None);
  assert_eq!(
    pooled.pass_limit(Priority::Interactive),
    Some(fairlane::DEFAULT_PASS_LIMIT)
  );
  assert_eq!(pooled.pass_limit(Priority::Batch), None);
  assert_eq!(
    pooled.max_wait(Priority::Batch),
    Some(fairlane::DEFAULT_MAX_WAIT)
  );
  assert_eq!(pooled.max_wait(Priority::Interactive), None);
  assert_eq!(pooled.batch(Priority::Batch), DEFAULT_BATCH);

  let pipelined = pipelined::Options::new(team(), depths::<Priority>(8))
    .with_pass_limit(Priority::Batch, None)
    .with_max_streams(Some(cap(16)))
    .with_released_scopes(0);
  assert_eq!(pipelined.pass_limit(Priority::Batch), None);
  assert_eq!(
    pipelined.max_wait(Priority::Batch),
    Some(fairlane::DEFAULT_MAX_WAIT)
  );
  assert_eq!(pipelined.max_streams(), Some(cap(16)));
  assert_eq!(pipelined.released_scopes(), 0);
  let keyed = keyed::Options::new(team(), depths::<Priority>(8));
  assert_eq!(keyed.max_streams(), None);
  assert_eq!(keyed.released_scopes(), DEFAULT_RELEASED_SCOPES);
}

/// A pipelined team's window, where none was written, is the width, read at `resolve`.
#[test]
fn a_pipelined_window_is_the_width_where_none_was_written() {
  let options = pipelined::Options::new(team(), depths::<Priority>(8));
  assert_eq!(options.window(), None);
  assert_eq!(
    options.resolve(&machine()).expect("resolves").window(),
    cap(2)
  );
  let options = options.with_window(Some(cap(5)));
  assert_eq!(
    options.resolve(&machine()).expect("resolves").window(),
    cap(5)
  );
}

/// A ceiling never written is the lane's cap, and a cap at its ceiling resolves.
#[test]
fn a_ceiling_never_written_is_the_cap() {
  let options =
    pooled::Options::new(team(), lanes::<Priority>(64)).with_batch(Priority::Batch, cap(8));
  assert_eq!(options.batch_ceiling(Priority::Batch), cap(8));
  assert_eq!(options.batch_ceiling(Priority::Interactive), DEFAULT_BATCH);
  let resolved = options
    .with_batch_ceiling(Priority::Batch, cap(8))
    .resolve(&machine())
    .expect("resolves");
  assert_eq!(resolved.batch(Priority::Batch), cap(8));
  assert_eq!(resolved.batch_ceiling(Priority::Batch), cap(8));
}

/// `resolve`: a lane's batch cap above its written ceiling is refused, naming that lane.
#[test]
fn resolve_refuses_a_batch_cap_above_its_ceiling() {
  let options = pooled::Options::new(team(), lanes::<Priority>(64))
    .with_batch(Priority::Batch, cap(8))
    .with_batch_ceiling(Priority::Batch, cap(4));
  let refused = options.resolve(&machine()).err();
  assert_eq!(
    refused,
    Some(ResolveError::AboveCeiling(AboveCeiling {
      lane: 1,
      cap: cap(8),
      ceiling: cap(4),
    }))
  );
  assert_eq!(
    refused.map(|refused| refused.to_string()),
    Some("lane 1's batch cap of 8 is above its ceiling of 4".to_owned())
  );
}

/// `resolve`: in a pooled team, the caller's lane 1, express behind lane 0, is refused under the
/// caller's own index, and not under its band's.
#[test]
fn resolve_names_the_callers_own_lane_in_a_pooled_team() {
  let express = lanes::<Priority>(64).with_lane(
    Priority::Batch,
    LaneOptions::new(cap(64)).with_express(true),
  );
  assert_eq!(
    pooled::Options::new(team(), express)
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::ExpressBehind(1)))
  );
}

/// `resolve`: two members times a ceiling whose double is past `usize::MAX` overflows, and is
/// refused as `SuspectsTooLarge`.
#[test]
fn resolve_refuses_a_suspects_lane_whose_size_overflows() {
  let options = pooled::Options::new(team(), lanes::<Priority>(64))
    .with_batch_ceiling(Priority::Batch, cap(usize::MAX / 2 + 2));
  assert_eq!(
    options.resolve(&machine()).err(),
    Some(ResolveError::SuspectsTooLarge)
  );
}

/// `resolve`: a suspects lane that `fairlane` cannot hold as a ring is refused as
/// `SuspectsTooLarge` too, and not as a refusal of one of the caller's lanes.
#[test]
fn resolve_refuses_a_suspects_lane_no_ring_can_hold() {
  let team = TeamOptions::new("decode", Width::Fixed(cap(1)), after(30), after(180));
  let options = pooled::Options::new(team, lanes::<Priority>(64))
    .with_batch_ceiling(Priority::Batch, cap(usize::MAX / 2));
  assert_eq!(
    options.resolve(&machine()).err(),
    Some(ResolveError::SuspectsTooLarge)
  );
}

/// `resolve`: a pooled team takes at most 254 lanes, since its channel puts two bands in front of
/// them. A hand-written vocabulary of 255 is refused.
#[test]
fn resolve_refuses_255_lanes_in_a_pooled_team() {
  assert_eq!(
    pooled::Options::new(team(), lanes::<Wide<255>>(1))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::TooManyLanes))
  );
}

/// `resolve`: a pooled team of 254 lanes resolves.
#[test]
fn resolve_takes_254_lanes_in_a_pooled_team() {
  assert!(
    pooled::Options::new(team(), lanes::<Wide<254>>(1))
      .resolve(&machine())
      .is_ok()
  );
}

/// `resolve`: a keyed or a pipelined team takes at most 256 lanes. A hand-written vocabulary of
/// 257 is refused, as a derived one would be.
#[test]
fn resolve_refuses_257_lanes_in_a_keyed_team() {
  assert_eq!(
    keyed::Options::new(team(), depths::<Wide<257>>(1))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::TooManyLanes))
  );
  assert_eq!(
    pipelined::Options::new(team(), depths::<Wide<257>>(1))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::TooManyLanes))
  );
}

/// `resolve`: a keyed team of 256 lanes resolves.
#[test]
fn resolve_takes_256_lanes_in_a_keyed_team() {
  assert!(
    keyed::Options::new(team(), depths::<Wide<256>>(1))
      .resolve(&machine())
      .is_ok()
  );
}

/// `resolve`: in a keyed team, lane 1's depth of `NonZeroUsize::MAX`, which no ring can hold, is
/// refused under lane 1's own index.
#[test]
fn resolve_names_the_lane_whose_depth_no_ring_can_hold() {
  let depth = PerLane::from_fn(|lane| match lane {
    Priority::Interactive => cap(8),
    Priority::Batch => NonZeroUsize::MAX,
  });
  assert_eq!(
    keyed::Options::new(team(), depth).resolve(&machine()).err(),
    Some(ResolveError::Lanes(Malformed::Capacity(1)))
  );
}

/// The refusal of too many lanes says what each kind of team takes.
#[test]
fn too_many_lanes_says_what_each_team_takes() {
  assert_eq!(
    ResolveError::Lanes(Malformed::TooManyLanes).to_string(),
    "the lane vocabulary has more lanes than a team takes: a pooled team takes at most 254, and \
     a keyed or a pipelined team 256"
  );
}

/// `resolve`: a vocabulary of no lane is refused by every kind of team, a pooled one too, whose two
/// bands would otherwise make a channel of it.
#[test]
fn resolve_refuses_a_vocabulary_of_no_lane() {
  let lanes = fairlane::Options::<Nothing>::from_fn(|lane| match lane {});
  assert_eq!(
    pooled::Options::new(team(), lanes)
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::NoLanes))
  );
  let depth = || PerLane::<NonZeroUsize, Nothing>::from_fn(|lane| match lane {});
  assert_eq!(
    keyed::Options::new(team(), depth())
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::NoLanes))
  );
  assert_eq!(
    pipelined::Options::new(team(), depth())
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::NoLanes))
  );
}

/// `resolve`: a vocabulary whose index does not round-trip is refused by every kind of team, as
/// `fairlane` refuses it, before any table is read at a lane's index: with no panic.
#[test]
fn resolve_refuses_an_index_that_does_not_round_trip() {
  assert_eq!(
    pooled::Options::new(team(), lanes::<Askew>(64))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::Indices(0)))
  );
  assert_eq!(
    keyed::Options::new(team(), depths::<Askew>(8))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::Indices(0)))
  );
  assert_eq!(
    pipelined::Options::new(team(), depths::<Askew>(8))
      .resolve(&machine())
      .err(),
    Some(ResolveError::Lanes(Malformed::Indices(0)))
  );
}

/// The most members a team can number: its last member's index is `u32::MAX`.
#[cfg(target_pointer_width = "64")]
const MOST_MEMBERS: usize = 1 << 32;

/// `resolve`: a width whose last member's index cannot be a `u32` is refused by name. A keyed
/// team, whose probes do not grow with the width, shows it, and the most members a team can
/// number resolve.
#[cfg(target_pointer_width = "64")]
#[test]
fn resolve_refuses_a_width_past_the_last_member_index() {
  let wide = |width: usize| {
    let team = TeamOptions::new("decode", Width::Fixed(cap(width)), after(30), after(180));
    keyed::Options::new(team, depths::<Priority>(1)).resolve(&machine())
  };
  assert_eq!(
    wide(MOST_MEMBERS + 1).err(),
    Some(ResolveError::WidthTooLarge)
  );
  assert_eq!(
    wide(MOST_MEMBERS).map(|resolved| resolved.width()),
    Ok(cap(MOST_MEMBERS))
  );
  assert_eq!(
    ResolveError::WidthTooLarge.to_string(),
    "the width is more members than a team can number: at most 4294967296"
  );
}

/// `resolve`: every kind of team refuses such a width, in either form, before it probes anything.
#[cfg(target_pointer_width = "64")]
#[test]
fn every_kind_refuses_a_width_past_the_last_member_index() {
  let fixed = TeamOptions::new(
    "decode",
    Width::Fixed(cap(MOST_MEMBERS + 1)),
    after(30),
    after(180),
  );
  let cores = TeamOptions::new(
    "decode",
    Width::Cores(Share::new(cap(1))),
    after(30),
    after(180),
  );
  let many = Machine::with_cores(cap(MOST_MEMBERS + 1));
  for (team, host) in [(fixed, machine()), (cores, many)] {
    assert_eq!(
      pooled::Options::new(team.clone(), lanes::<Priority>(64))
        .resolve(&host)
        .err(),
      Some(ResolveError::WidthTooLarge)
    );
    assert_eq!(
      keyed::Options::new(team.clone(), depths::<Priority>(8))
        .resolve(&host)
        .err(),
      Some(ResolveError::WidthTooLarge)
    );
    assert_eq!(
      pipelined::Options::new(team, depths::<Priority>(8))
        .resolve(&host)
        .err(),
      Some(ResolveError::WidthTooLarge)
    );
  }
}

/// `resolve` refuses, in every kind of team, a sample period that no team's clock can keep: zero,
/// and one of more nanoseconds than a `u64` counts. One nanosecond, and exactly `u64::MAX` of them,
/// resolve.
#[test]
fn resolve_refuses_a_sample_period_no_clock_can_keep() {
  let resolve = |period: Duration| {
    let team = team().with_sample_period(period);
    [
      pooled::Options::new(team.clone(), lanes::<Priority>(64))
        .resolve(&machine())
        .err(),
      keyed::Options::new(team.clone(), depths::<Priority>(8))
        .resolve(&machine())
        .err(),
      pipelined::Options::new(team, depths::<Priority>(8))
        .resolve(&machine())
        .err(),
    ]
  };
  let longest = Duration::from_nanos(u64::MAX);
  for refused in resolve(Duration::ZERO) {
    assert_eq!(refused, Some(ResolveError::SamplePeriodZero));
  }
  for refused in resolve(longest + Duration::from_nanos(1)) {
    assert_eq!(refused, Some(ResolveError::SamplePeriodTooLong));
  }
  for period in [longest, Duration::from_nanos(1)] {
    assert_eq!(resolve(period), [None, None, None], "{period:?}");
  }
  assert_eq!(
    ResolveError::SamplePeriodZero.to_string(),
    "the sample period is zero: the supervisor would sample with no rest"
  );
  assert_eq!(
    ResolveError::SamplePeriodTooLong.to_string(),
    "the sample period is longer than a team's clock counts: at most 18446744073709551615 ns, \
     about 584 years"
  );
}

/// `resolve`: every kind of team refuses a width past the last member's index before it reads the
/// sample period.
#[cfg(target_pointer_width = "64")]
#[test]
fn resolve_refuses_the_width_before_the_sample_period() {
  let team = TeamOptions::new(
    "decode",
    Width::Fixed(cap(MOST_MEMBERS + 1)),
    after(30),
    after(180),
  )
  .with_sample_period(Duration::ZERO);
  assert_eq!(
    pooled::Options::new(team.clone(), lanes::<Priority>(64))
      .resolve(&machine())
      .err(),
    Some(ResolveError::WidthTooLarge)
  );
  assert_eq!(
    keyed::Options::new(team.clone(), depths::<Priority>(8))
      .resolve(&machine())
      .err(),
    Some(ResolveError::WidthTooLarge)
  );
  assert_eq!(
    pipelined::Options::new(team, depths::<Priority>(8))
      .resolve(&machine())
      .err(),
    Some(ResolveError::WidthTooLarge)
  );
}

/// An `AboveCeiling` exists only for a cap above its ceiling: its constructor checks it.
#[test]
fn above_ceiling_exists_only_for_a_cap_above_its_ceiling() {
  assert_eq!(
    AboveCeiling::new(1, cap(8), cap(4)),
    Some(AboveCeiling {
      lane: 1,
      cap: cap(8),
      ceiling: cap(4),
    })
  );
  assert_eq!(AboveCeiling::new(1, cap(4), cap(4)), None);
  assert_eq!(AboveCeiling::new(1, cap(2), cap(4)), None);
}
