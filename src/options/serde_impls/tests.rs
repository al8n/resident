use core::{fmt::Debug, num::NonZeroU32};

use fairlane::{LaneOptions, Malformed};
use serde::de::DeserializeOwned;

use super::*;
use crate::{Machine, Override, Priority, ResolveError, keyed, pipelined, pooled};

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

/// Each lane of `capacity`.
fn each_lane(capacity: usize) -> fairlane::Options<Priority> {
  fairlane::Options::from_fn(|_| LaneOptions::new(cap(capacity)))
}

/// Each lane's streams of `depth` items.
fn depths(depth: usize) -> PerLane<NonZeroUsize, Priority> {
  PerLane::from_fn(|_| cap(depth))
}

/// One lane, written by hand and safe, that breaks `Lane`'s contract: `from_index(0)` answers a
/// lane whose own index is 1, past the count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Askew;

impl Lane for Askew {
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

/// `team()`, as `serde_json` writes it.
const TEAM: &str = r#"{"label":"decode","width":{"fixed":2},"stall_timeout":"30s","build_timeout":"3m","restart_limit":5,"backoff":"1s","max_backoff":"1m","stall_notice":"30s","sample_period":"1s","quarantine":1024}"#;

/// What `pooled::Options::new(team(), each_lane(64))` writes after its team.
const POOLED: &str = r#""lanes":{"interactive":{"capacity":64},"batch":{"capacity":64}},"batch":{"interactive":1,"batch":1},"pass_limit":{"interactive":8,"batch":8},"max_wait":{"interactive":"2s","batch":"2s"}"#;

/// What `keyed::Options::new(team(), depths(8))` writes after its team, and a pipelined team of
/// no window too.
const KEYED: &str = r#""depth":{"interactive":8,"batch":8},"max_streams":"unlimited","released_scopes":1024,"pass_limit":{"interactive":8,"batch":8},"max_wait":{"interactive":"2s","batch":"2s"}"#;

/// A team's document with its three required fields alone.
const SMALL_TEAM: &str = r#"{"width":{"fixed":2},"stall_timeout":"30s","build_timeout":"3m"}"#;

/// The lanes of a pooled team's document: each of capacity 64.
const LANES: &str = r#"{"interactive":{"capacity":64},"batch":{"capacity":64}}"#;

/// The depths of a keyed team's document: each of 8 items.
const DEPTH: &str = r#"{"interactive":8,"batch":8}"#;

/// What a refusal of a timeout that a higher tier wrote ends with.
const DEFAULT_ALONE: &str = "an options value is written with the team kind's default alone";

/// A team's document with its three required fields, and `more` after them.
fn team_with(more: &str) -> String {
  format!(r#"{{"width":{{"fixed":2}},"stall_timeout":"30s","build_timeout":"3m",{more}}}"#)
}

/// A pooled team's document of the team `team`, with `LANES`.
fn pooled_of(team: &str) -> String {
  format!("{{\"team\":{team},\"lanes\":{LANES}}}")
}

/// A kind's document of `SMALL_TEAM`, and `rest` after it.
fn kind_doc(rest: &str) -> String {
  format!("{{\"team\":{SMALL_TEAM}{rest}}}")
}

/// A pooled team's document of `SMALL_TEAM` and `LANES`, and `more` after them.
fn pooled_with(more: &str) -> String {
  format!("{{\"team\":{SMALL_TEAM},\"lanes\":{LANES},{more}}}")
}

/// A keyed team's document of the team `team`, with `DEPTH`.
fn keyed_of(team: &str) -> String {
  format!("{{\"team\":{team},\"depth\":{DEPTH}}}")
}

/// A keyed team's document of `SMALL_TEAM` and `DEPTH`, and `more` after them.
fn keyed_with(more: &str) -> String {
  format!("{{\"team\":{SMALL_TEAM},\"depth\":{DEPTH},{more}}}")
}

/// What `serde_json` reads from `text`, which it must take.
fn json<T: DeserializeOwned>(text: &str) -> T {
  serde_json::from_str(text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
}

/// What `toml` reads from `text`, which it must take.
fn from_toml<T: DeserializeOwned>(text: &str) -> T {
  toml::from_str(text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
}

/// What `serde_saphyr` reads from `text`, which it must take.
fn from_yaml<T: DeserializeOwned>(text: &str) -> T {
  serde_saphyr::from_str(text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
}

/// The message `serde_json` refuses `text` with.
fn json_refusal<T: DeserializeOwned + Debug>(text: &str) -> String {
  serde_json::from_str::<T>(text).expect_err(text).to_string()
}

/// The message `serde_json` refuses to write `value` with.
fn json_write_refusal<T: Serialize>(value: &T) -> String {
  serde_json::to_string(value)
    .expect_err("refused")
    .to_string()
}

/// The message `toml` refuses `text` with.
fn toml_refusal<T: DeserializeOwned + Debug>(text: &str) -> String {
  toml::from_str::<T>(text).expect_err(text).to_string()
}

/// The message `serde_saphyr` refuses `text` with.
fn yaml_refusal<T: DeserializeOwned + Debug>(text: &str) -> String {
  serde_saphyr::from_str::<T>(text)
    .expect_err(text)
    .to_string()
}

/// Asserts that `text` holds `words`: a format adds a position of its own to a refusal's message.
#[track_caller]
fn assert_holds(text: &str, words: &str) {
  assert!(text.contains(words), "{text:?} does not hold {words:?}");
}

/// A format a document is written in.
trait Format {
  /// `value`, written in this format, and read back.
  fn round_trip<T: Serialize + DeserializeOwned>(&self, value: &T) -> T;
}

/// JSON, through `serde_json`.
struct Json;

impl Format for Json {
  fn round_trip<T: Serialize + DeserializeOwned>(&self, value: &T) -> T {
    let text = serde_json::to_string(value).expect("written");
    serde_json::from_str(&text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
  }
}

/// TOML, through `toml`.
struct Toml;

impl Format for Toml {
  fn round_trip<T: Serialize + DeserializeOwned>(&self, value: &T) -> T {
    let text = toml::to_string(value).expect("written");
    toml::from_str(&text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
  }
}

/// YAML, through `serde_saphyr`.
struct Yaml;

impl Format for Yaml {
  fn round_trip<T: Serialize + DeserializeOwned>(&self, value: &T) -> T {
    let text = serde_saphyr::to_string(value).expect("written");
    serde_saphyr::from_str(&text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
  }
}

/// Labels a YAML reader could take for something else: the empty label, a `null`, a boolean, a
/// number, and a text that holds a key and a comment.
const LABELS: [&str; 7] = ["caption", "", "null", "~", "yes", "123", "a: b # c"];

/// A team with every option off its default, named `label`.
fn odd_team(label: &str) -> TeamOptions {
  TeamOptions::new(
    label,
    Width::Cores(Share::new(cap(2)).at_most(cap(4))),
    Limit::After(Duration::from_millis(1500)),
    Limit::Unlimited,
  )
  .with_restart_limit(2)
  .with_backoff(Duration::from_millis(250))
  .with_max_backoff(Duration::from_secs(5400))
  .with_stall_notice(None)
  .with_sample_period(Duration::from_millis(750))
  .with_quarantine(8)
  .with_stack_size(Some(cap(1 << 20)))
}

/// A label goes out as a string and comes back equal: a short one, one of 200 bytes, and one that
/// is not ASCII. A number in its place is refused.
#[test]
fn a_label_reads_and_writes_as_a_text() {
  let long = "l".repeat(200);
  for label in ["decode", long.as_str(), "d\u{e9}codage \u{2713}"] {
    let written = serde_json::to_value(odd_team(label)).expect("a team's options are written");
    assert_eq!(written["label"], label);
    let read: TeamOptions = json(&written.to_string());
    assert_eq!(read.label(), label);
    assert_eq!(read, odd_team(label));
  }
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""label":3"#)),
    "invalid type: integer `3`, expected a string",
  );
}

/// A pooled team with every number off its default: lane `interactive` express, a ceiling on
/// `batch` alone, and no pass limit on one lane and no longest wait on the other.
fn odd_pooled() -> pooled::Options<Priority> {
  let lanes = fairlane::Options::<Priority>::from_fn(|lane| match lane {
    Priority::Interactive => LaneOptions::new(cap(64)).with_express(true),
    Priority::Batch => LaneOptions::new(cap(1024)),
  });
  pooled::Options::new(odd_team("caption"), lanes)
    .with_batch(Priority::Interactive, cap(2))
    .with_batch(Priority::Batch, cap(32))
    .with_batch_ceiling(Priority::Batch, cap(64))
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, NonZeroU32::new(3))
    .with_max_wait(Priority::Interactive, Some(Duration::from_millis(500)))
    .with_max_wait(Priority::Batch, None)
}

/// The depths of a keyed team with every number off its default.
fn odd_depths() -> PerLane<NonZeroUsize, Priority> {
  PerLane::from_fn(|lane| match lane {
    Priority::Interactive => cap(4),
    Priority::Batch => cap(16),
  })
}

/// A keyed team with every number off its default.
fn odd_keyed() -> keyed::Options<Priority> {
  keyed::Options::new(odd_team("caption"), odd_depths())
    .with_max_streams(Some(cap(100)))
    .with_released_scopes(7)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, NonZeroU32::new(3))
    .with_max_wait(Priority::Interactive, Some(Duration::from_millis(500)))
    .with_max_wait(Priority::Batch, None)
}

/// A pipelined team with every number off its default: the keyed team's, and a window of 3.
fn odd_pipelined() -> pipelined::Options<Priority> {
  pipelined::Options::new(odd_team("caption"), odd_depths())
    .with_max_streams(Some(cap(100)))
    .with_released_scopes(7)
    .with_pass_limit(Priority::Interactive, None)
    .with_pass_limit(Priority::Batch, NonZeroU32::new(3))
    .with_max_wait(Priority::Interactive, Some(Duration::from_millis(500)))
    .with_max_wait(Priority::Batch, None)
    .with_window(Some(cap(3)))
}

/// Every value of the round trip, written in `format` and read back, is the value it was.
fn survives(format: &impl Format) {
  for label in LABELS {
    let odd = odd_team(label);
    assert_eq!(format.round_trip(&odd), odd, "{label:?}");
  }
  let plain = team();
  assert_eq!(format.round_trip(&plain), plain);
  let odd = odd_pooled();
  assert_eq!(format.round_trip(&odd), odd);
  let plain = pooled::Options::new(team(), each_lane(64));
  assert_eq!(format.round_trip(&plain), plain);
  let odd = odd_keyed();
  assert_eq!(format.round_trip(&odd), odd);
  let plain = keyed::Options::new(team(), depths(8));
  assert_eq!(format.round_trip(&plain), plain);
  let odd = odd_pipelined();
  assert_eq!(format.round_trip(&odd), odd);
  let plain = pipelined::Options::new(team(), depths(8));
  assert_eq!(format.round_trip(&plain), plain);
}

/// A document without a width is refused by name, alone and inside a kind's document.
#[test]
fn a_missing_width_is_refused_by_name() {
  let words = "missing field `width`";
  let no_width = r#"{"stall_timeout":"30s","build_timeout":"3m"}"#;
  assert_holds(&json_refusal::<TeamOptions>(no_width), words);
  assert_holds(
    &toml_refusal::<TeamOptions>("stall_timeout = \"30s\"\nbuild_timeout = \"3m\"\n"),
    words,
  );
  assert_holds(
    &json_refusal::<pooled::Options<Priority>>(&pooled_of(no_width)),
    words,
  );
  assert_holds(
    &json_refusal::<keyed::Options<Priority>>(&keyed_of(no_width)),
    words,
  );
}

/// A document without either timeout is refused by name: no absence reads as `unlimited`.
#[test]
fn a_missing_timeout_is_refused_by_name() {
  assert_holds(
    &json_refusal::<TeamOptions>(r#"{"width":{"fixed":2},"build_timeout":"3m"}"#),
    "missing field `stall_timeout`",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(r#"{"width":{"fixed":2},"stall_timeout":"30s"}"#),
    "missing field `build_timeout`",
  );
  assert_holds(
    &toml_refusal::<TeamOptions>("width = { fixed = 2 }\nbuild_timeout = \"3m\"\n"),
    "missing field `stall_timeout`",
  );
  assert_holds(
    &toml_refusal::<TeamOptions>("width = { fixed = 2 }\nstall_timeout = \"30s\"\n"),
    "missing field `build_timeout`",
  );
}

/// A document without the lanes or the depths, or without a lane, or a lane's capacity, is
/// refused by name.
#[test]
fn a_missing_capacity_or_depth_is_refused_by_name() {
  type Pooled = pooled::Options<Priority>;
  type Keyed = keyed::Options<Priority>;
  type Pipelined = pipelined::Options<Priority>;
  assert_holds(
    &json_refusal::<Pooled>(&kind_doc("")),
    "missing field `lanes`",
  );
  assert_holds(
    &json_refusal::<Pooled>(&kind_doc(r#","lanes":{"interactive":{"capacity":64}}"#)),
    "missing field `batch`",
  );
  assert_holds(
    &json_refusal::<Pooled>(&kind_doc(
      r#","lanes":{"interactive":{"capacity":64},"batch":{}}"#,
    )),
    "missing field `capacity`",
  );
  let no_depth = kind_doc("");
  assert_holds(&json_refusal::<Keyed>(&no_depth), "missing field `depth`");
  assert_holds(
    &json_refusal::<Pipelined>(&no_depth),
    "missing field `depth`",
  );
  let no_batch = kind_doc(r#","depth":{"interactive":8}"#);
  assert_holds(&json_refusal::<Keyed>(&no_batch), "missing field `batch`");
  assert_holds(
    &json_refusal::<Pipelined>(&no_batch),
    "missing field `batch`",
  );
}

/// An unknown field is refused by name, and so is an unknown lane, in `fairlane`'s own words.
#[test]
fn an_unknown_field_is_refused_by_name() {
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""stall_limit":"30s""#)),
    "unknown field `stall_limit`",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""qos":"high""#)),
    "unknown field `qos`",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(
      r#"{"width":{"fixd":2},"stall_timeout":"30s","build_timeout":"3m"}"#,
    ),
    "unknown field `fixd`",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(
      r#"{"width":{"cores":{"per":2,"most":4}},"stall_timeout":"30s","build_timeout":"3m"}"#,
    ),
    "unknown field `most`",
  );
  assert_holds(
    &json_refusal::<pipelined::Options<Priority>>(&keyed_with(r#""windows":3"#)),
    "unknown field `windows`",
  );
  assert_holds(
    &json_refusal::<keyed::Options<Priority>>(&keyed_with(r#""window":3"#)),
    "unknown field `window`",
  );
  assert_holds(
    &json_refusal::<pooled::Options<Priority>>(&pooled_with(r#""batch":{"bulk":4}"#)),
    "unknown lane `bulk`, expected one of `interactive`, `batch`",
  );
}

/// A `null` is refused by the option's name: it reads as no default, and as no limit.
#[test]
fn a_null_is_refused_by_name() {
  assert_holds(
    &json_refusal::<TeamOptions>(
      r#"{"width":{"fixed":2},"stall_timeout":null,"build_timeout":"3m"}"#,
    ),
    "`stall_timeout` is `null`, which is no value: write one",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""stall_notice":null"#)),
    "`stall_notice` is `null`, which is no value: write one, or leave it out",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""label":null"#)),
    "`label` is `null`, which is no value: write one, or leave it out",
  );
  assert_holds(
    &json_refusal::<keyed::Options<Priority>>(&keyed_with(r#""max_streams":null"#)),
    "`max_streams` is `null`, which is no value: write one, or leave it out",
  );
  assert_holds(
    &json_refusal::<keyed::Options<Priority>>(&keyed_with(r#""released_scopes":null"#)),
    "`released_scopes` is `null`, which is no value: write one, or leave it out",
  );
  assert_holds(
    &json_refusal::<pooled::Options<Priority>>(&pooled_with(r#""pass_limit":{"batch":null}"#)),
    "lane `batch` of `pass_limit` is `null`, which is no value: write one, or leave it out",
  );
  assert_holds(
    &json_refusal::<TeamOptions>(r#"{"width":null,"stall_timeout":"30s","build_timeout":"3m"}"#),
    "`width` is `null`, which is no value: write one",
  );
}

/// A lane's `express` that is `null` is refused by name too: it reads as no lane left as it is.
#[test]
fn an_express_of_null_is_refused() {
  let refusal = json_refusal::<pooled::Options<Priority>>(&format!(
    "{{\"team\":{SMALL_TEAM},\"lanes\":{{\"interactive\":{{\"capacity\":4,\"express\":null}},\"batch\":{{\"capacity\":4}}}}}}"
  ));
  assert_holds(&refusal, "express");
}

/// In YAML, `null`, `~` and a value left empty are each a `null`, and each is refused by name.
#[test]
fn a_null_in_yaml_is_refused_by_name() {
  for stall_timeout in ["stall_timeout: null", "stall_timeout: ~", "stall_timeout:"] {
    let text = format!("width:\n  fixed: 2\n{stall_timeout}\nbuild_timeout: 3m\n");
    assert_holds(
      &yaml_refusal::<TeamOptions>(&text),
      "`stall_timeout` is `null`, which is no value: write one",
    );
  }
  assert_holds(
    &yaml_refusal::<TeamOptions>(
      "width:\n  fixed: 2\nstall_timeout: 30s\nbuild_timeout: 3m\nstall_notice: ~\n",
    ),
    "`stall_notice` is `null`, which is no value: write one, or leave it out",
  );
}

/// The round trip through JSON gives every value back.
#[test]
fn the_options_survive_a_round_trip_through_json() {
  survives(&Json);
}

/// The round trip through TOML gives every value back.
#[test]
fn the_options_survive_a_round_trip_through_toml() {
  survives(&Toml);
}

/// The round trip through YAML gives every value back, the labels it could take for something
/// else among them.
#[test]
fn the_options_survive_a_round_trip_through_yaml() {
  survives(&Yaml);
}

/// "No limit" is written as the word `unlimited`, and read back as no limit. `none`, zero and any
/// other word are refused.
#[test]
fn unlimited_is_written_and_read_by_name() {
  let text = serde_json::to_string(&team().with_stall_notice(None)).expect("written");
  assert_holds(&text, r#""stall_notice":"unlimited""#);
  assert_eq!(json::<TeamOptions>(&text).stall_notice(), None);

  let options = pooled::Options::new(team(), each_lane(64))
    .with_pass_limit(Priority::Batch, None)
    .with_max_wait(Priority::Interactive, None);
  let text = serde_json::to_string(&options).expect("written");
  assert_holds(
    &text,
    r#""pass_limit":{"interactive":8,"batch":"unlimited"}"#,
  );
  assert_holds(
    &text,
    r#""max_wait":{"interactive":"unlimited","batch":"2s"}"#,
  );
  let read: pooled::Options<Priority> = json(&text);
  assert_eq!(read.pass_limit(Priority::Batch), None);
  assert_eq!(read.max_wait(Priority::Interactive), None);

  let text = serde_json::to_string(&keyed::Options::new(team(), depths(8))).expect("written");
  assert_holds(&text, r#""max_streams":"unlimited""#);
  assert_eq!(json::<keyed::Options<Priority>>(&text).max_streams(), None);

  let share = Width::Cores(Share::new(cap(2)));
  let text = serde_json::to_string(&TeamOptions::new("decode", share, after(30), after(180)))
    .expect("written");
  assert_holds(&text, r#""at_most":"unlimited""#);
  assert_eq!(json::<TeamOptions>(&text).width(), share);

  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""stall_notice":"none""#)),
    "`none` is not a limit: write `unlimited`",
  );
  for limit in [r#""none""#, "0"] {
    let text = pooled_with(&format!("\"pass_limit\":{{\"batch\":{limit}}}"));
    assert_holds(
      &json_refusal::<pooled::Options<Priority>>(&text),
      "expected `unlimited`, or a number above zero",
    );
  }
}

/// A document is read as the team kind's default, the first tier, and a value in which a higher
/// tier wrote a timeout is not written: it is refused by name, alone and inside a kind's value.
#[test]
fn a_written_options_value_holds_the_team_kinds_default_alone() {
  let read: TeamOptions = json(TEAM);
  for (timeout, word) in [
    (read.stall_timeout(), after(30)),
    (read.build_timeout(), after(180)),
  ] {
    assert_eq!(timeout.written(Tier::Default), Some(word));
    for tier in [Tier::Declaration, Tier::Document, Tier::Live] {
      assert_eq!(timeout.written(tier), None);
    }
    assert_eq!(timeout.effective().tier(), Tier::Default);
  }
  let document = team().with_stall_timeout(Override::Document, Limit::Unlimited);
  let refusal = format!("`stall_timeout` has a word of the deployment document: {DEFAULT_ALONE}");
  assert_holds(&json_write_refusal(&document), &refusal);
  let declaration = team().with_build_timeout(Override::Declaration, after(60));
  assert_holds(
    &json_write_refusal(&declaration),
    &format!("`build_timeout` has a word of the declaration: {DEFAULT_ALONE}"),
  );
  let options = pooled::Options::new(document, each_lane(64));
  assert_holds(&json_write_refusal(&options), &refusal);
}

/// A duration is read in `jiff`'s friendly format alone: ISO 8601 is refused with `jiff`'s own
/// reason, as a limit refuses it.
#[test]
fn every_duration_is_read_in_the_friendly_format_alone() {
  let reason = SpanParser::new()
    .parse_unsigned_duration("PT30S")
    .expect_err("PT30S");
  assert_holds(
    &json_refusal::<TeamOptions>(&team_with(r#""backoff":"PT30S""#)),
    &format!("not a duration: {reason}"),
  );
  let read: TeamOptions = json(&team_with(r#""backoff":"1h 30m""#));
  assert_eq!(read.backoff(), Duration::from_secs(5400));
  let read: TeamOptions = json(&team_with(r#""backoff":"5min""#));
  assert_eq!(read.backoff(), Duration::from_secs(300));
  assert_holds(
    &json_refusal::<TeamOptions>(
      r#"{"width":{"fixed":2},"stall_timeout":"PT30S","build_timeout":"3m"}"#,
    ),
    &format!("neither `unlimited` nor a duration: {reason}"),
  );
  let reason = SpanParser::new()
    .parse_unsigned_duration("PT2S")
    .expect_err("PT2S");
  assert_holds(
    &json_refusal::<pooled::Options<Priority>>(&pooled_with(r#""max_wait":{"batch":"PT2S"}"#)),
    &format!("neither `unlimited` nor a duration: {reason}"),
  );
}

/// A lane table may name any of its lanes, and a lane it leaves out keeps its default. A lane
/// named twice is refused.
#[test]
fn a_lane_table_names_any_of_its_lanes() {
  let read: pooled::Options<Priority> = json(&pooled_with(r#""batch":{"batch":32}"#));
  assert_eq!(read.batch(Priority::Interactive), cap(1));
  assert_eq!(read.batch(Priority::Batch), cap(32));
  let read: pooled::Options<Priority> = json(&pooled_with(r#""batch_ceiling":{"batch":64}"#));
  assert_eq!(
    read.batch_ceiling(Priority::Interactive),
    read.batch(Priority::Interactive)
  );
  assert_eq!(read.batch_ceiling(Priority::Batch), cap(64));
  let read: pooled::Options<Priority> =
    json(&pooled_with(r#""pass_limit":{"interactive":"unlimited"}"#));
  assert_eq!(read.pass_limit(Priority::Interactive), None);
  assert_eq!(
    read.pass_limit(Priority::Batch),
    Some(fairlane::DEFAULT_PASS_LIMIT)
  );
  assert_holds(
    &json_refusal::<pooled::Options<Priority>>(&pooled_with(r#""batch":{"batch":2,"batch":3}"#)),
    "duplicate lane `batch`",
  );
}

/// A width is a map of one entry, `fixed` or `cores`: a bare number, a map of no entry and a map
/// of two are refused.
#[test]
fn a_width_is_a_map_of_one_entry() {
  let expected = "expected a width: a map of one entry, `fixed` or `cores`";
  let with_width =
    |width: &str| format!(r#"{{"width":{width},"stall_timeout":"30s","build_timeout":"3m"}}"#);
  assert_holds(
    &json_refusal::<TeamOptions>(&with_width("4")),
    &format!("invalid type: integer `4`, {expected}"),
  );
  assert_holds(
    &json_refusal::<TeamOptions>(&with_width("{}")),
    &format!("invalid length 0, {expected}"),
  );
  assert_holds(
    &json_refusal::<TeamOptions>(&with_width(r#"{"fixed":2,"cores":{"per":2}}"#)),
    &format!("invalid length 2, {expected}"),
  );
  let read: TeamOptions = json(&with_width(r#"{"cores":{"per":2}}"#));
  assert_eq!(read.width(), Width::Cores(Share::new(cap(2))));
}

/// A written document reads so, exactly, and reads back as the value it was written from.
#[test]
fn a_written_document_reads_so() {
  assert_eq!(serde_json::to_string(&team()).expect("written"), TEAM);
  assert_eq!(json::<TeamOptions>(TEAM), team());
  let options = pooled::Options::new(team(), each_lane(64));
  let text = format!("{{\"team\":{TEAM},{POOLED}}}");
  assert_eq!(serde_json::to_string(&options).expect("written"), text);
  assert_eq!(json::<pooled::Options<Priority>>(&text), options);
  let text = format!("{{\"team\":{TEAM},{KEYED}}}");
  let options = keyed::Options::new(team(), depths(8));
  assert_eq!(serde_json::to_string(&options).expect("written"), text);
  assert_eq!(json::<keyed::Options<Priority>>(&text), options);
  let options = pipelined::Options::new(team(), depths(8));
  assert_eq!(serde_json::to_string(&options).expect("written"), text);
  assert_eq!(json::<pipelined::Options<Priority>>(&text), options);
}

/// A document may leave the label out: it reads the empty label, and the rest as written.
#[test]
fn a_document_without_a_label_reads_the_empty_label() {
  let read: TeamOptions = json(SMALL_TEAM);
  assert_eq!(read.label().as_str(), "");
  assert_eq!(
    read,
    TeamOptions::new("", Width::Fixed(cap(2)), after(30), after(180))
  );
}

/// The TOML documents of the options' docs read into the values they name.
#[test]
fn a_toml_document_reads_as_written() {
  let every = r#"
label = "decode"
width = { fixed = 4 }
stall_timeout = "30s"
build_timeout = "3m"
restart_limit = 5
backoff = "1s"
max_backoff = "1m"
stall_notice = "30s"
sample_period = "1s"
quarantine = 1024
"#;
  let decode = TeamOptions::new("decode", Width::Fixed(cap(4)), after(30), after(180));
  assert_eq!(from_toml::<TeamOptions>(every), decode);

  let least = r#"
width = { cores = { per = 2, at_most = 4 } }
stall_timeout = "5m"
build_timeout = "unlimited"
"#;
  let share = Width::Cores(Share::new(cap(2)).at_most(cap(4)));
  assert_eq!(
    from_toml::<TeamOptions>(least),
    TeamOptions::new("", share, after(300), Limit::Unlimited)
  );

  let pooled_text = r#"
[team]
label = "decode"
width = { fixed = 4 }
stall_timeout = "30s"
build_timeout = "3m"

[lanes]
interactive = { capacity = 64 }
batch = { capacity = 1024 }

[batch]
batch = 32

[batch_ceiling]
batch = 64

[pass_limit]
interactive = "unlimited"
"#;
  let lanes = fairlane::Options::<Priority>::from_fn(|lane| match lane {
    Priority::Interactive => LaneOptions::new(cap(64)),
    Priority::Batch => LaneOptions::new(cap(1024)),
  });
  let expected = pooled::Options::new(decode, lanes)
    .with_batch(Priority::Batch, cap(32))
    .with_batch_ceiling(Priority::Batch, cap(64))
    .with_pass_limit(Priority::Interactive, None);
  assert_eq!(
    from_toml::<pooled::Options<Priority>>(pooled_text),
    expected
  );

  let pipelined_text = r#"
max_streams = 256
released_scopes = 0
window = 4

[team]
width = { cores = { per = 2, at_most = 4 } }
stall_timeout = "5m"
build_timeout = "2m"

[depth]
interactive = 8
batch = 64

[pass_limit]
batch = 8
"#;
  let team = TeamOptions::new("", share, after(300), after(120));
  let depth = PerLane::from_fn(|lane| match lane {
    Priority::Interactive => cap(8),
    Priority::Batch => cap(64),
  });
  let expected = pipelined::Options::new(team.clone(), depth.clone())
    .with_max_streams(Some(cap(256)))
    .with_released_scopes(0)
    .with_pass_limit(Priority::Batch, NonZeroU32::new(8))
    .with_window(Some(cap(4)));
  assert_eq!(
    from_toml::<pipelined::Options<Priority>>(pipelined_text),
    expected
  );
  let expected = keyed::Options::new(team, depth)
    .with_max_streams(Some(cap(256)))
    .with_released_scopes(0)
    .with_pass_limit(Priority::Batch, NonZeroU32::new(8));
  assert_eq!(
    from_toml::<keyed::Options<Priority>>(&pipelined_text.replace("window = 4\n", "")),
    expected
  );
}

/// A pooled team's document reads from YAML; its width is written as a map, with no tag, and a
/// width written as a tag is refused.
#[test]
fn a_yaml_document_reads_as_written() {
  let text = "\
team:
  label: decode
  width:
    fixed: 4
  stall_timeout: 30s
  build_timeout: 3m
lanes:
  interactive:
    capacity: 64
  batch:
    capacity: 1024
batch:
  batch: 32
pass_limit:
  interactive: unlimited
max_wait:
  batch: 1h 30m
";
  let lanes = fairlane::Options::<Priority>::from_fn(|lane| match lane {
    Priority::Interactive => LaneOptions::new(cap(64)),
    Priority::Batch => LaneOptions::new(cap(1024)),
  });
  let team = TeamOptions::new("decode", Width::Fixed(cap(4)), after(30), after(180));
  let expected = pooled::Options::new(team, lanes)
    .with_batch(Priority::Batch, cap(32))
    .with_pass_limit(Priority::Interactive, None)
    .with_max_wait(Priority::Batch, Some(Duration::from_secs(5400)));
  assert_eq!(from_yaml::<pooled::Options<Priority>>(text), expected);

  let written = serde_saphyr::to_string(&expected).expect("written");
  assert!(!written.contains('!'), "{written}");
  assert!(
    written.lines().any(|line| line.trim() == "width:"),
    "{written}"
  );
  assert!(
    written.lines().any(|line| line.trim() == "fixed: 4"),
    "{written}"
  );

  let tagged = text.replace("width:\n    fixed: 4", "width: !fixed 4");
  assert_ne!(tagged, text);
  assert!(
    serde_saphyr::from_str::<pooled::Options<Priority>>(&tagged).is_err(),
    "{tagged}"
  );
}

/// A field written twice is refused, in each format's own words.
#[test]
fn a_field_written_twice_is_refused_by_name() {
  assert_holds(
    &json_refusal::<TeamOptions>(
      r#"{"width":{"fixed":2},"width":{"fixed":3},"stall_timeout":"30s","build_timeout":"3m"}"#,
    ),
    "duplicate field `width`",
  );
  assert_holds(
    &toml_refusal::<TeamOptions>(
      "width = { fixed = 2 }\nwidth = { fixed = 3 }\nstall_timeout = \"30s\"\nbuild_timeout = \"3m\"\n",
    ),
    "duplicate key",
  );
  assert_holds(
    &yaml_refusal::<TeamOptions>(
      "width:\n  fixed: 2\nwidth:\n  fixed: 3\nstall_timeout: 30s\nbuild_timeout: 3m\n",
    ),
    "duplicate mapping key",
  );
}

/// In TOML, a key written below a table header is that table's: a keyed team's `max_streams`
/// written below `[depth]` is refused there as an unknown lane, and never read as the team's.
#[test]
fn a_toml_key_below_a_table_belongs_to_that_table() {
  let text = r#"
[team]
width = { fixed = 2 }
stall_timeout = "30s"
build_timeout = "3m"

[depth]
interactive = 8
batch = 8
max_streams = 256
"#;
  assert_holds(
    &toml_refusal::<keyed::Options<Priority>>(text),
    "unknown lane `max_streams`",
  );
}

/// A document is read as written, and `resolve` refuses what no team can be made from, as it does
/// for options built in code: a sample period of zero reads, and is refused there.
#[test]
fn a_document_reads_what_resolve_refuses() {
  let read: TeamOptions = json(&team_with(r#""sample_period":"0s""#));
  assert_eq!(read.sample_period(), Duration::ZERO);
  let machine = Machine::with_cores(cap(8));
  assert_eq!(
    pooled::Options::new(read.clone(), each_lane(64))
      .resolve(&machine)
      .err(),
    Some(ResolveError::SamplePeriodZero)
  );
  assert_eq!(
    keyed::Options::new(read, depths(8)).resolve(&machine).err(),
    Some(ResolveError::SamplePeriodZero)
  );
}

/// A vocabulary whose lane's own index disagrees with `from_index` reads a document that names
/// that lane in each lane table, with no panic: each value stands at the position whose lane bears
/// its name, and is written back from there. `resolve` then refuses the index by name, as it does
/// for options built in code.
#[test]
fn a_lane_whose_index_does_not_round_trip_is_read_and_resolve_refuses_it() {
  let machine = Machine::with_cores(cap(8));
  let refused = Some(ResolveError::Lanes(Malformed::Indices(0)));

  let read: pooled::Options<Askew> = json(&kind_doc(
    r#","lanes":{"askew":{"capacity":64}},"batch":{"askew":2},"batch_ceiling":{"askew":4},"pass_limit":{"askew":3},"max_wait":{"askew":"5s"}"#,
  ));
  let written = serde_json::to_value(&read).expect("written");
  assert_eq!(written["batch"], serde_json::json!({ "askew": 2 }));
  assert_eq!(written["batch_ceiling"], serde_json::json!({ "askew": 4 }));
  assert_eq!(written["pass_limit"], serde_json::json!({ "askew": 3 }));
  assert_eq!(written["max_wait"], serde_json::json!({ "askew": "5s" }));
  assert_eq!(read.resolve(&machine).err(), refused);

  let text = kind_doc(r#","depth":{"askew":8},"pass_limit":{"askew":3},"max_wait":{"askew":"5s"}"#);
  let read: keyed::Options<Askew> = json(&text);
  let written = serde_json::to_value(&read).expect("written");
  assert_eq!(written["pass_limit"], serde_json::json!({ "askew": 3 }));
  assert_eq!(written["max_wait"], serde_json::json!({ "askew": "5s" }));
  assert_eq!(read.resolve(&machine).err(), refused);
  let read: pipelined::Options<Askew> = json(&text);
  assert_eq!(read.resolve(&machine).err(), refused);
}

/// Two lanes, written by hand, each with its own name and its own index, that compare equal: an
/// `Eq` that `Lane`'s contract allows, and that `fairlane` does not refuse.
#[derive(Debug, Clone, Copy)]
enum Alike {
  First,
  Second,
}

impl PartialEq for Alike {
  fn eq(&self, _: &Self) -> bool {
    true
  }
}

impl Eq for Alike {}

impl Lane for Alike {
  type N = typenum::U2;

  fn index(self) -> usize {
    match self {
      Self::First => 0,
      Self::Second => 1,
    }
  }

  fn from_index(index: usize) -> Option<Self> {
    match index {
      0 => Some(Self::First),
      1 => Some(Self::Second),
      _ => None,
    }
  }

  fn as_str(self) -> &'static str {
    match self {
      Self::First => "first",
      Self::Second => "second",
    }
  }
}

/// Each value of a lane table stays at the position its name was matched at: two lanes that
/// compare equal read back each its own, and `resolve` takes them.
#[test]
fn two_lanes_that_compare_equal_read_back_each_its_own_value() {
  let read: pooled::Options<Alike> = json(&kind_doc(
    r#","lanes":{"first":{"capacity":64},"second":{"capacity":64}},"pass_limit":{"first":2,"second":7}"#,
  ));
  assert_eq!(read.pass_limit(Alike::First), NonZeroU32::new(2));
  assert_eq!(read.pass_limit(Alike::Second), NonZeroU32::new(7));
  assert!(read.resolve(&Machine::with_cores(cap(8))).is_ok());

  let read: keyed::Options<Alike> = json(&kind_doc(
    r#","depth":{"first":8,"second":8},"pass_limit":{"first":2,"second":7}"#,
  ));
  assert_eq!(read.pass_limit(Alike::First), NonZeroU32::new(2));
  assert_eq!(read.pass_limit(Alike::Second), NonZeroU32::new(7));
}
