use core::fmt::Debug;

use serde_core::de::DeserializeOwned;

use super::*;
use crate::Override;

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

/// `team()`, as `serde_json` writes it.
const TEAM: &str = r#"{"label":"decode","width":{"fixed":2},"stall_timeout":"30s","build_timeout":"3m","restart_limit":5,"backoff":"1s","max_backoff":"1m","stall_notice":"30s","sample_period":"1s","quarantine":1024}"#;

/// What a refusal of a timeout that a higher tier wrote ends with.
const DEFAULT_ALONE: &str = "an options value is written with the team kind's default alone";

/// A team's document with its three required fields, and `more` after them.
fn team_with(more: &str) -> String {
  format!(r#"{{"width":{{"fixed":2}},"stall_timeout":"30s","build_timeout":"3m",{more}}}"#)
}

/// What `serde_json` reads from `text`, which it must take.
fn json<T: DeserializeOwned>(text: &str) -> T {
  serde_json::from_str(text).unwrap_or_else(|refused| panic!("{refused}: {text}"))
}

/// The message `serde_json` refuses `text` with.
fn json_refusal<T: DeserializeOwned + Debug>(text: &str) -> String {
  serde_json::from_str::<T>(text).expect_err(text).to_string()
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

/// Asserts that `refusal` holds `words`: a format adds a position of its own to the message.
#[track_caller]
fn assert_holds(refusal: &str, words: &str) {
  assert!(
    refusal.contains(words),
    "{refusal:?} does not hold {words:?}"
  );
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

/// Every value of the round trip, written in `format` and read back, is the value it was.
fn survives(format: &impl Format) {
  for label in LABELS {
    let odd = odd_team(label);
    assert_eq!(format.round_trip(&odd), odd, "{label:?}");
  }
  let plain = team();
  assert_eq!(format.round_trip(&plain), plain);
}

/// A document without a width is refused by name.
#[test]
fn a_missing_width_is_refused_by_name() {
  let words = "missing field `width`";
  assert_holds(
    &json_refusal::<TeamOptions>(r#"{"stall_timeout":"30s","build_timeout":"3m"}"#),
    words,
  );
  assert_holds(
    &toml_refusal::<TeamOptions>("stall_timeout = \"30s\"\nbuild_timeout = \"3m\"\n"),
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
    &json_refusal::<TeamOptions>(r#"{"width":null,"stall_timeout":"30s","build_timeout":"3m"}"#),
    "`width` is `null`, which is no value: write one",
  );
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

/// A document is read as the team kind's default, the first tier, and a value in which a higher
/// tier wrote a timeout is not written: it is refused by name.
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
  assert_holds(
    &serde_json::to_string(&document)
      .expect_err("a document's word")
      .to_string(),
    &format!("`stall_timeout` has a word of the deployment document: {DEFAULT_ALONE}"),
  );
  let declaration = team().with_build_timeout(Override::Declaration, after(60));
  assert_holds(
    &serde_json::to_string(&declaration)
      .expect_err("a declaration's word")
      .to_string(),
    &format!("`build_timeout` has a word of the declaration: {DEFAULT_ALONE}"),
  );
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

/// A document may leave the label out: it reads the empty label, and the rest as written.
#[test]
fn a_document_without_a_label_reads_the_empty_label() {
  let read: TeamOptions =
    json(r#"{"width":{"fixed":2},"stall_timeout":"30s","build_timeout":"3m"}"#);
  assert_eq!(read.label().as_str(), "");
  assert_eq!(
    read,
    TeamOptions::new("", Width::Fixed(cap(2)), after(30), after(180))
  );
}
