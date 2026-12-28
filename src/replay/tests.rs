use core::panic::AssertUnwindSafe;
use std::panic::catch_unwind;

use proptest::prelude::*;

use super::*;
use crate::{Override, Parts, TeamOptions, Width};

const fn member(index: u32, generation: u64) -> Member {
  Member::new(MemberIndex::new(index), Generation::new(generation))
}

fn nz(n: usize) -> NonZeroUsize {
  NonZeroUsize::new(n).expect("test count must be non-zero")
}

/// Asserts that `input` survives conversion through [`Taped`] both directly and through JSON with
/// an identical `Debug` representation.
fn assert_input_round_trip(input: &Input) {
  let expected = format!("{input:?}");
  let taped = Taped::from(input);
  let direct = Input::from(taped.clone());
  assert_eq!(format!("{direct:?}"), expected);
  let json = serde_json::to_string(&taped).expect("taped input serializes to JSON");
  let back: Taped = serde_json::from_str(&json).expect("taped input deserializes from JSON");
  assert_eq!(format!("{:?}", Input::from(back)), expected);
}

/// Explicit table covering every variant of `Fact`, `Input`, `Timer`, `Change`, `LossKind`,
/// `TurnKind`, `Stage`, `Stopping`, `Activity`, `Unbuilt`, and `Limit`.
fn table_inputs() -> Vec<Input> {
  let m0 = member(0, 0);
  let m1 = member(1, 2);
  let text = Utf8Bytes::from("reason");
  let mut inputs = vec![
    Input::Fact(Fact::Built(m0)),
    Input::Fact(Fact::Unbuilt(m0, Ok(Unbuilt::Later(text.clone())))),
    Input::Fact(Fact::Unbuilt(m0, Ok(Unbuilt::Never(text.clone())))),
    Input::Fact(Fact::Unbuilt(m0, Err(text.clone()))),
    Input::Fact(Fact::Crashed(m0)),
    Input::Fact(Fact::Recovered {
      member: m0,
      stage: Stage::Work,
    }),
    Input::Fact(Fact::Recovered {
      member: m0,
      stage: Stage::Prepare,
    }),
    Input::Fact(Fact::Recovered {
      member: m0,
      stage: Stage::Advance,
    }),
    Input::Fact(Fact::Late(m0)),
    Input::Fact(Fact::Exited {
      member: m0,
      stopping: Stopping::Graceful,
    }),
    Input::Fact(Fact::Exited {
      member: m0,
      stopping: Stopping::Aborting,
    }),
    Input::Fact(Fact::Flushed(0)),
    Input::Fact(Fact::FlusherEnded(3)),
    Input::Unspawned {
      member: m1,
      reason: text.clone(),
    },
    Input::Sampled {
      members: vec![
        Sample {
          member: m0,
          heartbeat: Reading {
            activity: Activity::Idle,
            stage: None,
            call: false,
            door: false,
            count: 0,
          },
          run: Run {
            woken: false,
            in_poll: false,
            polls: 0,
          },
          parked: false,
          turns: 0,
          in_hand: 0,
        },
        Sample {
          member: m1,
          heartbeat: Reading {
            activity: Activity::Working,
            stage: Some(Stage::Work),
            call: true,
            door: false,
            count: 5,
          },
          run: Run {
            woken: true,
            in_poll: false,
            polls: 7,
          },
          parked: true,
          turns: 3,
          in_hand: 2,
        },
        Sample {
          member: member(2, 1),
          heartbeat: Reading {
            activity: Activity::Emitting,
            stage: Some(Stage::Prepare),
            call: true,
            door: true,
            count: 9,
          },
          run: Run {
            woken: false,
            in_poll: true,
            polls: 11,
          },
          parked: false,
          turns: 4,
          in_hand: 1,
        },
        Sample {
          member: member(3, 4),
          heartbeat: Reading {
            activity: Activity::Requesting,
            stage: Some(Stage::Advance),
            call: true,
            door: true,
            count: 13,
          },
          run: Run {
            woken: true,
            in_poll: true,
            polls: 15,
          },
          parked: true,
          turns: 6,
          in_hand: 3,
        },
      ],
      flusher: Some((
        2,
        Run {
          woken: true,
          in_poll: false,
          polls: 4,
        },
      )),
      downstream_faults: 2,
    },
    Input::Sampled {
      members: Vec::new(),
      flusher: None,
      downstream_faults: 0,
    },
    Input::Fenced(m1),
    Input::Fired(Timer::Rebuild(MemberIndex::new(0))),
    Input::Fired(Timer::Sample),
    Input::Fired(Timer::Deadline),
    Input::Fired(Timer::Grace),
    Input::Fired(Timer::BuildTimeout(m1)),
    Input::Stop {
      stopping: Stopping::Graceful,
      limit: None,
      grace: None,
    },
    Input::Stop {
      stopping: Stopping::Graceful,
      limit: Some(Duration::from_millis(250)),
      grace: None,
    },
    Input::Stop {
      stopping: Stopping::Graceful,
      limit: Some(Duration::from_millis(250)),
      grace: Some(Duration::from_secs(2)),
    },
    Input::Stop {
      stopping: Stopping::Aborting,
      limit: None,
      grace: None,
    },
    Input::Stop {
      stopping: Stopping::Aborting,
      limit: Some(Duration::from_secs(3)),
      grace: None,
    },
    Input::Changed(Change::RestartLimit(4)),
    Input::Changed(Change::Backoff(Duration::from_millis(500))),
    Input::Changed(Change::MaxBackoff(Duration::from_secs(30))),
    Input::Changed(Change::StallNotice(None)),
    Input::Changed(Change::StallNotice(Some(Duration::from_secs(5)))),
    Input::Changed(Change::StallTimeout(None)),
    Input::Changed(Change::StallTimeout(Some(Limit::Unlimited))),
    Input::Changed(Change::StallTimeout(Some(Limit::After(
      Duration::from_secs(10),
    )))),
    Input::Changed(Change::BuildTimeout(None)),
    Input::Changed(Change::BuildTimeout(Some(Limit::Unlimited))),
    Input::Changed(Change::BuildTimeout(Some(Limit::After(
      Duration::from_secs(20),
    )))),
  ];

  let loss_kinds = [
    LossKind::Panicked,
    LossKind::Declared,
    LossKind::Crashed,
    LossKind::Unbuilt,
    LossKind::Unspawned,
    LossKind::Stalled,
    LossKind::Starved,
    LossKind::BuildTimedOut,
  ];
  let turn_kinds = [
    TurnKind::Fresh,
    TurnKind::Suspect,
    TurnKind::Stream,
    TurnKind::Prepare,
    TurnKind::Advance,
  ];
  for (i, kind) in loss_kinds.into_iter().enumerate() {
    let turn = turn_kinds[i % turn_kinds.len()];
    inputs.push(Input::Fact(Fact::Lost {
      member: m0,
      kind,
      turn,
      left: i,
      blamed: i.is_multiple_of(2),
      explains: i.is_multiple_of(3).then_some(m1),
      reason: text.clone(),
    }));
  }
  inputs
}

/// Draws a supervisor [`Input`] in the same style as `supervisor::tests`.
fn drawn_input(draw: (u8, u32, u64, u64)) -> Input {
  let (kind, index, generation_number, number) = draw;
  let named = member(index, generation_number);
  let other = member(index ^ 1, number % 4);
  let text = Utf8Bytes::from("drawn");
  let limit = |n: u64| match n % 3 {
    0 => None,
    1 => Some(Limit::Unlimited),
    _ => Some(Limit::After(Duration::from_millis(n % 4_000))),
  };
  let stopping = if number.is_multiple_of(2) {
    Stopping::Graceful
  } else {
    Stopping::Aborting
  };
  match kind {
    0..=7 => Input::Fact(Fact::Built(named)),
    8 => Input::Fact(Fact::Unbuilt(named, Ok(Unbuilt::Later(text)))),
    9 => Input::Fact(Fact::Unbuilt(named, Ok(Unbuilt::Never(text)))),
    10 => Input::Fact(Fact::Unbuilt(named, Err(text))),
    11 => Input::Unspawned {
      member: named,
      reason: text,
    },
    12..=13 => Input::Fact(Fact::Lost {
      member: named,
      kind: if number.is_multiple_of(2) {
        LossKind::Panicked
      } else {
        LossKind::Declared
      },
      turn: [
        TurnKind::Fresh,
        TurnKind::Suspect,
        TurnKind::Stream,
        TurnKind::Prepare,
        TurnKind::Advance,
      ][(number % 5) as usize],
      left: (number % 4) as usize,
      blamed: number.is_multiple_of(3),
      explains: number.is_multiple_of(7).then_some(other),
      reason: text,
    }),
    14 => Input::Fact(Fact::Crashed(named)),
    15 => Input::Fact(Fact::Recovered {
      member: named,
      stage: [Stage::Work, Stage::Prepare, Stage::Advance][(number % 3) as usize],
    }),
    16 => Input::Fact(Fact::Late(named)),
    17 => Input::Fact(Fact::Exited {
      member: named,
      stopping,
    }),
    18 => Input::Fact(Fact::Flushed(number % 3)),
    19 => Input::Fact(Fact::FlusherEnded(number % 3)),
    20..=25 => Input::Sampled {
      members: vec![Sample {
        member: named,
        heartbeat: Reading {
          activity: [
            Activity::Idle,
            Activity::Working,
            Activity::Emitting,
            Activity::Requesting,
          ][(number % 4) as usize],
          stage: [
            None,
            Some(Stage::Work),
            Some(Stage::Prepare),
            Some(Stage::Advance),
          ][(number / 4 % 4) as usize],
          call: (number / 16).is_multiple_of(2),
          door: (number / 32).is_multiple_of(2),
          count: number % 64,
        },
        run: Run {
          woken: (number / 64).is_multiple_of(2),
          in_poll: (number / 128).is_multiple_of(2),
          polls: number / 256 % 8,
        },
        parked: (number / 512).is_multiple_of(2),
        turns: number / 1024 % 4,
        in_hand: (number / 2048 % 3) as usize,
      }],
      flusher: (!number.is_multiple_of(3)).then_some((
        number % 3,
        Run {
          woken: number.is_multiple_of(2),
          in_poll: (number / 2).is_multiple_of(2),
          polls: number / 4 % 3,
        },
      )),
      downstream_faults: u32::try_from(number % 5).unwrap_or(0),
    },
    26 => Input::Fenced(named),
    27..=29 => Input::Fired(match number % 5 {
      0 => Timer::Rebuild(named.index()),
      1 => Timer::Sample,
      2 => Timer::Deadline,
      3 => Timer::Grace,
      _ => Timer::BuildTimeout(named),
    }),
    30 => Input::Stop {
      stopping,
      limit: (!number.is_multiple_of(3)).then(|| Duration::from_millis(number % 5_000)),
      grace: number
        .is_multiple_of(4)
        .then(|| Duration::from_millis(number % 3_000)),
    },
    _ => Input::Changed(match number % 6 {
      0 => Change::RestartLimit(u32::try_from(number % 4).unwrap_or(0) + 1),
      1 => Change::Backoff(Duration::from_millis(number % 2_000)),
      2 => Change::MaxBackoff(Duration::from_millis(number % 9_000)),
      3 => Change::StallNotice(
        number
          .is_multiple_of(2)
          .then(|| Duration::from_millis(number % 3_000)),
      ),
      4 => Change::StallTimeout(limit(number / 6)),
      _ => Change::BuildTimeout(limit(number / 6)),
    }),
  }
}

proptest! {
  #[test]
  #[cfg_attr(miri, ignore)]
  fn every_input_reads_back_as_itself(
    draws in proptest::collection::vec(
      (0_u8..32, 0_u32..4, 0_u64..8, any::<u64>()),
      1..32,
    ),
  ) {
    for input in table_inputs().into_iter().chain(draws.into_iter().map(drawn_input)) {
      assert_input_round_trip(&input);
    }
  }
}

#[test]
fn a_tape_keeps_each_tier() {
  let options = TeamOptions::new(
    "tiered",
    Width::Fixed(nz(1)),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(60)),
  )
  .with_stall_timeout(Override::Declaration, Limit::After(Duration::from_secs(20)))
  .with_stall_timeout(Override::Document, Limit::After(Duration::from_secs(10)))
  .with_build_timeout(Override::Declaration, Limit::After(Duration::from_secs(45)));

  let (supervisor, _) =
    Supervisor::launch(&options, nz(1), MemberKind::Thread, Moment::from_nanos(0));
  let tape = Tape::new();
  tape.launched(Launch::of(supervisor.taped()));
  tape.heard(
    Moment::from_nanos(1_000_000_000),
    &Input::Fact(Fact::Built(member(0, 0))),
  );
  tape.heard(
    Moment::from_nanos(2_000_000_000),
    &Input::Changed(Change::StallTimeout(Some(Limit::After(
      Duration::from_secs(5),
    )))),
  );
  tape.heard(
    Moment::from_nanos(3_000_000_000),
    &Input::Changed(Change::StallTimeout(None)),
  );

  let json = serde_json::to_string(&tape).expect("tape serializes to JSON");
  let round_tripped: Tape = serde_json::from_str(&json).expect("tape deserializes from JSON");

  for replay in [tape.replay(), round_tripped.replay()] {
    let watched: Vec<_> = replay
      .events()
      .iter()
      .filter_map(|event| match event {
        Event::Watched(watch) => Some(watch),
        _ => None,
      })
      .collect();
    assert_eq!(watched.len(), 3);
    assert_eq!(
      watched[0].stall_timeout().value(),
      Limit::After(Duration::from_secs(10))
    );
    assert_eq!(watched[0].stall_timeout().tier(), Tier::Document);
    assert_eq!(
      watched[0].build_timeout().value(),
      Limit::After(Duration::from_secs(45))
    );
    assert_eq!(watched[0].build_timeout().tier(), Tier::Declaration);
    assert_eq!(
      watched[1].stall_timeout().value(),
      Limit::After(Duration::from_secs(5))
    );
    assert_eq!(watched[1].stall_timeout().tier(), Tier::Live);
    assert_eq!(
      watched[2].stall_timeout().value(),
      Limit::After(Duration::from_secs(10))
    );
    assert_eq!(watched[2].stall_timeout().tier(), Tier::Document);
  }
}

#[test]
#[cfg_attr(
  miri,
  ignore = "a refused text's position is found by memchr's aligned loads, a false alarm of Miri's \
            symbolic alignment check"
)]
fn another_version_is_refused() {
  let map_v2 = serde_json::from_str::<Tape>(
    r#"{"version": 2, "launch": "not-a-launch", "inputs": "not-inputs"}"#,
  )
  .expect_err("version 2 map must be refused before reading other keys");
  assert!(
    map_v2
      .to_string()
      .contains("this tape has version 2, and this build of `resident` reads version 1"),
    "unexpected version 2 map error: {map_v2}"
  );

  let seq_v2 = serde_json::from_str::<Tape>(r#"[2, "not-a-launch", "not-inputs"]"#)
    .expect_err("version 2 sequence must be refused before reading other elements");
  assert!(
    seq_v2
      .to_string()
      .contains("this tape has version 2, and this build of `resident` reads version 1"),
    "unexpected version 2 sequence error: {seq_v2}"
  );

  let wrong_first = serde_json::from_str::<Tape>(r#"{"launch": null, "version": 1, "inputs": []}"#)
    .expect_err("map not beginning with version must be refused");
  assert!(
    wrong_first
      .to_string()
      .contains("a tape's document begins with its version"),
    "unexpected wrong-first-key error: {wrong_first}"
  );

  let unknown_first =
    serde_json::from_str::<Tape>(r#"{"other": 1, "version": 1, "launch": null, "inputs": []}"#)
      .expect_err("map beginning with unknown key must be refused");
  assert!(
    unknown_first
      .to_string()
      .contains("a tape's document begins with its version"),
    "unexpected unknown-first-key error: {unknown_first}"
  );

  let zero_width = serde_json::from_str::<Tape>(
    r#"{
      "version": 1,
      "launch": {
        "label": "decode",
        "width": 0,
        "tasks": false,
        "restart_limit": 5,
        "backoff": 1000000000,
        "max_backoff": 60000000000,
        "stall_notice": null,
        "stall_timeout": ["Unlimited", null, null, null],
        "build_timeout": ["Unlimited", null, null, null],
        "sample_period": 1000000000
      },
      "inputs": []
    }"#,
  );
  assert!(zero_width.is_err(), "launch with width 0 must be refused");

  let missing_default_tier = serde_json::from_str::<Tape>(
    r#"{
      "version": 1,
      "launch": {
        "label": "decode",
        "width": 1,
        "tasks": false,
        "restart_limit": 5,
        "backoff": 1000000000,
        "max_backoff": 60000000000,
        "stall_notice": null,
        "stall_timeout": [null, null, null, null],
        "build_timeout": ["Unlimited", null, null, null],
        "sample_period": 1000000000
      },
      "inputs": []
    }"#,
  );
  assert!(
    missing_default_tier.is_err(),
    "launch without default tier must be refused"
  );

  let seq_empty: Tape =
    serde_json::from_str(r#"[1, null, []]"#).expect("sequence form with version 1 is accepted");
  assert!(seq_empty.replay().events().is_empty());
}

#[test]
fn a_tape_is_one_teams() {
  let tape = Tape::new();
  let _first = Parts::new((), (), ()).with_tape(tape.clone());
  let second = catch_unwind(AssertUnwindSafe(|| {
    Parts::new((), (), ()).with_tape(tape.clone())
  }));
  assert!(
    second.is_err(),
    "handing one tape to a second team must panic"
  );
  assert!(tape.replay().events().is_empty());

  let from_doc: Tape =
    serde_json::from_str(r#"{"version": 1, "launch": null, "inputs": []}"#).expect("valid tape");
  let handed = catch_unwind(AssertUnwindSafe(|| {
    Parts::new((), (), ()).with_tape(from_doc.clone())
  }));
  assert!(
    handed.is_err(),
    "handing a deserialized tape to a team must panic"
  );
}

#[test]
fn a_team_with_no_tape_writes_none() {
  let tape = Tape::new();
  let replay = tape.replay();
  assert!(replay.events().is_empty());
  assert!(replay.to_string().is_empty());
  assert!(format!("{tape:?}").contains("inputs: 0"));
  assert!(Tape::default().replay().events().is_empty());
}

#[cfg(feature = "test-util")]
mod harness {
  use core::{convert::Infallible, future::poll_fn, pin::pin, task::Poll, time::Duration};
  use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
  };

  use agnostic_lite::tokio::TokioRuntime;
  use fairlane::LaneOptions;

  use super::super::{Tape, lock};
  use super::{member, nz};
  use crate::{
    Build, Deadline, Event, Fault, Limit, Machine, Member, MemberIndex, Observer, Parts, Priority,
    Shutdown, TeamOptions, Turn, Unbuilt, Width, Work,
    fixtures::{Item, Log, Ticket},
    pooled,
    test_util::{Gate, Stepper},
  };

  struct OpenOnDrop(Option<Gate>);

  impl OpenOnDrop {
    const fn new(gate: Gate) -> Self {
      Self(Some(gate))
    }

    fn open(&mut self) {
      if let Some(gate) = self.0.take() {
        gate.open();
      }
    }
  }

  impl Drop for OpenOnDrop {
    fn drop(&mut self) {
      self.open();
    }
  }

  #[derive(Clone, Default)]
  struct EventRecorder(Arc<Mutex<Vec<Event>>>);

  impl EventRecorder {
    fn events(&self) -> Vec<Event> {
      lock(&self.0).clone()
    }
  }

  impl Observer for EventRecorder {
    fn observe(&self, event: &Event) {
      lock(&self.0).push(event.clone());
    }
  }

  struct ReplayWork {
    who: Member,
    stall_gate: Gate,
    entered_stall: Arc<AtomicBool>,
  }

  impl Work for ReplayWork {
    type Item = Item;
    type Output = Infallible;
    type Answer = u64;
    type Fault = &'static str;
    type Stream = ();

    fn work(
      &mut self,
      _stream: &mut (),
      turn: &mut Turn<'_, Self>,
    ) -> Result<(), Fault<Self::Fault>> {
      if self.who == member(0, 0) {
        panic!("body panic on member 0");
      }
      if self.who == member(1, 0) {
        self.entered_stall.store(true, Ordering::SeqCst);
        self.stall_gate.wait();
      }
      for (at, item) in turn.items().iter().enumerate() {
        let _ = turn.answer(at, item.id);
      }
      Ok(())
    }
  }

  struct ReplayBuild {
    stall_gate: Gate,
    entered_stall: Arc<AtomicBool>,
  }

  impl Build for ReplayBuild {
    type State = ReplayWork;
    type Error = &'static str;

    fn build(&self, who: Member) -> Result<Self::State, Unbuilt<Self::Error>> {
      if who.index() == MemberIndex::new(0) && who.generation().get() == 1 {
        return Err(Unbuilt::Later("transient build refusal"));
      }
      Ok(ReplayWork {
        who,
        stall_gate: self.stall_gate.clone(),
        entered_stall: Arc::clone(&self.entered_stall),
      })
    }
  }

  async fn settle() {
    for _ in 0..24 {
      tokio::task::yield_now().await;
    }
  }

  async fn advance_secs(seconds: u64) {
    settle().await;
    for _ in 0..seconds {
      tokio::time::advance(Duration::from_secs(1)).await;
      settle().await;
    }
  }

  /// Runs a two-thread team under a [`Stepper`] through a body panic, a `Later` rebuild refusal,
  /// a stall notice, a stall timeout fence, a late return, and a graceful stop, returning the
  /// recorded [`Tape`] and every [`Event`] the observer heard.
  pub(super) async fn record_team_run() -> (Tape, Vec<Event>) {
    let stepper = Stepper::install(7);
    let tape = Tape::new();
    let observer = EventRecorder::default();
    let log = Log::default();
    let stall_gate = stepper.gate();
    let mut stall_guard = OpenOnDrop::new(stall_gate.clone());
    let entered_stall = Arc::new(AtomicBool::new(false));

    let team = TeamOptions::new(
      "replay-team",
      Width::Fixed(nz(2)),
      Limit::After(Duration::from_secs(5)),
      Limit::Unlimited,
    )
    .with_stall_notice(Some(Duration::from_secs(2)))
    .with_backoff(Duration::from_secs(1))
    .with_restart_limit(5);
    let lanes = fairlane::Options::<Priority>::from_fn(|_| LaneOptions::new(nz(8)));
    let resolved = pooled::Options::new(team, lanes)
      .with_batch(Priority::Batch, nz(1))
      .resolve(&Machine::with_cores(nz(1)))
      .expect("options resolve");

    let build = ReplayBuild {
      stall_gate,
      entered_stall: Arc::clone(&entered_stall),
    };
    let parts = Parts::new(build, (), observer.clone())
      .with_stepper(&stepper)
      .with_tape(tape.clone());
    let (team, producer) = pooled::threads(TokioRuntime, resolved, parts)
      .await
      .expect("launch succeeds")
      .into_parts();
    settle().await;

    // With batch cap 1 and two items queued together, member 0 gen 0 takes one item and panics
    // (then gen 1 answers `Later` and enters backoff) while member 1 gen 0 takes the other item
    // and stalls at the stepper gate.
    for id in 1..=2_u64 {
      let (ticket, _stub) = Ticket::new(id, &log);
      producer
        .try_reserve(Priority::Batch)
        .expect("reserve succeeds")
        .send(Item::new(id), ticket)
        .expect("send succeeds");
    }
    settle().await;
    assert!(
      entered_stall.load(Ordering::SeqCst),
      "member 1 must reach the stall gate"
    );

    // Advance past member 0's 1s backoff (gen 2 builds) and member 1's 2s stall notice and 5s
    // stall timeout (fenced and taken out of service).
    advance_secs(8).await;

    // Open the gate before the stop so the fenced thread returns late and rebuilds.
    stall_guard.open();
    settle().await;
    advance_secs(2).await;

    drop(producer);
    let mut stop = pin!(team.shutdown(Shutdown::Graceful(Deadline::unlimited())));
    let report =
      if let Poll::Ready(report) = poll_fn(|cx| Poll::Ready(stop.as_mut().poll(cx))).await {
        report
      } else {
        advance_secs(2).await;
        stop.await
      };
    assert_eq!(report.detached(), 0);

    (tape, observer.events())
  }
}

#[cfg(feature = "test-util")]
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_tape_answers_what_its_team_told() {
  let (tape, observed) = harness::record_team_run().await;

  assert!(
    !observed
      .iter()
      .any(|event| matches!(event, Event::Defect(_))),
    "the law's team must tell no Defect: {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Lost(r) if r.loss().kind() == LossKind::Panicked)),
    "expected a Panicked loss in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Lost(r) if r.loss().kind() == LossKind::Unbuilt)),
    "expected an Unbuilt loss in {observed:?}"
  );
  assert!(
    observed.iter().any(|event| matches!(event, Event::Slow(_))),
    "expected a Slow notice in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::OutOfService(_))),
    "expected an OutOfService event in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Lost(r) if r.loss().kind() == LossKind::Stalled)),
    "expected a Stalled loss from the late return in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Built(b) if b.member() == member(0, 2))),
    "expected member 0 gen 2 to build in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Built(b) if b.member() == member(1, 1))),
    "expected member 1 gen 1 to build in {observed:?}"
  );
  assert!(
    observed
      .iter()
      .any(|event| matches!(event, Event::Stopped(_))),
    "expected Stopped in {observed:?}"
  );

  let expected: Vec<Event> = observed
    .into_iter()
    .filter(|event| !matches!(event, Event::CallbackPanicked(_) | Event::Stopped(_)))
    .collect();
  let replay = tape.replay();
  assert_eq!(replay.events(), expected.as_slice());
  let text = replay.to_string();
  assert!(text.starts_with("0.000000000 launch "));
}

#[cfg(feature = "test-util")]
#[tokio::test(start_paused = true)]
#[cfg_attr(miri, ignore)]
async fn a_tape_read_back_replays_the_same() {
  let (tape, _) = harness::record_team_run().await;
  let original = tape.replay();
  let json = serde_json::to_string(&tape).expect("tape serializes to JSON");
  let back: Tape = serde_json::from_str(&json).expect("tape deserializes from JSON");
  assert_eq!(back.replay(), original);

  // Sequence form reads back identically as well.
  let value = serde_json::to_value(&tape).expect("tape serializes to JSON value");
  let seq = serde_json::json!([value["version"], value["launch"], value["inputs"]]);
  let back_seq: Tape = serde_json::from_value(seq).expect("tape deserializes from sequence form");
  assert_eq!(back_seq.replay(), original);
}

#[test]
fn tape_round_trips_through_fixed_width_binary_serde() {
  use serde::{de, ser};

  #[derive(Debug)]
  struct WireErr(String);

  impl fmt::Display for WireErr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.write_str(&self.0)
    }
  }

  impl std::error::Error for WireErr {}

  impl ser::Error for WireErr {
    fn custom<T: fmt::Display>(msg: T) -> Self {
      Self(msg.to_string())
    }
  }

  impl de::Error for WireErr {
    fn custom<T: fmt::Display>(msg: T) -> Self {
      Self(msg.to_string())
    }
  }

  /// Minimal fixed-width little-endian positional Serde serializer (matching fixed-int bincode).
  struct FixedSer(Vec<u8>);

  impl ser::Serializer for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    type SerializeSeq = Self;
    type SerializeTuple = Self;
    type SerializeTupleStruct = Self;
    type SerializeTupleVariant = Self;
    type SerializeMap = ser::Impossible<(), WireErr>;
    type SerializeStruct = Self;
    type SerializeStructVariant = Self;

    fn serialize_bool(self, v: bool) -> Result<(), WireErr> {
      self.0.push(u8::from(v));
      Ok(())
    }
    fn serialize_i8(self, _: i8) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_i16(self, _: i16) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_i32(self, _: i32) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_i64(self, _: i64) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_u8(self, v: u8) -> Result<(), WireErr> {
      self.0.push(v);
      Ok(())
    }
    fn serialize_u16(self, v: u16) -> Result<(), WireErr> {
      self.0.extend_from_slice(&v.to_le_bytes());
      Ok(())
    }
    fn serialize_u32(self, v: u32) -> Result<(), WireErr> {
      self.0.extend_from_slice(&v.to_le_bytes());
      Ok(())
    }
    fn serialize_u64(self, v: u64) -> Result<(), WireErr> {
      self.0.extend_from_slice(&v.to_le_bytes());
      Ok(())
    }
    fn serialize_f32(self, _: f32) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_f64(self, _: f64) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_char(self, _: char) -> Result<(), WireErr> {
      unimplemented!()
    }
    fn serialize_str(self, v: &str) -> Result<(), WireErr> {
      self.serialize_u32(u32::try_from(v.len()).map_err(ser::Error::custom)?)?;
      self.0.extend_from_slice(v.as_bytes());
      Ok(())
    }
    fn serialize_bytes(self, v: &[u8]) -> Result<(), WireErr> {
      self.serialize_u32(u32::try_from(v.len()).map_err(ser::Error::custom)?)?;
      self.0.extend_from_slice(v);
      Ok(())
    }
    fn serialize_none(self) -> Result<(), WireErr> {
      self.0.push(0);
      Ok(())
    }
    fn serialize_some<T: ?Sized + Serialize>(self, v: &T) -> Result<(), WireErr> {
      self.0.push(1);
      v.serialize(self)
    }
    fn serialize_unit(self) -> Result<(), WireErr> {
      Ok(())
    }
    fn serialize_unit_struct(self, _: &'static str) -> Result<(), WireErr> {
      Ok(())
    }
    fn serialize_unit_variant(
      self,
      _: &'static str,
      idx: u32,
      _: &'static str,
    ) -> Result<(), WireErr> {
      self.serialize_u32(idx)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
      self,
      _: &'static str,
      v: &T,
    ) -> Result<(), WireErr> {
      v.serialize(self)
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
      self,
      _: &'static str,
      idx: u32,
      _: &'static str,
      v: &T,
    ) -> Result<(), WireErr> {
      self.serialize_u32(idx)?;
      v.serialize(self)
    }
    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, WireErr> {
      let len = len.ok_or_else(|| ser::Error::custom("unknown seq len"))?;
      self.serialize_u32(u32::try_from(len).map_err(ser::Error::custom)?)?;
      Ok(self)
    }
    fn serialize_tuple(self, _: usize) -> Result<Self::SerializeTuple, WireErr> {
      Ok(self)
    }
    fn serialize_tuple_struct(
      self,
      _: &'static str,
      _: usize,
    ) -> Result<Self::SerializeTupleStruct, WireErr> {
      Ok(self)
    }
    fn serialize_tuple_variant(
      self,
      _: &'static str,
      idx: u32,
      _: &'static str,
      _: usize,
    ) -> Result<Self::SerializeTupleVariant, WireErr> {
      self.serialize_u32(idx)?;
      Ok(self)
    }
    fn serialize_map(self, _: Option<usize>) -> Result<Self::SerializeMap, WireErr> {
      unimplemented!()
    }
    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Self::SerializeStruct, WireErr> {
      Ok(self)
    }
    fn serialize_struct_variant(
      self,
      _: &'static str,
      idx: u32,
      _: &'static str,
      _: usize,
    ) -> Result<Self::SerializeStructVariant, WireErr> {
      self.serialize_u32(idx)?;
      Ok(self)
    }
  }

  impl ser::SerializeSeq for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  impl ser::SerializeTuple for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_element<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  impl ser::SerializeTupleStruct for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  impl ser::SerializeTupleVariant for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, v: &T) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  impl ser::SerializeStruct for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_field<T: ?Sized + Serialize>(
      &mut self,
      _: &'static str,
      v: &T,
    ) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  impl ser::SerializeStructVariant for &mut FixedSer {
    type Ok = ();
    type Error = WireErr;
    fn serialize_field<T: ?Sized + Serialize>(
      &mut self,
      _: &'static str,
      v: &T,
    ) -> Result<(), WireErr> {
      v.serialize(&mut **self)
    }
    fn end(self) -> Result<(), WireErr> {
      Ok(())
    }
  }

  struct FixedDe<'de>(&'de [u8]);

  impl<'de> FixedDe<'de> {
    fn read_bytes(&mut self, n: usize) -> Result<&'de [u8], WireErr> {
      if self.0.len() < n {
        return Err(WireErr(format!(
          "unexpected eof: wanted {n}, left {}",
          self.0.len()
        )));
      }
      let (head, tail) = self.0.split_at(n);
      self.0 = tail;
      Ok(head)
    }
    fn read_u32(&mut self) -> Result<u32, WireErr> {
      Ok(u32::from_le_bytes(
        self.read_bytes(4)?.try_into().expect("4 bytes"),
      ))
    }
    fn read_u64(&mut self) -> Result<u64, WireErr> {
      Ok(u64::from_le_bytes(
        self.read_bytes(8)?.try_into().expect("8 bytes"),
      ))
    }
  }

  struct FixedSeq<'a, 'de> {
    de: &'a mut FixedDe<'de>,
    left: usize,
  }

  impl<'de> de::SeqAccess<'de> for FixedSeq<'_, 'de> {
    type Error = WireErr;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(
      &mut self,
      seed: T,
    ) -> Result<Option<T::Value>, WireErr> {
      if self.left == 0 {
        return Ok(None);
      }
      self.left -= 1;
      seed.deserialize(&mut *self.de).map(Some)
    }
  }

  impl<'de> de::EnumAccess<'de> for &mut FixedDe<'de> {
    type Error = WireErr;
    type Variant = Self;
    fn variant_seed<V: de::DeserializeSeed<'de>>(
      self,
      seed: V,
    ) -> Result<(V::Value, Self::Variant), WireErr> {
      let idx = self.read_u32()?;
      let val = seed.deserialize(de::value::U32Deserializer::<WireErr>::new(idx))?;
      Ok((val, self))
    }
  }

  impl<'de> de::VariantAccess<'de> for &mut FixedDe<'de> {
    type Error = WireErr;
    fn unit_variant(self) -> Result<(), WireErr> {
      Ok(())
    }
    fn newtype_variant_seed<T: de::DeserializeSeed<'de>>(
      self,
      seed: T,
    ) -> Result<T::Value, WireErr> {
      seed.deserialize(self)
    }
    fn tuple_variant<V: Visitor<'de>>(self, len: usize, visitor: V) -> Result<V::Value, WireErr> {
      de::Deserializer::deserialize_tuple(self, len, visitor)
    }
    fn struct_variant<V: Visitor<'de>>(
      self,
      fields: &'static [&'static str],
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      de::Deserializer::deserialize_tuple(self, fields.len(), visitor)
    }
  }

  impl<'de> de::Deserializer<'de> for &mut FixedDe<'de> {
    type Error = WireErr;
    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      Err(WireErr("fixed-width format is not self-describing".into()))
    }
    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      match self.read_bytes(1)?[0] {
        0 => visitor.visit_bool(false),
        1 => visitor.visit_bool(true),
        other => Err(WireErr(format!("invalid bool byte {other}"))),
      }
    }
    fn deserialize_i8<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_i16<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_i32<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_i64<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_u8<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      visitor.visit_u8(self.read_bytes(1)?[0])
    }
    fn deserialize_u16<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      let v = u16::from_le_bytes(self.read_bytes(2)?.try_into().expect("2 bytes"));
      visitor.visit_u16(v)
    }
    fn deserialize_u32<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      visitor.visit_u32(self.read_u32()?)
    }
    fn deserialize_u64<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      visitor.visit_u64(self.read_u64()?)
    }
    fn deserialize_f32<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_f64<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_char<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      let len = usize::try_from(self.read_u32()?).map_err(de::Error::custom)?;
      let bytes = self.read_bytes(len)?;
      let s = core::str::from_utf8(bytes).map_err(de::Error::custom)?;
      visitor.visit_borrowed_str(s)
    }
    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      self.deserialize_str(visitor)
    }
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      let len = usize::try_from(self.read_u32()?).map_err(de::Error::custom)?;
      visitor.visit_borrowed_bytes(self.read_bytes(len)?)
    }
    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      self.deserialize_bytes(visitor)
    }
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      match self.read_bytes(1)?[0] {
        0 => visitor.visit_none(),
        1 => visitor.visit_some(self),
        other => Err(WireErr(format!("invalid option tag {other}"))),
      }
    }
    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      visitor.visit_unit()
    }
    fn deserialize_unit_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      visitor.visit_unit()
    }
    fn deserialize_newtype_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      visitor.visit_newtype_struct(self)
    }
    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, WireErr> {
      let left = usize::try_from(self.read_u32()?).map_err(de::Error::custom)?;
      visitor.visit_seq(FixedSeq { de: self, left })
    }
    fn deserialize_tuple<V: Visitor<'de>>(
      self,
      len: usize,
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      visitor.visit_seq(FixedSeq {
        de: self,
        left: len,
      })
    }
    fn deserialize_tuple_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      len: usize,
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      self.deserialize_tuple(len, visitor)
    }
    fn deserialize_map<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_struct<V: Visitor<'de>>(
      self,
      _: &'static str,
      fields: &'static [&'static str],
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      self.deserialize_tuple(fields.len(), visitor)
    }
    fn deserialize_enum<V: Visitor<'de>>(
      self,
      _: &'static str,
      _: &'static [&'static str],
      visitor: V,
    ) -> Result<V::Value, WireErr> {
      visitor.visit_enum(self)
    }
    fn deserialize_identifier<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
    fn deserialize_ignored_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, WireErr> {
      unimplemented!()
    }
  }

  let launch = Launch {
    label: Utf8Bytes::from("demo"),
    width: NonZeroU32::new(2).expect("non-zero width"),
    tasks: false,
    restart_limit: 5,
    backoff: 100,
    max_backoff: 1_000,
    stall_notice: Some(500),
    stall_timeout: [Some(TapedLimit::Unlimited), None, None, None],
    build_timeout: [Some(TapedLimit::After(2_000)), None, None, None],
    sample_period: 50,
  };

  // Sanity check: Launch itself round-trips cleanly through the fixed-width binary codec.
  let mut launch_ser = FixedSer(Vec::new());
  launch
    .serialize(&mut launch_ser)
    .expect("launch serializes");
  let mut launch_de = FixedDe(&launch_ser.0);
  let launch_back = Launch::deserialize(&mut launch_de).expect("launch deserializes");
  assert_eq!(launch_back, launch);
  assert!(launch_de.0.is_empty());

  // Now round-trip a launched Tape through the exact same fixed-width binary format.
  let tape = Tape::new();
  tape.launched(launch);
  let original = tape.replay();

  let mut ser = FixedSer(Vec::new());
  tape.serialize(&mut ser).expect("tape serializes");
  let mut de = FixedDe(&ser.0);
  let back = Tape::deserialize(&mut de)
    .expect("fixed-width binary serde must deserialize a tape this build wrote");
  assert!(de.0.is_empty());
  assert_eq!(back.replay(), original);
}
