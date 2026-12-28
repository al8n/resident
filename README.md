<div align="center">
<h1>resident</h1>
</div>
<div align="center">

One node's workers: a team of resident threads, or of tasks, under one supervision rule.

[<img alt="github" src="https://img.shields.io/badge/github-al8n/resident-8da0cb?style=for-the-badge&logo=Github" height="22">][Github-url]
<img alt="LoC" src="https://img.shields.io/endpoint?url=https%3A%2F%2Fgist.githubusercontent.com%2Fal8n%2F327b2a8aef9003246e45c6e47fe63937%2Fraw%2Fresident" height="22">
[<img alt="Build" src="https://img.shields.io/github/actions/workflow/status/al8n/resident/ci.yml?logo=Github-Actions&style=for-the-badge" height="22">][CI-url]
[<img alt="codecov" src="https://img.shields.io/codecov/c/gh/al8n/resident?style=for-the-badge&logo=codecov" height="22">][codecov-url]

[<img alt="docs.rs" src="https://img.shields.io/badge/docs.rs-resident-66c2a5?style=for-the-badge&labelColor=555555&logo=data:image/svg+xml;base64,PHN2ZyByb2xlPSJpbWciIHhtbG5zPSJodHRwOi8vd3d3LnczLm9yZy8yMDAwL3N2ZyIgdmlld0JveD0iMCAwIDUxMiA1MTIiPjxwYXRoIGZpbGw9IiNmNWY1ZjUiIGQ9Ik00ODguNiAyNTAuMkwzOTIgMjE0VjEwNS41YzAtMTUtOS4zLTI4LjQtMjMuNC0zMy43bC0xMDAtMzcuNWMtOC4xLTMuMS0xNy4xLTMuMS0yNS4zIDBsLTEwMCAzNy41Yy0xNC4xIDUuMy0yMy40IDE4LjctMjMuNCAzMy43VjIxNGwtOTYuNiAzNi4yQzkuMyAyNTUuNSAwIDI2OC45IDAgMjgzLjlWMzk0YzAgMTMuNiA3LjcgMjYuMSAxOS45IDMyLjJsMTAwIDUwYzEwLjEgNS4xIDIyLjEgNS4xIDMyLjIgMGwxMDMuOS01MiAxMDMuOSA1MmMxMC4xIDUuMSAyMi4xIDUuMSAzMi4yIDBsMTAwLTUwYzEyLjItNi4xIDE5LjktMTguNiAxOS45LTMyLjJWMjgzLjljMC0xNS05LjMtMjguNC0yMy40LTMzLjd6TTM1OCAyMTQuOGwtODUgMzEuOXYtNjguMmw4NS0zN3Y3My4zek0xNTQgMTA0LjFsMTAyLTM4LjIgMTAyIDM4LjJ2LjZsLTEwMiA0MS40LTEwMi00MS40di0uNnptODQgMjkxLjFsLTg1IDQyLjV2LTc5LjFsODUtMzguOHY3NS40em0wLTExMmwtMTAyIDQxLjQtMTAyLTQxLjR2LS42bDEwMi0zOC4yIDEwMiAzOC4ydi42em0yNDAgMTEybC04NSA0Mi41di03OS4xbDg1LTM4Ljh2NzUuNHptMC0xMTJsLTEwMiA0MS40LTEwMi00MS40di0uNmwxMDItMzguMiAxMDIgMzguMnYuNnoiPjwvcGF0aD48L3N2Zz4K" height="20">][doc-url]
[<img alt="crates.io" src="https://img.shields.io/crates/v/resident?style=for-the-badge&logo=data:image/svg+xml;base64,PD94bWwgdmVyc2lvbj0iMS4wIiBlbmNvZGluZz0iaXNvLTg4NTktMSI/Pg0KPCEtLSBHZW5lcmF0b3I6IEFkb2JlIElsbHVzdHJhdG9yIDE5LjAuMCwgU1ZHIEV4cG9ydCBQbHVnLUluIC4gU1ZHIFZlcnNpb246IDYuMDAgQnVpbGQgMCkgIC0tPg0KPHN2ZyB2ZXJzaW9uPSIxLjEiIGlkPSJMYXllcl8xIiB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHhtbG5zOnhsaW5rPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5L3hsaW5rIiB4PSIwcHgiIHk9IjBweCINCgkgdmlld0JveD0iMCAwIDUxMiA1MTIiIHhtbDpzcGFjZT0icHJlc2VydmUiPg0KPGc+DQoJPGc+DQoJCTxwYXRoIGQ9Ik0yNTYsMEwzMS41MjgsMTEyLjIzNnYyODcuNTI4TDI1Niw1MTJsMjI0LjQ3Mi0xMTIuMjM2VjExMi4yMzZMMjU2LDB6IE0yMzQuMjc3LDQ1Mi41NjRMNzQuOTc0LDM3Mi45MTNWMTYwLjgxDQoJCQlsMTU5LjMwMyw3OS42NTFWNDUyLjU2NHogTTEwMS44MjYsMTI1LjY2MkwyNTYsNDguNTc2bDE1NC4xNzQsNzcuMDg3TDI1NiwyMDIuNzQ5TDEwMS44MjYsMTI1LjY2MnogTTQzNy4wMjYsMzcyLjkxMw0KCQkJbC0xNTkuMzAzLDc5LjY1MVYyNDAuNDYxbDE1OS4zMDMtNzkuNjUxVjM3Mi45MTN6IiBmaWxsPSIjRkZGIi8+DQoJPC9nPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPGc+DQo8L2c+DQo8Zz4NCjwvZz4NCjxnPg0KPC9nPg0KPC9zdmc+DQo=" height="22">][crates-url]
[<img alt="crates.io" src="https://img.shields.io/crates/d/resident?color=critical&logo=data:image/svg+xml;base64,PD94bWwgdmVyc2lvbj0iMS4wIiBzdGFuZGFsb25lPSJubyI/PjwhRE9DVFlQRSBzdmcgUFVCTElDICItLy9XM0MvL0RURCBTVkcgMS4xLy9FTiIgImh0dHA6Ly93d3cudzMub3JnL0dyYXBoaWNzL1NWRy8xLjEvRFREL3N2ZzExLmR0ZCI+PHN2ZyB0PSIxNjQ1MTE3MzMyOTU5IiBjbGFzcz0iaWNvbiIgdmlld0JveD0iMCAwIDEwMjQgMTAyNCIgdmVyc2lvbj0iMS4xIiB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHAtaWQ9IjM0MjEiIGRhdGEtc3BtLWFuY2hvci1pZD0iYTMxM3guNzc4MTA2OS4wLmkzIiB3aWR0aD0iNDgiIGhlaWdodD0iNDgiIHhtbG5zOnhsaW5rPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5L3hsaW5rIj48ZGVmcz48c3R5bGUgdHlwZT0idGV4dC9jc3MiPjwvc3R5bGU+PC9kZWZzPjxwYXRoIGQ9Ik00NjkuMzEyIDU3MC4yNHYtMjU2aDg1LjM3NnYyNTZoMTI4TDUxMiA3NTYuMjg4IDM0MS4zMTIgNTcwLjI0aDEyOHpNMTAyNCA2NDAuMTI4QzEwMjQgNzgyLjkxMiA5MTkuODcyIDg5NiA3ODcuNjQ4IDg5NmgtNTEyQzEyMy45MDQgODk2IDAgNzYxLjYgMCA1OTcuNTA0IDAgNDUxLjk2OCA5NC42NTYgMzMxLjUyIDIyNi40MzIgMzAyLjk3NiAyODQuMTYgMTk1LjQ1NiAzOTEuODA4IDEyOCA1MTIgMTI4YzE1Mi4zMiAwIDI4Mi4xMTIgMTA4LjQxNiAzMjMuMzkyIDI2MS4xMkM5NDEuODg4IDQxMy40NCAxMDI0IDUxOS4wNCAxMDI0IDY0MC4xOTJ6IG0tMjU5LjItMjA1LjMxMmMtMjQuNDQ4LTEyOS4wMjQtMTI4Ljg5Ni0yMjIuNzItMjUyLjgtMjIyLjcyLTk3LjI4IDAtMTgzLjA0IDU3LjM0NC0yMjQuNjQgMTQ3LjQ1NmwtOS4yOCAyMC4yMjQtMjAuOTI4IDIuOTQ0Yy0xMDMuMzYgMTQuNC0xNzguMzY4IDEwNC4zMi0xNzguMzY4IDIxNC43MiAwIDExNy45NTIgODguODMyIDIxNC40IDE5Ni45MjggMjE0LjRoNTEyYzg4LjMyIDAgMTU3LjUwNC03NS4xMzYgMTU3LjUwNC0xNzEuNzEyIDAtODguMDY0LTY1LjkyLTE2NC45MjgtMTQ0Ljk2LTE3MS43NzZsLTI5LjUwNC0yLjU2LTUuODg4LTMwLjk3NnoiIGZpbGw9IiNmZmZmZmYiIHAtaWQ9IjM0MjIiIGRhdGEtc3BtLWFuY2hvci1pZD0iYTMxM3guNzc4MTA2OS4wLmkwIiBjbGFzcz0iIj48L3BhdGg+PC9zdmc+&style=for-the-badge" height="22">][crates-url]
<img alt="license" src="https://img.shields.io/badge/License-Apache%202.0/MIT-blue.svg?style=for-the-badge&fontColor=white&logoColor=f5c076&logo=data:image/svg+xml;base64,PCFET0NUWVBFIHN2ZyBQVUJMSUMgIi0vL1czQy8vRFREIFNWRyAxLjEvL0VOIiAiaHR0cDovL3d3dy53My5vcmcvR3JhcGhpY3MvU1ZHLzEuMS9EVEQvc3ZnMTEuZHRkIj4KDTwhLS0gVXBsb2FkZWQgdG86IFNWRyBSZXBvLCB3d3cuc3ZncmVwby5jb20sIFRyYW5zZm9ybWVkIGJ5OiBTVkcgUmVwbyBNaXhlciBUb29scyAtLT4KPHN2ZyBmaWxsPSIjZmZmZmZmIiBoZWlnaHQ9IjgwMHB4IiB3aWR0aD0iODAwcHgiIHZlcnNpb249IjEuMSIgaWQ9IkNhcGFfMSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIiB4bWxuczp4bGluaz0iaHR0cDovL3d3dy53My5vcmcvMTk5OS94bGluayIgdmlld0JveD0iMCAwIDI3Ni43MTUgMjc2LjcxNSIgeG1sOnNwYWNlPSJwcmVzZXJ2ZSIgc3Ryb2tlPSIjZmZmZmZmIj4KDTxnIGlkPSJTVkdSZXBvX2JnQ2FycmllciIgc3Ryb2tlLXdpZHRoPSIwIi8+Cg08ZyBpZD0iU1ZHUmVwb190cmFjZXJDYXJyaWVyIiBzdHJva2UtbGluZWNhcD0icm91bmQiIHN0cm9rZS1saW5lam9pbj0icm91bmQiLz4KDTxnIGlkPSJTVkdSZXBvX2ljb25DYXJyaWVyIj4gPGc+IDxwYXRoIGQ9Ik0xMzguMzU3LDBDNjIuMDY2LDAsMCw2Mi4wNjYsMCwxMzguMzU3czYyLjA2NiwxMzguMzU3LDEzOC4zNTcsMTM4LjM1N3MxMzguMzU3LTYyLjA2NiwxMzguMzU3LTEzOC4zNTcgUzIxNC42NDgsMCwxMzguMzU3LDB6IE0xMzguMzU3LDI1OC43MTVDNzEuOTkyLDI1OC43MTUsMTgsMjA0LjcyMywxOCwxMzguMzU3UzcxLjk5MiwxOCwxMzguMzU3LDE4IHMxMjAuMzU3LDUzLjk5MiwxMjAuMzU3LDEyMC4zNTdTMjA0LjcyMywyNTguNzE1LDEzOC4zNTcsMjU4LjcxNXoiLz4gPHBhdGggZD0iTTE5NC43OTgsMTYwLjkwM2MtNC4xODgtMi42NzctOS43NTMtMS40NTQtMTIuNDMyLDIuNzMyYy04LjY5NCwxMy41OTMtMjMuNTAzLDIxLjcwOC0zOS42MTQsMjEuNzA4IGMtMjUuOTA4LDAtNDYuOTg1LTIxLjA3OC00Ni45ODUtNDYuOTg2czIxLjA3Ny00Ni45ODYsNDYuOTg1LTQ2Ljk4NmMxNS42MzMsMCwzMC4yLDcuNzQ3LDM4Ljk2OCwyMC43MjMgYzIuNzgyLDQuMTE3LDguMzc1LDUuMjAxLDEyLjQ5NiwyLjQxOGM0LjExOC0yLjc4Miw1LjIwMS04LjM3NywyLjQxOC0xMi40OTZjLTEyLjExOC0xNy45MzctMzIuMjYyLTI4LjY0NS01My44ODItMjguNjQ1IGMtMzUuODMzLDAtNjQuOTg1LDI5LjE1Mi02NC45ODUsNjQuOTg2czI5LjE1Miw2NC45ODYsNjQuOTg1LDY0Ljk4NmMyMi4yODEsMCw0Mi43NTktMTEuMjE4LDU0Ljc3OC0zMC4wMDkgQzIwMC4yMDgsMTY5LjE0NywxOTguOTg1LDE2My41ODIsMTk0Ljc5OCwxNjAuOTAzeiIvPiA8L2c+IDwvZz4KDTwvc3ZnPg==" height="22">

</div>

## Introduction

`resident` runs one node's workers: a team of resident threads, or of tasks, that serves the items of a bounded queue of several lanes, under one rule for a member whose state is lost. It is built on `fairlane`.

## Example

A pooled team of resident threads that is built, sent into, and stopped gracefully:

```rust
use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
use std::sync::{Arc, Mutex};

use resident::{
  Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Priority, Shutdown,
  TeamOptions, Turn, Unbuilt, Width, Work,
  fairlane::{self, LaneOptions},
  pooled,
  runtime::RuntimeLite,
};

struct Double;

impl Work for Double {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item * 2);
    }
    Ok(())
  }
}

struct DoubleBuild;

impl Build for DoubleBuild {
  type State = Double;
  type Error = &'static str;

  fn build(&self, _: Member) -> Result<Double, Unbuilt<&'static str>> {
    Ok(Double)
  }
}

struct Reply(Arc<Mutex<Option<Outcome<u64, &'static str>>>>);

impl Claim for Reply {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = ();

  fn origin(&self) {}

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    *self.0.lock().unwrap() = Some(outcome);
  }
}

async fn run<R: RuntimeLite>(runtime: R) {
  let team = TeamOptions::new(
    "double",
    Width::Fixed(NonZeroUsize::new(2).unwrap()),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(30)),
  );
  let lanes = fairlane::Options::<Priority>::from_fn(|_| {
    LaneOptions::new(NonZeroUsize::new(16).unwrap())
  });
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::probe())
    .unwrap();

  let (team, producer) =
    pooled::threads(runtime, resolved, Parts::new(DoubleBuild, (), ()))
      .await
      .unwrap()
      .into_parts();

  let answer = Arc::new(Mutex::new(None));
  let permit = producer.reserve(Priority::Interactive).await.unwrap();
  permit.send(21, Reply(Arc::clone(&answer))).unwrap();

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert!(matches!(&*answer.lock().unwrap(), Some(Outcome::Answered(42))));
}
```

### Tasks

For async bodies that await I/O or downstream backpressure, build a pooled team of runtime tasks
with `pooled::tasks`, `AsyncBuild`, `AsyncWork`, and `AsyncTurn`. A body that computes without
awaiting holds its runtime worker — and on a single-threaded runtime holds the supervisor too —
so CPU-bound work belongs on `pooled::threads`.

```rust
use core::{convert::Infallible, future::Future, num::NonZeroUsize, time::Duration};
use std::sync::{Arc, Mutex};

use resident::{
  AsyncBuild, AsyncTurn, AsyncWork, Claim, Deadline, Fault, Limit, Machine, Member, Outcome,
  Parts, Priority, Shutdown, TeamOptions, Unbuilt, Width,
  fairlane::{self, LaneOptions},
  pooled,
  runtime::RuntimeLite,
};

struct AsyncDouble;

impl AsyncWork for AsyncDouble {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut AsyncTurn<'_, Self>,
  ) -> impl Future<Output = Result<(), Fault<&'static str>>> + Send {
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, item * 2);
    }
    core::future::ready(Ok(()))
  }
}

struct AsyncDoubleBuild;

impl AsyncBuild for AsyncDoubleBuild {
  type State = AsyncDouble;
  type Error = &'static str;

  fn build(
    &self,
    _: Member,
  ) -> impl Future<Output = Result<AsyncDouble, Unbuilt<&'static str>>> + Send {
    core::future::ready(Ok(AsyncDouble))
  }
}

struct Reply(Arc<Mutex<Option<Outcome<u64, &'static str>>>>);

impl Claim for Reply {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = ();

  fn origin(&self) {}

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    *self.0.lock().unwrap() = Some(outcome);
  }
}

async fn run_tasks<R: RuntimeLite>(runtime: R) {
  let team = TeamOptions::new(
    "async-double",
    Width::Fixed(NonZeroUsize::new(2).unwrap()),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(30)),
  );
  let lanes = fairlane::Options::<Priority>::from_fn(|_| {
    LaneOptions::new(NonZeroUsize::new(16).unwrap())
  });
  let resolved = pooled::Options::new(team, lanes)
    .resolve(&Machine::probe())
    .unwrap();

  let (team, producer) =
    pooled::tasks(runtime, resolved, Parts::new(AsyncDoubleBuild, (), ()))
      .await
      .unwrap()
      .into_parts();

  let answer = Arc::new(Mutex::new(None));
  let permit = producer.reserve(Priority::Interactive).await.unwrap();
  permit.send(21, Reply(Arc::clone(&answer))).unwrap();

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert!(matches!(&*answer.lock().unwrap(), Some(Outcome::Answered(42))));
}
```

### Keyed teams

Where items belong to keyed streams that must be worked one item at a time, in order, on a
per-stream state, build a keyed team with `keyed::threads` (or `keyed::tasks` for async runtime
tasks, whose stream state must be `Send` even when pinned), `keyed::Options`, `keyed::Partitioner`,
and `keyed::Address`. Streams carry an optional scope order so later scopes supersede earlier ones,
and a producer can end scopes with `release` or abandon one stream with `give_up`, while a body can
give up its current stream with `Turn::give_up_stream` (or `AsyncTurn::give_up_stream` for task
members).

```rust
use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
use std::sync::{Arc, Mutex};

use resident::{
  Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Priority, Shutdown,
  TeamOptions, Turn, Unbuilt, Width, Work,
  fairlane::PerLane,
  keyed::{self, Address, Partitioner},
  runtime::RuntimeLite,
};

struct Sum;

impl Work for Sum {
  type Item = u64;
  type Output = Infallible;
  type Answer = u64;
  type Fault = &'static str;
  type Stream = u64;

  fn work(
    &mut self,
    stream: &mut u64,
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    *stream += turn.items()[0];
    let _ = turn.answer(0, *stream);
    Ok(())
  }
}

struct SumBuild;

impl Build for SumBuild {
  type State = Sum;
  type Error = &'static str;

  fn build(&self, _: Member) -> Result<Sum, Unbuilt<&'static str>> {
    Ok(Sum)
  }
}

struct Reply(Arc<Mutex<Option<Outcome<u64, &'static str>>>>);

impl Claim for Reply {
  type Answer = u64;
  type Fault = &'static str;
  type Origin = ();

  fn origin(&self) {}

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, outcome: Outcome<u64, &'static str>) {
    *self.0.lock().unwrap() = Some(outcome);
  }
}

async fn run_keyed<R: RuntimeLite>(runtime: R) {
  let team = TeamOptions::new(
    "sum",
    Width::Fixed(NonZeroUsize::new(2).unwrap()),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(30)),
  );
  let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| NonZeroUsize::new(16).unwrap());
  let resolved = keyed::Options::new(team, depth)
    .resolve(&Machine::probe())
    .unwrap();

  let (team, producer) = keyed::threads(
    runtime,
    resolved,
    Partitioner::<u64, u64>::new(),
    Parts::new(SumBuild, (), ()),
  )
  .await
  .unwrap()
  .into_parts();

  let first = Arc::new(Mutex::new(None));
  let second = Arc::new(Mutex::new(None));
  let address = Address::new(7u64).under(1u64);
  producer
    .reserve(&address, Priority::Interactive)
    .await
    .unwrap()
    .send(10, Reply(Arc::clone(&first)))
    .unwrap();
  producer
    .reserve(&address.clone().ending(), Priority::Interactive)
    .await
    .unwrap()
    .send(32, Reply(Arc::clone(&second)))
    .unwrap();

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert!(matches!(&*first.lock().unwrap(), Some(Outcome::Answered(10))));
  assert!(matches!(&*second.lock().unwrap(), Some(Outcome::Answered(42))));
}
```

### Pipelined teams

Where each item of a keyed stream has a heavy stage that needs nothing of the stream's state
followed by a stateful stage that must run in stream order, build a pipelined team with
`pipelined::threads`, `Pipelined`, `pipelined::Turn`, and `pipelined::Options`. Any free member
runs `prepare` side by side up to each stream's window, while the stream's owner runs `advance`
over what was prepared, one item at a time in the stream's order. A free member advances what is
ready before it prepares another item, and items enter through a keyed `Producer`. For an async
`prepare` that waits for another party, build the same team on runtime tasks with
`pipelined::tasks`, `AsyncPipelined`, and `pipelined::AsyncTurn`.

```rust
use core::{convert::Infallible, num::NonZeroUsize, time::Duration};
use std::sync::{Arc, Mutex};

use resident::{
  Build, Claim, Deadline, Fault, Limit, Machine, Member, Outcome, Parts, Pipelined, Priority,
  Shutdown, TeamOptions, Unbuilt, Width,
  fairlane::PerLane,
  keyed::{Address, Partitioner},
  pipelined,
  runtime::RuntimeLite,
};

struct Measure;

impl Pipelined for Measure {
  type Item = &'static str;
  type Output = Infallible;
  type Answer = usize;
  type Fault = &'static str;
  type Stream = usize;
  type Prepared = usize;

  fn prepare(&mut self, chunk: &&'static str) -> Result<usize, Fault<&'static str>> {
    Ok(chunk.len())
  }

  fn advance(
    &mut self,
    begins: &mut usize,
    length: Result<usize, &'static str>,
    turn: &mut pipelined::Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    let length = length.map_err(Fault::Recoverable)?;
    let _ = turn.answer(*begins);
    *begins += length;
    Ok(())
  }
}

struct MeasureBuild;

impl Build for MeasureBuild {
  type State = Measure;
  type Error = &'static str;

  fn build(&self, _: Member) -> Result<Measure, Unbuilt<&'static str>> {
    Ok(Measure)
  }
}

struct Reply(Arc<Mutex<Option<Outcome<usize, &'static str>>>>);

impl Claim for Reply {
  type Answer = usize;
  type Fault = &'static str;
  type Origin = ();

  fn origin(&self) {}

  fn is_withdrawn(&self) -> bool {
    false
  }

  fn settle(self, outcome: Outcome<usize, &'static str>) {
    *self.0.lock().unwrap() = Some(outcome);
  }
}

async fn run_pipelined<R: RuntimeLite>(runtime: R) {
  let team = TeamOptions::new(
    "measure",
    Width::Fixed(NonZeroUsize::new(2).unwrap()),
    Limit::After(Duration::from_secs(30)),
    Limit::After(Duration::from_secs(30)),
  );
  let depth = PerLane::<NonZeroUsize, Priority>::from_fn(|_| NonZeroUsize::new(16).unwrap());
  let resolved = pipelined::Options::new(team, depth)
    .with_window(NonZeroUsize::new(4))
    .resolve(&Machine::probe())
    .unwrap();

  let (team, producer) = pipelined::threads(
    runtime,
    resolved,
    Partitioner::<u64, u64>::new(),
    Parts::new(MeasureBuild, (), ()),
  )
  .await
  .unwrap()
  .into_parts();

  let first = Arc::new(Mutex::new(None));
  let second = Arc::new(Mutex::new(None));
  let address = Address::new(1u64).under(1u64);
  producer
    .reserve(&address, Priority::Interactive)
    .await
    .unwrap()
    .send("hello", Reply(Arc::clone(&first)))
    .unwrap();
  producer
    .reserve(&address.clone().ending(), Priority::Interactive)
    .await
    .unwrap()
    .send("world", Reply(Arc::clone(&second)))
    .unwrap();

  drop(producer);
  let report = team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  assert_eq!(report.detached(), 0);
  assert!(matches!(&*first.lock().unwrap(), Some(Outcome::Answered(0))));
  assert!(matches!(&*second.lock().unwrap(), Some(Outcome::Answered(5))));
}
```

### Stopping a team

Stop a running team with `Team::shutdown`, passing either `Shutdown::Graceful(Deadline)` or
`Shutdown::Abort(Grace)`. A graceful stop serves what is queued and then runs `Work::finish` (or
`AsyncWork::finish`, `Pipelined::finish`, `AsyncPipelined::finish`) once for each open stream that
worked an item — or, in a pooled team, for each member that did — letting the body emit tail
outputs through `Tail` or `AsyncTail` with `Parent::is_tail` reading `true`. `Deadline::unlimited`
waits until done; `Deadline::after` turns the stop into an aborting stop once its time passes, with
an optional grace added by `Deadline::with_grace`. `Shutdown::Abort(Grace::after(..))` settles
queued items at once and waits its grace for turns in flight. `shutdown` returns a `ShutdownReport`
carrying `finished`, `detached`, and `count` per `OutcomeKind`.

### Reorder

Wrap a pooled team's downstream in `Reorder::new(window, inner)` (`Arrival` order) to deliver each
lane's outputs and `Downstream::settled` marks downstream in the order in which their items were
committed, lane by lane. Give each team a `Reorder` of its own, over clones of one inner downstream
where they share one. By default a panic of the inner downstream costs the one output it was called
for and does not close its lane; `Reorder::with_panic_limit` closes a lane after a run of
consecutive inner panics. Over a keyed or pipelined team, where each stream already keeps its own
order, `Reorder` passes straight through to its inner downstream.

### Requests

One team can ask another through `Service`, `Calls`, `Reply`, `Requests`, `Parts::with_service`,
and `Turn::request` (or `AsyncTurn::request` for task members). Wrap a service team's producer
with `Requests::over` and move it into the caller team's `Parts::with_service` with no spare
clone kept outside so the service team sees end of input when its callers stop. Teams must not
form a request cycle. `ServiceRequests<S>` and `ServiceReply<S>` name a service's `Requests` and
`Reply` by the service.

```rust
use core::{convert::Infallible, num::NonZeroUsize, time::Duration};

use resident::{
  Build, Calls, Deadline, Fault, Limit, Machine, Member, Parts, Priority, Reply, Requests,
  Service, ServiceReply, Shutdown, TeamOptions, Turn, Unbuilt, Width, Work,
  fairlane::{self, LaneOptions},
  pooled,
  runtime::RuntimeLite,
};

#[derive(Clone, Copy)]
struct AddOne;

impl Service for AddOne {
  type Request = u64;
  type Response = u64;
  type Error = &'static str;
  type Fault = &'static str;
  type Lane = Priority;
}

struct AddOneSvc;

impl Work for AddOneSvc {
  type Item = u64;
  type Output = Infallible;
  type Answer = Result<u64, &'static str>;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    for (at, &item) in turn.items().iter().enumerate() {
      let _ = turn.answer(at, Ok(item + 1));
    }
    Ok(())
  }
}

struct AddOneBuild;

impl Build for AddOneBuild {
  type State = AddOneSvc;
  type Error = &'static str;

  fn build(&self, _: Member) -> Result<AddOneSvc, Unbuilt<&'static str>> {
    Ok(AddOneSvc)
  }
}

struct Caller;

impl Calls<AddOne> for Caller {}

impl Work for Caller {
  type Item = u64;
  type Output = Infallible;
  type Answer = Result<u64, &'static str>;
  type Fault = &'static str;
  type Stream = ();

  fn work(
    &mut self,
    _: &mut (),
    turn: &mut Turn<'_, Self>,
  ) -> Result<(), Fault<&'static str>> {
    for (at, &item) in turn.items().iter().enumerate() {
      let answer = match turn.request(AddOne, Priority::Interactive, item) {
        Ok(value) => Ok(value),
        Err(_) => Err("service request did not succeed"),
      };
      let _ = turn.answer(at, answer);
    }
    Ok(())
  }
}

struct CallerBuild;

impl Build for CallerBuild {
  type State = Caller;
  type Error = &'static str;

  fn build(&self, _: Member) -> Result<Caller, Unbuilt<&'static str>> {
    Ok(Caller)
  }
}

async fn run_requests<R: RuntimeLite + Clone>(runtime: R) {
  let lanes = fairlane::Options::<Priority>::from_fn(|_| {
    LaneOptions::new(NonZeroUsize::new(16).unwrap())
  });
  let machine = Machine::probe();

  let svc_opts = pooled::Options::new(
    TeamOptions::new(
      "add-one",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::After(Duration::from_secs(30)),
      Limit::After(Duration::from_secs(30)),
    ),
    lanes.clone(),
  )
  .resolve(&machine)
  .unwrap();
  let (svc_team, svc_producer) = pooled::threads::<_, _, ServiceReply<AddOne>, _, _, _>(
    runtime.clone(),
    svc_opts,
    Parts::new(AddOneBuild, (), ()),
  )
  .await
  .unwrap()
  .into_parts();

  let caller_opts = pooled::Options::new(
    TeamOptions::new(
      "caller",
      Width::Fixed(NonZeroUsize::MIN),
      Limit::After(Duration::from_secs(30)),
      Limit::After(Duration::from_secs(30)),
    ),
    lanes,
  )
  .resolve(&machine)
  .unwrap();
  let (caller_team, caller_producer) =
    pooled::threads::<_, _, Reply<u64, &'static str, &'static str>, _, _, _>(
      runtime,
      caller_opts,
      Parts::new(CallerBuild, (), ()).with_service(AddOne, Requests::over(svc_producer)),
    )
    .await
    .unwrap()
    .into_parts();

  let requests = Requests::over(caller_producer);
  let answer = requests.call(Priority::Interactive, 41).await.unwrap();
  assert_eq!(answer, 42);

  drop(requests);
  let _ = caller_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
  let _ = svc_team
    .shutdown(Shutdown::Graceful(Deadline::unlimited()))
    .await;
}
```

### Caller code

A team runs your code inside its own work: a body, a claim, a downstream, an observer, a waker, and
the drop of every value of yours that it holds. It writes its own words first, holds none of its
locks meanwhile, and catches a panic. In return, that code never waits for the team's further
progress. The crate's documentation has the whole contract, under *Caller code*.

## Features

| Feature | Default | What it adds |
| --- | --- | --- |
| `tokio` | no | The runtime 0.1 is tested on: `resident::runtime::TokioRuntime` |
| `serde` | no | `Serialize` and `Deserialize` for the options, `TeamOptions` and each kind's `Options`, in JSON, YAML or TOML. A `Limit` is its one string: `unlimited`, or a duration in `jiff`'s friendly format |
| `replay` | no | `replay::Tape` and `replay::Replay`, attached through `Parts::with_tape`: records one team's supervisor launch and inputs, serializes them with `serde`, and replays them through the supervisor |
| `test-util` | no | The `test_util` module (`Gate`, `Stepper`, `Script`, `Scripted`, `ScriptedBuild`, `Recorder`), `Parts::with_clock`, and `Parts::with_stepper`. It turns on `tokio` |
| `tracing` | no | Each of a team's events is told to the process's `tracing` subscriber too, under a span `team` with the team's label |
| `loom` | no | Builds `fairlane` on loom, for the models. It takes effect only under `--cfg loom` |

The crate is std-only: it starts threads, so it has no `alloc` or `no_std` tier. The minimum
supported Rust version is 1.100 (`packvec`'s floor).

#### License

`resident` is under the terms of both the MIT license and the
Apache License (Version 2.0).

See [LICENSE-APACHE](LICENSE-APACHE), [LICENSE-MIT](LICENSE-MIT) for details.

Copyright (c) 2026 Al Liu.

[Github-url]: https://github.com/al8n/resident/
[CI-url]: https://github.com/al8n/resident/actions/workflows/ci.yml
[doc-url]: https://docs.rs/resident
[crates-url]: https://crates.io/crates/resident
[codecov-url]: https://app.codecov.io/gh/al8n/resident/
