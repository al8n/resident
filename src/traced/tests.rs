use core::{
  any::Any,
  num::NonZeroUsize,
  panic::AssertUnwindSafe,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::catch_unwind,
  sync::{Arc, Mutex},
};

use packvec::Utf8Bytes;
use tracing::subscriber::with_default;

use super::Traced;
use crate::{
  catch::{Payloads, dispose, message},
  event::{
    Built, CallbackKind, CallbackPanic, Death, DeathCause, Defect, Event, Loss, LossKind,
    LossReport, Observer, Reassignment, Retirement, RetirementCause, ShutdownReport, Stall, Watch,
    tell, tell_keeping,
  },
  fixtures::{DropsWith, LABEL, listener::Act, listener::Heard, listener::Listener},
  member::{Generation, Member, MemberIndex},
  options::{Limit, TeamOptions, Width},
  outcome::OutcomeKind,
};

/// A payload whose drop is counted in `drops`, and then panics where it is `armed`.
fn payload(drops: &Arc<AtomicUsize>, armed: bool) -> Option<Box<dyn Any + Send>> {
  let drops = Arc::clone(drops);
  Some(Box::new(DropsWith::new(move || {
    drops.fetch_add(1, Ordering::SeqCst);
    assert!(!armed, "a payload's own drop");
  })))
}

/// Two payloads that travel as one are let go one by one: by [`dispose`], and by a plain drop under
/// one catch, which is how a guard lets a payload go. The first pair, of which one drop alone
/// panics, shows that no panic leaves the pair's drop; where both do, one that left it would abort.
#[test]
fn two_payloads_whose_drops_panic_are_let_go_one_by_one() {
  let drops = Arc::new(AtomicUsize::new(0));
  let one = Payloads([payload(&drops, true), None, payload(&drops, false)]);
  assert!(catch_unwind(AssertUnwindSafe(move || drop(one))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 2);

  let two: Box<dyn Any + Send> = Box::new(Payloads([
    payload(&drops, true),
    None,
    payload(&drops, true),
  ]));
  assert!(catch_unwind(AssertUnwindSafe(move || drop(two))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 4);

  dispose(Box::new(Payloads([
    payload(&drops, true),
    None,
    payload(&drops, true),
  ])));
  assert_eq!(drops.load(Ordering::SeqCst), 6);
}

/// The laws run beside one another, on threads that have no subscriber: one that meets a callsite
/// first keeps no listener from hearing it.
#[test]
fn a_listener_hears_a_callsite_that_another_thread_met_first() {
  let say = || tracing::error!("a word");
  let heard = Arc::new(Heard::default());
  with_default(Listener::new(&heard), || {
    std::thread::spawn(say).join().unwrap();
    say();
  });
  assert_eq!(heard.take().len(), 1);
}

/// An observer whose own drop panics where it is `armed`.
struct Goes {
  _payload: Option<Box<dyn Any + Send>>,
}

// The payload is never shared: it is dropped alone.
impl Observer for Mutex<Goes> {}

/// The span is closed before the observer goes, and what its close panics with leaves no drop:
/// first beside an observer that goes quietly, then beside one whose own drop panics, which alone
/// unwinds.
#[test]
fn a_span_whose_close_panics_goes_before_the_observer() {
  let heard = Arc::new(Heard::default());
  let drops = Arc::new(AtomicUsize::new(0));
  let traced = |armed| {
    let listener = Listener {
      on_close: Box::new(|| panic!("a close")),
      ..Listener::new(&heard)
    };
    with_default(listener, || {
      Traced::new(
        Mutex::new(Goes {
          _payload: payload(&drops, armed),
        }),
        LABEL,
      )
    })
  };

  let quiet = traced(false);
  assert!(catch_unwind(AssertUnwindSafe(move || drop(quiet))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);

  let armed = traced(true);
  let panicked = catch_unwind(AssertUnwindSafe(move || drop(armed))).unwrap_err();
  assert_eq!(message(&*panicked), "a payload's own drop");
  assert_eq!(drops.load(Ordering::SeqCst), 2);
  let closes = heard.take().iter().filter(|line| *line == "close").count();
  assert_eq!(closes, 2);
}

/// An observer that keeps each event's `Debug`, and then does its act.
struct Notes {
  lines: Arc<Mutex<Vec<String>>>,
  act: Act,
}

impl Observer for Notes {
  fn observe(&self, event: &Event) {
    self.lines.lock().unwrap().push(format!("{event:?}"));
    (self.act)();
  }
}

/// The team's span is a root, whatever span its launch runs in, and is entered for the event alone.
#[test]
fn an_event_is_inside_its_teams_span() {
  let heard = Arc::new(Heard::default());
  with_default(Listener::new(&heard), || {
    let outer = tracing::error_span!("outer");
    let traced = outer.in_scope(|| Traced::new((), LABEL));
    tell(&traced, &Event::Defect(Defect::new("a defect")));
    assert_eq!(heard.entered.load(Ordering::SeqCst), 0);
  });
  assert_eq!(
    heard.take()[1..3],
    [
      "span ERROR resident team root=true label=\"decode\"",
      "event ERROR resident in=2 message=a defect of the crate's own event=\"defect\" \
       what=\"a defect\"",
    ]
  );
}

/// Both panic: the teller gets one payload, which holds the two, and is told the subscriber's
/// words. Neither is dropped before the teller's list is.
#[test]
fn two_panics_of_one_telling_are_both_kept() {
  let told = |subscriber: Act, observer: Act| {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let mut payloads = Vec::new();
    let listener = Listener {
      on_event: subscriber,
      ..Listener::new(&Arc::default())
    };
    with_default(listener, || {
      let notes = Notes {
        lines: Arc::clone(&lines),
        act: observer,
      };
      let defect = Event::Defect(Defect::new("a defect"));
      tell_keeping(&Traced::new(notes, LABEL), &defect, &mut payloads);
    });
    // One for the event, and one for the telling of its panic.
    assert_eq!(payloads.len(), 2);
    assert!(payloads.iter().all(|payload| payload.is::<Payloads>()));
    (std::mem::take(&mut *lines.lock().unwrap()), payloads)
  };

  let (lines, payloads) = told(
    Box::new(|| panic!("the subscriber")),
    Box::new(|| panic!("the observer")),
  );
  let panicked = CallbackPanic::new(
    CallbackKind::Observe,
    Utf8Bytes::from_static("the subscriber"),
  );
  assert_eq!(lines[1], format!("{:?}", Event::CallbackPanicked(panicked)));
  let several = payloads[0].downcast_ref::<Payloads>().expect("read above");
  let words: Vec<Utf8Bytes> = several
    .0
    .iter()
    .flatten()
    .map(|payload| message(&**payload))
    .collect();
  assert_eq!(words, ["the subscriber", "the observer"]);

  let drops = Arc::new(AtomicUsize::new(0));
  let throws = || -> Act {
    let drops = Arc::clone(&drops);
    Box::new(move || {
      if let Some(payload) = payload(&drops, false) {
        std::panic::resume_unwind(payload);
      }
    })
  };
  let (_, payloads) = told(throws(), throws());
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  drop(payloads);
  assert_eq!(drops.load(Ordering::SeqCst), 4);
}

/// There is no span then, and the observer is told why behind the team's first event. A team that
/// says nothing lets the payload go under a catch.
#[test]
fn a_span_that_cannot_be_made_is_told_behind_the_first_event() {
  let heard = Arc::new(Heard::default());
  let lines = Arc::new(Mutex::new(Vec::new()));
  let listener = Listener {
    on_span: Box::new(|| panic!("no span is made")),
    ..Listener::new(&heard)
  };
  let events = [
    Event::Defect(Defect::new("the first")),
    Event::Defect(Defect::new("the second")),
  ];
  with_default(listener, || {
    let notes = Notes {
      lines: Arc::clone(&lines),
      act: Box::new(|| {}),
    };
    let traced = Traced::new(notes, LABEL);
    for event in &events {
      tell(&traced, event);
    }
  });
  let reason = Utf8Bytes::from_static("no span is made");
  let panicked = Event::CallbackPanicked(CallbackPanic::new(CallbackKind::Observe, reason));
  let [first, second] = &events;
  assert_eq!(
    *lines.lock().unwrap(),
    [first, &panicked, second].map(|event| format!("{event:?}"))
  );
  let heard = heard.take();
  assert_eq!(heard.len(), 3);
  assert!(heard.iter().all(|line| line.contains(" resident in=0 ")));

  let drops = Arc::new(AtomicUsize::new(0));
  let throws = {
    let drops = Arc::clone(&drops);
    move || {
      if let Some(payload) = payload(&drops, true) {
        std::panic::resume_unwind(payload);
      }
    }
  };
  let listener = Listener {
    on_span: Box::new(throws),
    ..Listener::new(&Arc::default())
  };
  let silent = with_default(listener, || Traced::new((), LABEL));
  assert_eq!(drops.load(Ordering::SeqCst), 0);
  assert!(catch_unwind(AssertUnwindSafe(move || drop(silent))).is_ok());
  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

/// The span is the launch's subscriber's, and an event is told to the one that is current where it
/// is told: a first that panics as its span is entered keeps no event from a second.
#[test]
fn a_span_that_cannot_be_entered_keeps_no_event_from_the_subscriber() {
  let lines = Arc::new(Mutex::new(Vec::new()));
  let launch = Listener {
    on_enter: Box::new(|| panic!("the entry")),
    ..Listener::new(&Arc::default())
  };
  let notes = Notes {
    lines: Arc::clone(&lines),
    act: Box::new(|| {}),
  };
  let traced = with_default(launch, || Traced::new(notes, LABEL));
  let defect = Event::Defect(Defect::new("a defect"));
  let heard = Arc::new(Heard::default());
  with_default(Listener::new(&heard), || tell(&traced, &defect));

  let written = heard.take();
  assert_eq!(written.len(), 2, "{written:?}");
  assert!(written[0].starts_with("event ERROR resident in=0 "));
  assert!(written[1].contains("event=\"callback_panicked\" call=Observe reason=the entry"));
  let reason = Utf8Bytes::from_static("the entry");
  let panicked = Event::CallbackPanicked(CallbackPanic::new(CallbackKind::Observe, reason));
  assert_eq!(
    *lines.lock().unwrap(),
    [&defect, &panicked].map(|event| format!("{event:?}"))
  );
}

/// The team's span may hold the launch's subscriber last: one whose close panics goes outside of
/// that unwind all the same, where its own drop may panic too.
#[test]
fn a_subscriber_that_its_span_held_last_goes_in_no_unwind() {
  let goes = |armed: bool| {
    let unwinds = Arc::new(Mutex::new(Vec::new()));
    let says = Arc::clone(&unwinds);
    let held = Mutex::new(DropsWith::new(move || {
      says.lock().unwrap().push(std::thread::panicking());
      assert!(!armed, "a subscriber's own drop");
    }));
    let listener = Listener {
      on_close: Box::new(move || {
        let _held = &held;
        panic!("a close");
      }),
      ..Listener::new(&Arc::default())
    };
    let traced = with_default(listener, || Traced::new((), LABEL));
    assert!(unwinds.lock().unwrap().is_empty(), "its span holds it");
    assert!(catch_unwind(AssertUnwindSafe(move || drop(traced))).is_ok());
    std::mem::take(&mut *unwinds.lock().unwrap())
  };
  assert_eq!(goes(false), [false]);
  assert_eq!(goes(true), [false]);
}

/// What the subscriber writes of each event, one after another, of a team on one thread.
fn lines_of(events: &[Event]) -> Vec<String> {
  let heard = Arc::new(Heard::default());
  with_default(Listener::new(&heard), || {
    let traced = Traced::new((), LABEL);
    heard.take();
    for event in events {
      tell(&traced, event);
    }
    // Read here: the span's close, as `traced` goes, writes a line too.
    heard.take()
  })
}

/// Every event: its level, its message, and each of its fields with its value.
#[test]
fn each_event_has_its_level_and_its_fields() {
  let member = Member::new(MemberIndex::new(1), Generation::new(2));
  let (silence, busy) = (Duration::from_millis(1500), Duration::from_micros(2999));
  let options = TeamOptions::new(
    LABEL,
    Width::Fixed(NonZeroUsize::MIN),
    Limit::After(Duration::from_secs(30)),
    Limit::Unlimited,
  );
  let watch = Watch::new(
    options.stall_timeout().effective(),
    options.build_timeout().effective(),
  );
  let loss = Loss::new(
    Utf8Bytes::from_static(LABEL),
    member,
    LossKind::Panicked,
    3,
    Utf8Bytes::from_static("a text"),
  );
  let (watched, lost) = (watch.to_string(), loss.to_string());
  let lines = lines_of(&[
    Event::Watched(watch),
    Event::Built(Built::new(member, silence)),
    Event::Lost(LossReport::new(loss, 4, fairlane::Moment::from_nanos(0))),
    Event::Retired(Retirement::new(
      member,
      RetirementCause::Never(Utf8Bytes::from_static("a text")),
    )),
    Event::Slow(Stall::starved(member, silence, busy, 3)),
    Event::OutOfService(Stall::in_poll(member, Duration::MAX, busy, 3)),
    Event::Reassigned(Reassignment::new(member, 5, 6)),
    Event::Died(Death::new(member, DeathCause::Downstream)),
    Event::Detached(member),
    Event::CallbackPanicked(CallbackPanic::new(
      CallbackKind::Mark,
      Utf8Bytes::from_static("a text"),
    )),
    Event::Defect(Defect::new("a text")),
    Event::Stopped(ShutdownReport::new(7, 8, [0; OutcomeKind::COUNT])),
  ]);
  let written: Vec<&str> = lines
    .iter()
    .map(|line| {
      line
        .strip_prefix("event ")
        .expect("each line is an event's")
    })
    .collect();
  let who = "member=1 generation=2";
  assert_eq!(
    written,
    [
      format!(
        "INFO resident in=1 message=the team watches its members event=\"watched\" \
         watch={watched}"
      ),
      format!(
        "DEBUG resident in=1 message=a member's state stands event=\"built\" {who} took_ms=1500"
      ),
      format!(
        "WARN resident in=1 message=a member's state was lost event=\"lost\" {who} \
         kind=Panicked in_hand=3 consecutive_losses=4 loss={lost}"
      ),
      format!(
        "WARN resident in=1 message=a member is not built again event=\"retired\" {who} \
         cause=Never(\"a text\")"
      ),
      format!(
        "WARN resident in=1 message=a member is slow event=\"slow\" {who} silence_ms=1500 \
         busy_ms=2 in_hand=3 starved=true in_poll=false"
      ),
      format!(
        "WARN resident in=1 message=a member was taken out of service event=\"out_of_service\" \
         {who} silence_ms={} busy_ms=2 in_hand=3 starved=false in_poll=true",
        u64::MAX
      ),
      format!(
        "DEBUG resident in=1 message=a lost member's streams were dealt with \
         event=\"reassigned\" {who} handed_off=5 displaced=6"
      ),
      format!("ERROR resident in=1 message=the team is dead event=\"died\" {who} cause=Downstream"),
      format!("WARN resident in=1 message=a thread was left behind event=\"detached\" {who}"),
      "WARN resident in=1 message=a call of the caller's panicked event=\"callback_panicked\" \
       call=Mark reason=a text"
        .to_owned(),
      "ERROR resident in=1 message=a defect of the crate's own event=\"defect\" what=\"a text\""
        .to_owned(),
      "INFO resident in=1 message=the team stopped event=\"stopped\" finished=7 detached=8"
        .to_owned(),
    ]
  );
}

/// A telling under a subscriber and an observer that do these acts: what each wrote.
fn told(on_event: Act, act: Act) -> (Vec<String>, Vec<String>) {
  let heard = Arc::new(Heard::default());
  let lines = Arc::new(Mutex::new(Vec::new()));
  let listener = Listener {
    on_event,
    ..Listener::new(&heard)
  };
  let heard = with_default(listener, || {
    let notes = Notes {
      lines: Arc::clone(&lines),
      act,
    };
    let traced = Traced::new(notes, LABEL);
    heard.take();
    tell(&traced, &Event::Defect(Defect::new("a defect")));
    // Read here: the span's close, as `traced` goes, writes a line too.
    heard.take()
  });
  let lines = std::mem::take(&mut *lines.lock().unwrap());
  (heard, lines)
}

#[test]
fn a_subscriber_that_panics_keeps_no_event_from_the_observer() {
  let (_, lines) = told(Box::new(|| panic!("the subscriber")), Box::new(|| {}));
  let panicked = CallbackPanic::new(
    CallbackKind::Observe,
    Utf8Bytes::from_static("the subscriber"),
  );
  assert_eq!(
    lines,
    [
      format!("{:?}", Event::Defect(Defect::new("a defect"))),
      format!("{:?}", Event::CallbackPanicked(panicked)),
    ]
  );
}

#[test]
fn an_observer_that_panics_keeps_no_event_from_the_subscriber() {
  let (heard, _) = told(Box::new(|| {}), Box::new(|| panic!("the observer")));
  assert_eq!(heard.len(), 2);
  assert!(heard[0].contains("event=\"defect\""));
  assert!(heard[1].contains("event=\"callback_panicked\" call=Observe reason=the observer"));
}

/// The span is left outside of any unwind: first by a subscriber that panics on the event alone,
/// and says as it hears of the leaving whether its thread unwinds; then by one that panics there
/// too, where an unwind would abort the process.
#[test]
fn a_span_is_never_left_in_an_unwind() {
  let telling = |on_exit: Act| {
    let lines = Arc::new(Mutex::new(Vec::new()));
    let listener = Listener {
      on_event: Box::new(|| panic!("the event")),
      on_exit,
      ..Listener::new(&Arc::default())
    };
    let notes = Notes {
      lines: Arc::clone(&lines),
      act: Box::new(|| {}),
    };
    with_default(listener, || {
      tell(
        &Traced::new(notes, LABEL),
        &Event::Defect(Defect::new("a defect")),
      )
    });
    std::mem::take(&mut *lines.lock().unwrap())
  };

  let unwinds = Arc::new(AtomicUsize::new(0));
  telling({
    let unwinds = Arc::clone(&unwinds);
    Box::new(move || {
      unwinds.fetch_add(usize::from(std::thread::panicking()), Ordering::SeqCst);
    })
  });
  assert_eq!(unwinds.load(Ordering::SeqCst), 0);

  let lines = telling(Box::new(|| panic!("the leaving")));
  let panicked = CallbackPanic::new(CallbackKind::Observe, Utf8Bytes::from_static("the event"));
  assert_eq!(
    lines,
    [
      format!("{:?}", Event::Defect(Defect::new("a defect"))),
      format!("{:?}", Event::CallbackPanicked(panicked)),
    ]
  );
}
