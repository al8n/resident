//! A `tracing` subscriber by hand, for one thread.

use core::{
  fmt::{self, Write as _},
  sync::atomic::{AtomicU64, Ordering},
};
use std::sync::{Arc, LazyLock, Mutex};

use tracing::{
  Dispatch, Metadata, Subscriber,
  field::{Field, Visit},
  span::{Attributes, Id, Record},
  subscriber::NoSubscriber,
};

/// What a subscriber heard, in order, and the span that is entered.
#[derive(Default)]
pub(crate) struct Heard {
  lines: Mutex<Vec<String>>,
  pub(crate) entered: AtomicU64,
  spans: AtomicU64,
}

impl Heard {
  /// The lines so far, which are gone from here.
  pub(crate) fn take(&self) -> Vec<String> {
    std::mem::take(&mut *self.lines.lock().unwrap())
  }

  fn write(&self, line: String) {
    self.lines.lock().unwrap().push(line);
  }
}

/// What another party's code does where it is called.
pub(crate) type Act = Box<dyn Fn() + Send + Sync>;

/// A subscriber by hand: it writes a line for each span, each event and each close, and does its act
/// for each of its calls.
pub(crate) struct Listener {
  pub(crate) heard: Arc<Heard>,
  pub(crate) on_span: Act,
  pub(crate) on_event: Act,
  pub(crate) on_enter: Act,
  pub(crate) on_exit: Act,
  pub(crate) on_close: Act,
}

impl Listener {
  /// One that writes into `heard`, and does nothing else.
  pub(crate) fn new(heard: &Arc<Heard>) -> Self {
    // While a process has one subscriber alone, `tracing` asks the thread that meets a callsite
    // first, and no other, whether anybody wants it: a thread with none would turn it off for all.
    static SECOND: LazyLock<Dispatch> = LazyLock::new(|| Dispatch::new(NoSubscriber::new()));
    LazyLock::force(&SECOND);
    Self {
      heard: Arc::clone(heard),
      on_span: Box::new(|| {}),
      on_event: Box::new(|| {}),
      on_enter: Box::new(|| {}),
      on_exit: Box::new(|| {}),
      on_close: Box::new(|| {}),
    }
  }
}

/// A visitor that writes each field as `name=text`.
struct Fields(String);

impl Visit for Fields {
  fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
    write!(self.0, " {}={value:?}", field.name()).unwrap();
  }
}

impl Subscriber for Listener {
  fn enabled(&self, _: &Metadata<'_>) -> bool {
    true
  }

  fn new_span(&self, span: &Attributes<'_>) -> Id {
    (self.on_span)();
    let mut fields = Fields(String::new());
    span.record(&mut fields);
    let meta = span.metadata();
    self.heard.write(format!(
      "span {} {} {} root={}{}",
      meta.level(),
      meta.target(),
      meta.name(),
      span.is_root(),
      fields.0
    ));
    Id::from_u64(self.heard.spans.fetch_add(1, Ordering::SeqCst) + 1)
  }

  fn record(&self, _: &Id, _: &Record<'_>) {}

  fn record_follows_from(&self, _: &Id, _: &Id) {}

  fn event(&self, event: &tracing::Event<'_>) {
    let mut fields = Fields(String::new());
    event.record(&mut fields);
    let meta = event.metadata();
    self.heard.write(format!(
      "event {} {} in={}{}",
      meta.level(),
      meta.target(),
      self.heard.entered.load(Ordering::SeqCst),
      fields.0
    ));
    (self.on_event)();
  }

  fn enter(&self, span: &Id) {
    (self.on_enter)();
    self.heard.entered.store(span.into_u64(), Ordering::SeqCst);
  }

  fn exit(&self, _: &Id) {
    self.heard.entered.store(0, Ordering::SeqCst);
    (self.on_exit)();
  }

  fn try_close(&self, _: Id) -> bool {
    self.heard.write("close".to_owned());
    (self.on_close)();
    true
  }
}
