use std::{collections::BTreeMap, sync::Arc};

pub fn capture_stage_events(run: impl FnOnce()) -> Vec<BTreeMap<String, String>> {
    use std::sync::Mutex as StdMutex;
    use tracing::Metadata;
    use tracing::field::{Field, Visit};
    use tracing::subscriber::Interest;
    use tracing::{Event, Subscriber};

    #[derive(Default)]
    struct Recorded {
        fields: BTreeMap<String, String>,
    }
    impl Visit for Recorded {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.fields
                .insert(field.name().to_owned(), format!("{value:?}"));
        }
        fn record_str(&mut self, field: &Field, value: &str) {
            self.fields
                .insert(field.name().to_owned(), value.to_owned());
        }
        fn record_u64(&mut self, field: &Field, value: u64) {
            self.fields
                .insert(field.name().to_owned(), value.to_string());
        }
        fn record_i64(&mut self, field: &Field, value: i64) {
            self.fields
                .insert(field.name().to_owned(), value.to_string());
        }
    }
    struct Capture(Arc<StdMutex<Vec<BTreeMap<String, String>>>>);
    impl Subscriber for Capture {
        fn enabled(&self, meta: &Metadata<'_>) -> bool {
            meta.target() == "weft.ingest"
        }
        fn register_callsite(&self, meta: &'static Metadata<'static>) -> Interest {
            if meta.target() == "weft.ingest" {
                Interest::always()
            } else {
                Interest::never()
            }
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &Event<'_>) {
            let mut rec = Recorded::default();
            event.record(&mut rec);
            self.0.lock().unwrap().push(rec.fields);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    let captured = Arc::new(StdMutex::new(Vec::new()));
    let subscriber = Capture(captured.clone());
    tracing::subscriber::with_default(subscriber, run);
    captured.lock().unwrap().clone()
}
