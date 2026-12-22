//! Decisions use archive entry numbers scoped to a single pinned source.
//! Bytes, parser handles, index data and actual media leases stay in the driver.
use crate::*;
use rust_state::{Context, Feature, Input, TaskId};
use std::collections::{BTreeSet, VecDeque};
use weft_media::{MediaError, WorkPriority};

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Reader {
    source_generation: u64,
    pub reader: ReaderState,
    pub turn: Turn,
    pub strip_count: usize,
    jobs: BTreeSet<TaskId>,
    cache: VecDeque<(u32, u64)>,
    pub cleanup_error: Option<ArchiveError>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Intent {
    Indexed(u32),
    Layout(ReadingMode, ReadingDirection),
    GoTo(u32),
    Turn(Turn),
    Strip(u32, usize),
    Read {
        entry: u32,
        bytes: u64,
        availability: PageAvailability,
        priority: WorkPriority,
        valid_cache: bool,
    },
    Clear,
    CleanupFailed,
    Close,
    Drained(TaskId),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Read {
    pub source_generation: u64,
    pub generation: u64,
    pub entry: u32,
    pub bytes: u64,
    pub priority: WorkPriority,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Reply {
    pub read: Read,
    pub cache: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Fact {
    Hit(u32),
    Evict(u32),
    Rejected(ArchiveError),
}
pub(crate) type Decisions<'a> = Context<'a, Read, Fact>;

impl Feature for Reader {
    const SCHEMA: &'static str = "weft.archive.reader.v1";
    type Intent = Intent;
    type Work = Read;
    type ExpectedReply = Read;
    type Reply = Reply;
    type Fact = Fact;
    type Metric = std::convert::Infallible;
    type View = ReaderState;

    fn expected(read: &Read) -> Read {
        *read
    }

    fn accepts(&self, id: TaskId, expected: &Read, reply: &Reply) -> bool {
        expected == &reply.read
            && self.jobs.contains(&id)
            && self.source_generation == expected.source_generation
            && self.reader.generation == expected.generation
            && self.ensure_open().is_ok()
    }

    fn view(&self) -> ReaderState {
        self.reader.clone()
    }

    fn reduce(&mut self, input: &Input<Intent, Reply>, cx: &mut Decisions<'_>) {
        if let Err(error) = self.apply(input, cx) {
            cx.fact(Fact::Rejected(error));
        }
    }

    fn check(&self) -> Result<(), &'static str> {
        if self.jobs.len() > MAX_PAGE_JOBS {
            return Err("archive.jobs");
        }
        if self.cache.len() > MAX_CACHE_PAGES
            || self.cache.iter().map(|(_, len)| len).sum::<u64>() > MAX_CACHE_BYTES
            || self
                .cache
                .iter()
                .map(|(entry, _)| entry)
                .collect::<BTreeSet<_>>()
                .len()
                != self.cache.len()
            || (self.reader.closed && !self.cache.is_empty())
        {
            return Err("archive.cache");
        }
        if self
            .reader
            .visible
            .iter()
            .chain(&self.reader.prefetch)
            .any(|&rank| rank >= self.reader.page_count)
        {
            return Err("archive.window");
        }
        Ok(())
    }
}

impl Reader {
    pub fn new(source_generation: u64) -> Self {
        Self {
            source_generation,
            reader: ReaderState {
                generation: 1,
                ..Default::default()
            },
            turn: Turn::Forward,
            strip_count: 1,
            jobs: BTreeSet::new(),
            cache: VecDeque::new(),
            cleanup_error: None,
        }
    }

    pub fn ensure_open(&self) -> ArchiveResult<()> {
        if self.reader.closed {
            Err(MediaError::Closed.into())
        } else if let Some(error) = &self.cleanup_error {
            Err(error.clone())
        } else {
            Ok(())
        }
    }

    pub fn ensure_generation(&self, generation: u64) -> ArchiveResult<()> {
        self.ensure_open()?;
        if self.reader.generation != generation {
            return Err(MediaError::Stale.into());
        }
        Ok(())
    }

    pub fn drained(&self) -> bool {
        self.reader.closed && self.jobs.is_empty()
    }

    pub fn withdraw(&self, cx: &mut Decisions<'_>) {
        for &id in &self.jobs {
            cx.drain(id);
        }
    }

    fn apply(&mut self, input: &Input<Intent, Reply>, cx: &mut Decisions<'_>) -> ArchiveResult<()> {
        let intent = match input {
            Input::Receive { id, reply } => {
                self.jobs.remove(id);
                if reply.cache {
                    self.evict_entry(reply.read.entry, cx);
                    self.make_room(reply.read.bytes, cx);
                    self.cache.push_back((reply.read.entry, reply.read.bytes));
                }
                return Ok(());
            }
            Input::Send(intent) => intent,
        };
        match *intent {
            Intent::Drained(id) => {
                if cx.drained(id) {
                    self.jobs.remove(&id);
                }
            }
            Intent::CleanupFailed => {
                self.cleanup_error.get_or_insert(ArchiveError::Worker);
                self.withdraw(cx);
            }
            Intent::Close => {
                self.reader.closed = true;
                self.withdraw(cx);
                self.clear(cx);
            }
            Intent::Clear => self.clear(cx),
            Intent::Read {
                entry,
                bytes,
                availability,
                priority,
                valid_cache,
            } => {
                self.ensure_open()?;
                match availability {
                    PageAvailability::Readable if bytes <= MAX_PAGE_BYTES => {}
                    PageAvailability::Encrypted => return Err(ArchiveError::Encrypted),
                    PageAvailability::UnsupportedCompression => {
                        return Err(ArchiveError::Unsupported);
                    }
                    PageAvailability::TooLarge | PageAvailability::Readable => {
                        return Err(ArchiveError::Limit(Limit::PageBytes));
                    }
                }
                if let Some(position) = self.cache.iter().position(|&(key, _)| key == entry) {
                    let cached = self.cache.remove(position).ok_or(ArchiveError::Worker)?;
                    if valid_cache && cached.1 == bytes {
                        self.cache.push_back(cached);
                        cx.fact(Fact::Hit(entry));
                        return Ok(());
                    }
                    // A completed but abandoned page can have a cancelled lease.
                    cx.fact(Fact::Evict(entry));
                }
                if self.jobs.len() >= MAX_PAGE_JOBS
                    || (priority == WorkPriority::AdjacentPrefetch && !self.jobs.is_empty())
                {
                    return Err(MediaError::Busy.into());
                }
                self.make_room(bytes, cx);
                let id = cx.run(Read {
                    source_generation: self.source_generation,
                    generation: self.reader.generation,
                    entry,
                    bytes,
                    priority,
                });
                self.jobs.insert(id);
            }
            Intent::Indexed(count) => {
                self.ensure_open()?;
                self.reader.page_count = count;
                self.update_window();
            }
            Intent::Layout(mode, direction) => self.set_layout(mode, direction, cx)?,
            Intent::GoTo(first) => self.go_to(first, cx)?,
            Intent::Turn(direction) => self.turn(direction, cx)?,
            Intent::Strip(first, count) => self.set_strip_window(first, count, cx)?,
        }
        Ok(())
    }

    fn evict_entry(&mut self, entry: u32, cx: &mut Decisions<'_>) {
        if let Some(i) = self.cache.iter().position(|&(key, _)| key == entry) {
            self.cache.remove(i);
            cx.fact(Fact::Evict(entry));
        }
    }

    fn make_room(&mut self, bytes: u64, cx: &mut Decisions<'_>) {
        while self.cache.len() >= MAX_CACHE_PAGES
            || self.cache.iter().map(|(_, len)| len).sum::<u64>() + bytes > MAX_CACHE_BYTES
        {
            let Some((entry, _)) = self.cache.pop_front() else {
                break;
            };
            cx.fact(Fact::Evict(entry));
        }
    }

    fn clear(&mut self, cx: &mut Decisions<'_>) {
        for (entry, _) in self.cache.drain(..) {
            cx.fact(Fact::Evict(entry));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_state::{Admission, Effect, Recorder};
    use std::num::NonZeroUsize;

    fn reader() -> Recorder<Reader> {
        let mut tape = Recorder::new(Reader::new(7), NonZeroUsize::new(48).unwrap());
        assert_eq!(tape.send(Intent::Indexed(6)).view.visible, [0]);
        tape
    }

    fn request(entry: u32, valid_cache: bool) -> Intent {
        Intent::Read {
            entry,
            bytes: 512,
            availability: PageAvailability::Readable,
            priority: WorkPriority::Visible,
            valid_cache,
        }
    }

    fn start(tape: &mut Recorder<Reader>, entry: u32, generation: u64) -> (TaskId, Reply) {
        let decision = tape.send(request(entry, false));
        let [Effect::Run { id, work }] = decision.step.effects.as_slice() else {
            panic!("expected one page job")
        };
        let read = Read {
            source_generation: 7,
            generation,
            entry,
            bytes: 512,
            priority: WorkPriority::Visible,
        };
        assert_eq!(work, &read);
        (*id, Reply { read, cache: true })
    }

    #[test]
    fn wrong_receipts_and_navigation_cannot_reuse_slots_before_drain() {
        let mut tape = reader();
        let (a, first) = start(&mut tape, 5, 1);
        let (b, second) = start(&mut tape, 4, 1);
        let busy = [Fact::Rejected(ArchiveError::Media(MediaError::Busy))];
        assert_eq!(tape.send(request(3, false)).step.facts, busy);
        let mut wrong_source = first.clone();
        wrong_source.read.source_generation += 1;
        for wrong in [wrong_source, second.clone()] {
            assert_eq!(
                tape.receive(a, wrong).step.admission,
                Admission::InvalidReply
            );
        }
        assert_eq!(tape.store().pending().len(), 2);
        let moved = tape.send(Intent::GoTo(3));
        assert_eq!(moved.view.generation, 2);
        assert_eq!(moved.view.visible, [3]);
        assert_eq!(
            moved.step.effects,
            [Effect::Cancel { id: a }, Effect::Cancel { id: b }]
        );
        assert_eq!(tape.receive(a, first).step.admission, Admission::Stale);
        assert_eq!(tape.store().draining().len(), 2);
        assert_eq!(tape.send(request(3, false)).step.facts, busy);
        for _ in 0..2 {
            assert!(tape.send(Intent::Drained(a)).step.effects.is_empty());
        }
        let (c, replacement) = start(&mut tape, 3, 2);
        assert_eq!(tape.send(request(2, false)).step.facts, busy);
        assert_eq!(tape.receive(b, second).step.admission, Admission::Stale);
        assert_eq!(
            tape.receive(c, replacement).step.admission,
            Admission::Applied
        );
        assert_eq!(tape.send(Intent::Close).step.facts, [Fact::Evict(3)]);
        assert!(!tape.state().drained());
        let _ = tape.send(Intent::Drained(b));
        assert!(tape.store().pending().is_empty() && tape.store().draining().is_empty());
        assert!(tape.finish().replay().unwrap().drained());
    }

    #[test]
    fn hits_refresh_lru_but_cancelled_leases_require_new_work() {
        let mut tape = reader();
        for entry in 0..4 {
            let (id, reply) = start(&mut tape, entry, 1);
            assert_eq!(tape.receive(id, reply).step.admission, Admission::Applied);
        }
        let hit = tape.send(request(0, true));
        assert_eq!(hit.step.facts, [Fact::Hit(0)]);
        assert!(hit.step.effects.is_empty());
        let next = tape.send(request(4, false));
        assert_eq!(next.step.facts, [Fact::Evict(1)]);
        let [Effect::Run { id: a, .. }] = next.step.effects.as_slice() else {
            panic!("expected cache miss")
        };
        let expired = tape.send(request(0, false));
        assert_eq!(expired.step.facts, [Fact::Evict(0)]);
        let [Effect::Run { id: b, .. }] = expired.step.effects.as_slice() else {
            panic!("expired lease was reused")
        };
        assert_eq!(tape.send(request(2, true)).step.facts, [Fact::Hit(2)]);
        let failed = tape.send(Intent::CleanupFailed);
        assert_eq!(
            failed.step.effects,
            [Effect::Cancel { id: *a }, Effect::Cancel { id: *b }]
        );
        assert_eq!(
            tape.send(request(2, true)).step.facts,
            [Fact::Rejected(ArchiveError::Worker)]
        );
        let _ = tape.send(Intent::Close);
        for &id in [a, b] {
            let _ = tape.send(Intent::Drained(id));
        }
        let closed = tape.finish().replay().unwrap();
        assert!(closed.drained());
        assert_eq!(closed.cleanup_error, Some(ArchiveError::Worker));
        assert!(closed.cache.is_empty());
    }
}
