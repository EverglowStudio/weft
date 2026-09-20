use crate::{session::Core, *};
use weft_media::MediaError;

impl ArchiveSession {
    pub fn set_layout(
        &self,
        mode: ReadingMode,
        direction: ReadingDirection,
    ) -> ArchiveResult<ReaderState> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        if core.reader.mode != mode || core.reader.direction != direction {
            core.invalidate()?;
            core.reader.mode = mode;
            core.reader.direction = direction;
            core.update_window();
            self.shared.publish(&core);
        }
        Ok(core.reader.clone())
    }

    pub fn go_to(&self, first: u32) -> ArchiveResult<ReaderState> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        if first >= core.reader.page_count {
            return Err(ArchiveError::InvalidInput);
        }
        if first != core.reader.first {
            core.invalidate()?;
            core.turn = if first < core.reader.first {
                Turn::Backward
            } else {
                Turn::Forward
            };
            core.reader.first = first;
            core.update_window();
            self.shared.publish(&core);
        }
        Ok(core.reader.clone())
    }

    pub fn turn(&self, direction: Turn) -> ArchiveResult<ReaderState> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        let step = if core.reader.mode == ReadingMode::DoublePage {
            2
        } else {
            1
        };
        let first = match direction {
            Turn::Forward => core
                .reader
                .first
                .saturating_add(step)
                .min(core.reader.page_count.saturating_sub(1)),
            Turn::Backward => core.reader.first.saturating_sub(step),
        };
        if first != core.reader.first || direction != core.turn {
            core.invalidate()?;
            core.reader.first = first;
            core.turn = direction;
            core.update_window();
            self.shared.publish(&core);
        }
        Ok(core.reader.clone())
    }

    /// The host supplies only the measured visible strip range, not prefetch policy.
    pub fn set_strip_window(&self, first: u32, count: usize) -> ArchiveResult<ReaderState> {
        let mut core = self.shared.lock();
        core.ensure_open()?;
        if core.reader.mode != ReadingMode::VerticalStrip
            || count == 0
            || count > MAX_STRIP_VISIBLE
            || first >= core.reader.page_count
        {
            return Err(ArchiveError::InvalidInput);
        }
        if first != core.reader.first || count != core.strip_count {
            core.invalidate()?;
            core.turn = if first < core.reader.first {
                Turn::Backward
            } else {
                Turn::Forward
            };
            core.reader.first = first;
            core.strip_count = count;
            core.update_window();
            self.shared.publish(&core);
        }
        Ok(core.reader.clone())
    }
}

impl Core {
    fn invalidate(&mut self) -> ArchiveResult<()> {
        self.reader.generation = self
            .reader
            .generation
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        for cancel in self.jobs.values() {
            cancel.cancel();
        }
        Ok(())
    }

    pub fn update_window(&mut self) {
        let count = match self.reader.mode {
            ReadingMode::Paged => 1,
            ReadingMode::DoublePage => 2,
            ReadingMode::VerticalStrip => self.strip_count as u32,
        };
        let end = self
            .reader
            .first
            .saturating_add(count)
            .min(self.reader.page_count);
        self.reader.visible = (self.reader.first..end).collect();
        if self.reader.mode == ReadingMode::DoublePage
            && self.reader.direction == ReadingDirection::RightToLeft
        {
            self.reader.visible.reverse();
        }
        self.reader.prefetch = match self.turn {
            Turn::Forward => (end..end.saturating_add(2).min(self.reader.page_count)).collect(),
            Turn::Backward => (self.reader.first.saturating_sub(2)..self.reader.first)
                .rev()
                .collect(),
        };
    }
}
