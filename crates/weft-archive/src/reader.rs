use crate::{
    rules::{Decisions, Intent, Reader},
    *,
};
use weft_media::MediaError;

impl ArchiveSession {
    pub fn set_layout(
        &self,
        mode: ReadingMode,
        direction: ReadingDirection,
    ) -> ArchiveResult<ReaderState> {
        self.shared.send(Intent::Layout(mode, direction))
    }

    pub fn go_to(&self, first: u32) -> ArchiveResult<ReaderState> {
        self.shared.send(Intent::GoTo(first))
    }

    pub fn turn(&self, direction: Turn) -> ArchiveResult<ReaderState> {
        self.shared.send(Intent::Turn(direction))
    }

    /// The host supplies only the measured visible strip range, not prefetch policy.
    pub fn set_strip_window(&self, first: u32, count: usize) -> ArchiveResult<ReaderState> {
        self.shared.send(Intent::Strip(first, count))
    }
}

impl Reader {
    pub(crate) fn set_layout(
        &mut self,
        mode: ReadingMode,
        direction: ReadingDirection,
        cx: &mut Decisions<'_>,
    ) -> ArchiveResult<()> {
        self.ensure_open()?;
        if self.reader.mode != mode || self.reader.direction != direction {
            self.invalidate(cx)?;
            self.reader.mode = mode;
            self.reader.direction = direction;
            self.update_window();
        }
        Ok(())
    }

    pub(crate) fn go_to(&mut self, first: u32, cx: &mut Decisions<'_>) -> ArchiveResult<()> {
        self.ensure_open()?;
        if first >= self.reader.page_count {
            return Err(ArchiveError::InvalidInput);
        }
        if first != self.reader.first {
            self.invalidate(cx)?;
            self.turn = if first < self.reader.first {
                Turn::Backward
            } else {
                Turn::Forward
            };
            self.reader.first = first;
            self.update_window();
        }
        Ok(())
    }

    pub(crate) fn turn(&mut self, direction: Turn, cx: &mut Decisions<'_>) -> ArchiveResult<()> {
        self.ensure_open()?;
        let step = if self.reader.mode == ReadingMode::DoublePage {
            2
        } else {
            1
        };
        let first = match direction {
            Turn::Forward => self
                .reader
                .first
                .saturating_add(step)
                .min(self.reader.page_count.saturating_sub(1)),
            Turn::Backward => self.reader.first.saturating_sub(step),
        };
        if first != self.reader.first || direction != self.turn {
            self.invalidate(cx)?;
            self.reader.first = first;
            self.turn = direction;
            self.update_window();
        }
        Ok(())
    }

    /// The host supplies only the measured visible strip range, not prefetch policy.
    pub(crate) fn set_strip_window(
        &mut self,
        first: u32,
        count: usize,
        cx: &mut Decisions<'_>,
    ) -> ArchiveResult<()> {
        self.ensure_open()?;
        if self.reader.mode != ReadingMode::VerticalStrip
            || count == 0
            || count > MAX_STRIP_VISIBLE
            || first >= self.reader.page_count
        {
            return Err(ArchiveError::InvalidInput);
        }
        if first != self.reader.first || count != self.strip_count {
            self.invalidate(cx)?;
            self.turn = if first < self.reader.first {
                Turn::Backward
            } else {
                Turn::Forward
            };
            self.reader.first = first;
            self.strip_count = count;
            self.update_window();
        }
        Ok(())
    }
    fn invalidate(&mut self, cx: &mut Decisions<'_>) -> ArchiveResult<()> {
        self.reader.generation = self
            .reader
            .generation
            .checked_add(1)
            .ok_or(MediaError::Worker)?;
        self.withdraw(cx);
        Ok(())
    }

    pub(crate) fn update_window(&mut self) {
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
