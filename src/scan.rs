//! A sliding window over a [`Source`], filled by block reads that are kept
//! in flight ahead of the consumer.

use std::{collections::VecDeque, io, ops::Range};

use crate::io::{PendingRead, Source};

pub(crate) struct Scanner<S: Source> {
    src: S,
    block: usize,
    read_ahead: usize,
    /// Total size of the source, when it has one.
    size: Option<u64>,
    /// Unconsumed bytes are `win[pos..]`.
    win: Vec<u8>,
    pos: usize,
    /// File offset of `win[pos]`.
    offset: u64,
    next_block: u64,
    pending: VecDeque<PendingRead>,
    spare: Vec<Vec<u8>>,
    eof: bool,
}

impl<S: Source> Scanner<S> {
    pub fn new(mut src: S, block: usize, read_ahead: usize) -> Self {
        let size = src.size().ok();
        Self {
            src,
            block: block.max(4096),
            read_ahead: read_ahead.max(1),
            size,
            win: Vec::new(),
            pos: 0,
            offset: 0,
            next_block: 0,
            pending: VecDeque::new(),
            spare: Vec::new(),
            eof: false,
        }
    }

    /// File offset of the next unconsumed byte.
    pub fn offset(&self) -> u64 {
        self.offset
    }

    pub fn size(&self) -> Option<u64> {
        self.size
    }

    pub fn source_mut(&mut self) -> &mut S {
        &mut self.src
    }

    /// The unconsumed bytes buffered so far.
    pub fn buffered(&self) -> &[u8] {
        &self.win[self.pos..]
    }

    fn submit(&mut self) {
        while !self.eof && self.pending.len() < self.read_ahead {
            if self.size.is_some_and(|size| self.next_block >= size) {
                break;
            }
            let buf = self.spare.pop().unwrap_or_default();
            self.pending
                .push_back(self.src.start_read(self.next_block, self.block, buf));
            self.next_block += self.block as u64;
        }
    }

    /// Buffers at least `need` unconsumed bytes. Returns `false` if the
    /// source ends first, leaving whatever it had buffered.
    pub fn fill(&mut self, need: usize) -> io::Result<bool> {
        if self.buffered().len() >= need {
            return Ok(true);
        }
        // A length read from a damaged record can ask for more than exists.
        // Refuse it up front instead of buffering the rest of the file.
        if self
            .size
            .is_some_and(|size| self.offset.saturating_add(need as u64) > size)
        {
            return Ok(false);
        }
        if self.pos > 0 {
            self.win.drain(..self.pos);
            self.pos = 0;
        }
        while self.win.len() < need {
            self.submit();
            let Some(read) = self.pending.pop_front() else {
                return Ok(false);
            };
            let mut block = read.wait()?;
            if block.len() < self.block {
                // A short block means the source has ended; reads queued
                // beyond it would come back empty.
                self.eof = true;
                self.pending.clear();
            }
            if self.win.is_empty() {
                std::mem::swap(&mut self.win, &mut block);
            } else {
                self.win.extend_from_slice(&block);
            }
            if self.spare.len() < self.read_ahead {
                self.spare.push(block);
            }
        }
        self.submit();
        Ok(true)
    }

    /// Consumes `n` buffered bytes and returns where they sit in the window.
    /// The range stays valid for [`slice`](Self::slice) until the next
    /// [`fill`](Self::fill).
    pub fn take(&mut self, n: usize) -> Range<usize> {
        let range = self.pos..self.pos + n;
        self.pos += n;
        self.offset += n as u64;
        range
    }

    pub fn slice(&self, range: Range<usize>) -> &[u8] {
        &self.win[range]
    }
}
