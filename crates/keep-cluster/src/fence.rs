/*
 * SPDX-FileCopyrightText: 2020 Stalwart Labs LLC <hello@stalw.art>
 *
 * SPDX-License-Identifier: AGPL-3.0-only OR LicenseRef-SEL
 */

#[cfg(not(loom))]
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

#[cfg(loom)]
use loom::sync::atomic::AtomicU64;

use crate::membership::Membership;
use crate::time::Nanos;

const AGE_MARGIN: Duration = Duration::from_secs(1);

#[derive(Debug, Default)]
pub struct Lease {
    until: AtomicU64,
    floor: AtomicU64,
}

impl Lease {
    pub fn new() -> Lease {
        Lease::default()
    }

    pub fn publish(&self, until: Nanos, floor: u64) {
        self.floor.store(floor, Ordering::Relaxed);
        self.until.store(until.0, Ordering::Release);
    }

    #[inline]
    pub fn valid(&self, now: Nanos, epoch: u64) -> bool {
        now.0 < self.until.load(Ordering::Acquire) && epoch >= self.floor.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Default)]
pub enum FenceMode {
    #[default]
    Serving,
    Fenced,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Default)]
pub struct FenceState {
    pub mode: FenceMode,
    pub lapses: u64,
}

impl FenceState {
    #[inline]
    pub fn fenced(self) -> bool {
        self.mode == FenceMode::Fenced
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Term {
    Unset,
    Heard(Nanos),
    Missed,
    Live,
    Lapsed,
}

#[derive(Clone, Debug)]
pub struct SelfFence {
    delay: Duration,
    quarantine: Duration,
    members: usize,
    until: Nanos,
    term: Term,
    state: FenceState,
    clock_losses: u64,
    recent: Vec<Nanos>,
}

impl SelfFence {
    pub fn new(membership: &Membership) -> SelfFence {
        let limits = membership.limits();
        let members = membership.members().len();
        let alone = members <= 1;
        SelfFence {
            delay: limits.self_fence(),
            quarantine: limits.quarantine(),
            members,
            until: if alone { Nanos::MAX } else { Nanos::ZERO },
            term: if alone { Term::Live } else { Term::Unset },
            state: FenceState {
                mode: if alone {
                    FenceMode::Serving
                } else {
                    FenceMode::Fenced
                },
                lapses: 0,
            },
            clock_losses: 0,
            recent: Vec::with_capacity(members),
        }
    }

    pub fn state(&self) -> FenceState {
        self.state
    }

    pub fn lease_end(&self) -> Nanos {
        if self.state.fenced() {
            Nanos::ZERO
        } else {
            self.until
        }
    }

    pub fn update(&mut self, now: Nanos, membership: &Membership) -> bool {
        if membership.clock_losses() != self.clock_losses {
            self.clock_losses = membership.clock_losses();
            self.until = self.until.min(now);
        }
        if membership.far(now) {
            self.until = self.until.min(now);
        }
        let echo = if matches!(self.term, Term::Unset | Term::Heard(_)) {
            self.recent.clear();
            self.recent.extend(membership.reports().flatten());
            nth_recent(&mut self.recent, self.members / 2)
        } else {
            None
        };
        self.recent.clear();
        self.recent.extend(membership.confirmations().flatten());
        let age = membership.cluster_age(now);
        self.settle(now, membership.placing(), age, echo)
    }

    fn settle(&mut self, now: Nanos, placing: usize, age: Duration, echo: Option<Nanos>) -> bool {
        let before = self.state;
        let needed = self.members / 2;
        if needed == 0 {
            return false;
        }
        match self.term {
            Term::Live if now >= self.until => {
                self.term = Term::Lapsed;
                self.state.lapses += 1;
                self.state.mode = FenceMode::Fenced;
            }
            Term::Heard(until) if now >= until => self.term = Term::Missed,
            _ => {}
        }
        if let Some(nth) = echo {
            let heard = nth.plus(self.delay);
            self.term = match self.term {
                Term::Heard(until) => Term::Heard(until.max(heard)),
                Term::Unset => Term::Heard(heard),
                term => term,
            };
        }
        if let Some(nth) = nth_recent(&mut self.recent, needed) {
            self.until = self.until.max(nth.plus(self.delay));
        }
        if now < self.until {
            let first = match self.term {
                Term::Missed => true,
                Term::Unset | Term::Heard(_) => age + AGE_MARGIN >= self.quarantine,
                Term::Live | Term::Lapsed => false,
            };
            if first {
                self.state.lapses += 1;
            }
            self.term = Term::Live;
            if self.state.fenced() && placing > self.members / 2 {
                self.state.mode = FenceMode::Serving;
            }
        } else {
            self.state.mode = FenceMode::Fenced;
        }
        self.state != before
    }
}

fn nth_recent(credits: &mut [Nanos], needed: usize) -> Option<Nanos> {
    let index = needed.checked_sub(1)?;
    if credits.len() <= index {
        return None;
    }
    let (_, nth, _) = credits.select_nth_unstable_by(index, |a, b| b.cmp(a));
    Some(*nth)
}
