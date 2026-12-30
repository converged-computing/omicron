// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! Sled schedulers: which sled a new VMM is placed on.
//!
//! Placing a VMM has three steps (see `DataStore::sled_reservation_create`):
//!
//! 1. A query finds the sleds with room for it and the affinity rules that
//!    apply to each.
//! 2. One of those sleds is chosen.
//! 3. The reservation is inserted, with the checks of step 1 repeated.
//!
//! A [`SledScheduler`] is step 2 and nothing else. It is given the request
//! and the sleds it may choose from, with what is reserved on each, and names
//! one of them. It does not decide whether a sled has room (steps 1 and 3 do)
//! and it is not asked about a sled that an affinity rule forbids, so a
//! scheduler cannot overcommit a sled or break a rule. It keeps no state: all
//! it knows of the rack arrives with each call.
//!
//! The schedulers here need nothing but the candidates. [`fluxion`] has one
//! that hands the choice to the Fluxion graph scheduler; it is built only
//! with the `fluxion` feature because it links a library of flux-sched.

#[cfg(feature = "fluxion")]
pub mod fluxion;

use async_trait::async_trait;
use omicron_uuid_kinds::InstanceUuid;
use omicron_uuid_kinds::SledUuid;
use rand::seq::IndexedRandom;
use std::fmt::Debug;
use std::sync::Arc;

/// The VMM to be placed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SledSchedulerRequest {
    pub instance_id: InstanceUuid,
    /// Hardware threads asked for (one per vCPU).
    pub hardware_threads: i64,
    /// Bytes of control-plane memory asked for.
    pub rss_ram: i64,
    /// Bytes of guest memory asked for.
    pub reservoir_ram: i64,
}

/// A sled the VMM may be placed on, and what is already reserved on it.
///
/// The reserved amounts do not include the request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SledCandidate {
    pub sled_id: SledUuid,
    pub usable_hardware_threads: i64,
    pub reserved_hardware_threads: i64,
    pub usable_physical_ram: i64,
    pub reserved_rss_ram: i64,
    pub reservoir_size: i64,
    pub reserved_reservoir_ram: i64,
}

/// Chooses the sled for a new VMM among those that may take it.
#[async_trait]
pub trait SledScheduler: Send + Sync + Debug {
    /// The name the scheduler is configured and logged by.
    fn name(&self) -> &'static str;

    /// Returns the id of one of `candidates`.
    ///
    /// `candidates` is never empty and is ordered by sled id. Every sled in
    /// it had room for the request when it was read. If the scheduler fails,
    /// or its answer is not one of the candidates, that is logged and a sled
    /// is taken at random.
    async fn choose(
        &self,
        request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<SledUuid>;
}

/// Any candidate, each with the same chance.
///
/// This is what Nexus did before there were schedulers (it took the first
/// element of an unordered set), and it is the default.
#[derive(Debug, Default)]
pub struct RandomScheduler;

#[async_trait]
impl SledScheduler for RandomScheduler {
    fn name(&self) -> &'static str {
        "random"
    }

    async fn choose(
        &self,
        _request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<SledUuid> {
        Ok(random_candidate(candidates))
    }
}

/// The candidate with the fewest hardware threads reserved, which spreads
/// VMMs over the sleds. Ties go to the least guest memory reserved, then to
/// the lowest sled id.
#[derive(Debug, Default)]
pub struct LeastReservedScheduler;

#[async_trait]
impl SledScheduler for LeastReservedScheduler {
    fn name(&self) -> &'static str {
        "least-reserved"
    }

    async fn choose(
        &self,
        _request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<SledUuid> {
        Ok(candidates
            .iter()
            .min_by_key(|c| {
                (c.reserved_hardware_threads, c.reserved_reservoir_ram)
            })
            .expect("candidates is never empty")
            .sled_id)
    }
}

/// The candidate with the most hardware threads reserved, which packs VMMs
/// onto as few sleds as will hold them and leaves the others empty. Ties go
/// to the most guest memory reserved, then to the lowest sled id.
#[derive(Debug, Default)]
pub struct MostReservedScheduler;

#[async_trait]
impl SledScheduler for MostReservedScheduler {
    fn name(&self) -> &'static str {
        "most-reserved"
    }

    async fn choose(
        &self,
        _request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<SledUuid> {
        // `min_by_key` returns the first of equal elements, `max_by_key` the
        // last, so the keys are negated to keep the lowest sled id on a tie.
        Ok(candidates
            .iter()
            .min_by_key(|c| {
                (-c.reserved_hardware_threads, -c.reserved_reservoir_ram)
            })
            .expect("candidates is never empty")
            .sled_id)
    }
}

/// A candidate taken at random.
pub(crate) fn random_candidate(candidates: &[SledCandidate]) -> SledUuid {
    candidates
        .choose(&mut rand::rng())
        .expect("candidates is never empty")
        .sled_id
}

/// The names [`sled_scheduler_by_name`] knows.
#[cfg(not(feature = "fluxion"))]
pub const SLED_SCHEDULER_NAMES: &[&str] =
    &["random", "least-reserved", "most-reserved"];

/// The names [`sled_scheduler_by_name`] knows.
#[cfg(feature = "fluxion")]
pub const SLED_SCHEDULER_NAMES: &[&str] = &[
    "random",
    "least-reserved",
    "most-reserved",
    "fluxion-low",
    "fluxion-high",
];

/// The scheduler of this name, if this build has one.
pub fn sled_scheduler_by_name(name: &str) -> Option<Arc<dyn SledScheduler>> {
    match name {
        "random" => Some(Arc::new(RandomScheduler)),
        "least-reserved" => Some(Arc::new(LeastReservedScheduler)),
        "most-reserved" => Some(Arc::new(MostReservedScheduler)),
        #[cfg(feature = "fluxion")]
        "fluxion-low" => Some(Arc::new(fluxion::FluxionScheduler::new(
            fluxion::FluxionPolicy::Low,
        ))),
        #[cfg(feature = "fluxion")]
        "fluxion-high" => Some(Arc::new(fluxion::FluxionScheduler::new(
            fluxion::FluxionPolicy::High,
        ))),
        _ => None,
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn request() -> SledSchedulerRequest {
        SledSchedulerRequest {
            instance_id: InstanceUuid::new_v4(),
            hardware_threads: 8,
            rss_ram: 0,
            reservoir_ram: 1 << 30,
        }
    }

    // Sleds of 128 threads with the given threads reserved, ordered by id as
    // a scheduler is given them.
    fn candidates(reserved: &[i64]) -> Vec<SledCandidate> {
        let mut candidates: Vec<_> = reserved
            .iter()
            .map(|&threads| SledCandidate {
                sled_id: SledUuid::new_v4(),
                usable_hardware_threads: 128,
                reserved_hardware_threads: threads,
                usable_physical_ram: 1 << 40,
                reserved_rss_ram: 0,
                reservoir_size: 1 << 39,
                reserved_reservoir_ram: threads << 30,
            })
            .collect();
        candidates.sort_by_key(|c| c.sled_id);
        candidates
    }

    fn reserved_on(candidates: &[SledCandidate], sled_id: SledUuid) -> i64 {
        candidates
            .iter()
            .find(|c| c.sled_id == sled_id)
            .expect("the scheduler named a candidate")
            .reserved_hardware_threads
    }

    #[tokio::test]
    async fn least_reserved_takes_the_emptiest_sled() {
        let candidates = candidates(&[64, 8, 96, 32]);
        let chosen = LeastReservedScheduler
            .choose(&request(), &candidates)
            .await
            .unwrap();
        assert_eq!(reserved_on(&candidates, chosen), 8);
    }

    #[tokio::test]
    async fn most_reserved_takes_the_fullest_sled() {
        let candidates = candidates(&[64, 8, 96, 32]);
        let chosen = MostReservedScheduler
            .choose(&request(), &candidates)
            .await
            .unwrap();
        assert_eq!(reserved_on(&candidates, chosen), 96);
    }

    #[tokio::test]
    async fn ties_go_to_the_lowest_sled_id() {
        let candidates = candidates(&[16, 16, 16, 16]);
        let lowest = candidates[0].sled_id;
        assert_eq!(
            LeastReservedScheduler
                .choose(&request(), &candidates)
                .await
                .unwrap(),
            lowest
        );
        assert_eq!(
            MostReservedScheduler
                .choose(&request(), &candidates)
                .await
                .unwrap(),
            lowest
        );
    }

    #[tokio::test]
    async fn random_takes_every_candidate_in_time() {
        let candidates = candidates(&[0, 0, 0, 0]);
        let mut seen = std::collections::BTreeSet::new();
        // The chance that 400 draws miss one of four sleds is under 1e-49.
        for _ in 0..400 {
            let chosen =
                RandomScheduler.choose(&request(), &candidates).await.unwrap();
            assert!(candidates.iter().any(|c| c.sled_id == chosen));
            seen.insert(chosen);
        }
        assert_eq!(seen.len(), candidates.len());
    }

    #[test]
    fn every_listed_name_has_a_scheduler_of_that_name() {
        for &name in SLED_SCHEDULER_NAMES {
            let scheduler = sled_scheduler_by_name(name)
                .unwrap_or_else(|| panic!("no scheduler named {name}"));
            assert_eq!(scheduler.name(), name);
        }
        assert!(sled_scheduler_by_name("no-such-scheduler").is_none());
    }
}
