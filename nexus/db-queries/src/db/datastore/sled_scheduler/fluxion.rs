// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! A sled scheduler that asks Fluxion, the graph scheduler of the Flux
//! resource manager.
//!
//! Each call draws the candidates as a resource graph: one node for each
//! sled, holding the hardware threads and the guest memory that are not
//! reserved on it. The VMM is written as a jobspec for one node with its
//! threads and memory. Fluxion matches the jobspec against the graph and the
//! node it takes is the sled. The graph is made for the call and dropped
//! after it, so the scheduler keeps no state, like the others.
//!
//! Fluxion checks the threads and the guest memory again while it matches.
//! That check is not what keeps a sled from being overcommitted (the queries
//! around the scheduler do that), but it means the graph is where further
//! resources can be described and asked for without changing those queries.

use super::SledCandidate;
use super::SledScheduler;
use super::SledSchedulerRequest;
use anyhow::Context as _;
use anyhow::anyhow;
use anyhow::bail;
use async_trait::async_trait;
use flux_sched_rs::Context;
use flux_sched_rs::MatchOp;
use omicron_uuid_kinds::SledUuid;
use serde_json::Value;
use serde_json::json;

// Memory is counted in mebibytes in the graph and the jobspec.
const MIB: i64 = 1 << 20;

/// The order in which Fluxion tries the sleds.
///
/// Fluxion numbers the sleds in the order it is given them, which is the
/// order of their ids, and its match policies differ in which end they start
/// from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FluxionPolicy {
    /// The first sled with room, starting from the lowest id.
    Low,
    /// The first sled with room, starting from the highest id.
    High,
}

impl FluxionPolicy {
    fn matcher_policy(self) -> &'static str {
        match self {
            FluxionPolicy::Low => "low",
            FluxionPolicy::High => "high",
        }
    }
}

/// Chooses the sled that Fluxion matches the VMM to.
#[derive(Debug)]
pub struct FluxionScheduler {
    policy: FluxionPolicy,
}

impl FluxionScheduler {
    pub fn new(policy: FluxionPolicy) -> Self {
        Self { policy }
    }
}

#[async_trait]
impl SledScheduler for FluxionScheduler {
    fn name(&self) -> &'static str {
        match self.policy {
            FluxionPolicy::Low => "fluxion-low",
            FluxionPolicy::High => "fluxion-high",
        }
    }

    async fn choose(
        &self,
        request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<SledUuid> {
        // Fluxion is a C++ library and a match does not yield, so it runs
        // off the async workers.
        let policy = self.policy;
        let request = request.clone();
        let candidates = candidates.to_vec();
        tokio::task::spawn_blocking(move || {
            match_sled(policy, &request, &candidates)
        })
        .await
        .context("the Fluxion match did not run to its end")?
    }
}

fn match_sled(
    policy: FluxionPolicy,
    request: &SledSchedulerRequest,
    candidates: &[SledCandidate],
) -> anyhow::Result<SledUuid> {
    let options = json!({
        "load_format": "jgf",
        "match_format": "jgf",
        "matcher_policy": policy.matcher_policy(),
    })
    .to_string();
    let mut fluxion = Context::new(&rack_graph(candidates), &options)
        .map_err(|e| anyhow!("Fluxion did not load the rack: {e}"))?;
    let found = fluxion
        .match_jobspec(MatchOp::Allocate, &jobspec(request)?)
        .map_err(|e| anyhow!("Fluxion did not match the VMM: {e}"))?
        .ok_or_else(|| anyhow!("Fluxion found no sled with room"))?;
    let index = matched_node(&found.resources)?;
    candidates
        .get(index)
        .map(|c| c.sled_id)
        .ok_or_else(|| anyhow!("Fluxion matched node {index}, not a sled"))
}

// The candidates as a graph in JGF: a rack, a node for each sled numbered by
// its place in "candidates", and under each node one vertex for its free
// hardware threads and one for its free guest memory.
//
// The threads of a sled are one vertex of that size and not a vertex each.
// Nothing here tells one thread of a sled from another, and for a rack of 16
// sleds the smaller graph is matched in under a millisecond where a vertex
// for each thread takes tens.
fn rack_graph(candidates: &[SledCandidate]) -> String {
    let mut vertices = Vec::new();
    let mut edges = Vec::new();
    let mut vertex = |kind: &str,
                      name: String,
                      index: usize,
                      rank: i64,
                      size: i64,
                      unit: &str,
                      path: String|
     -> usize {
        let id = vertices.len();
        vertices.push(json!({
            "id": id.to_string(),
            "metadata": {
                "type": kind,
                "basename": kind,
                "name": name,
                "id": index,
                "uniq_id": id,
                "rank": rank,
                "exclusive": false,
                "unit": unit,
                "size": size,
                "paths": { "containment": path },
            },
        }));
        id
    };

    let rack = vertex("cluster", "rack0".into(), 0, -1, 1, "", "/rack0".into());
    for (index, sled) in candidates.iter().enumerate() {
        let rank = index as i64;
        let path = format!("/rack0/sled{index}");
        let node = vertex(
            "node",
            format!("sled{index}"),
            index,
            rank,
            1,
            "",
            path.clone(),
        );
        edges.push((rack, node));

        let threads =
            sled.usable_hardware_threads - sled.reserved_hardware_threads;
        if threads > 0 {
            let core = vertex(
                "core",
                "core0".into(),
                0,
                rank,
                threads,
                "",
                format!("{path}/core0"),
            );
            edges.push((node, core));
        }

        // Rounded down, as the request is rounded up.
        let memory = (sled.reservoir_size - sled.reserved_reservoir_ram) / MIB;
        if memory > 0 {
            let memory = vertex(
                "memory",
                "memory0".into(),
                0,
                rank,
                memory,
                "MiB",
                format!("{path}/memory0"),
            );
            edges.push((node, memory));
        }
    }

    let edges: Vec<Value> = edges
        .into_iter()
        .map(|(source, target)| {
            json!({
                "source": source.to_string(),
                "target": target.to_string(),
                "metadata": { "subsystem": "containment" },
            })
        })
        .collect();
    json!({ "graph": { "nodes": vertices, "edges": edges } }).to_string()
}

// The VMM as a jobspec: one node, and on it the hardware threads and the
// guest memory asked for.
fn jobspec(request: &SledSchedulerRequest) -> anyhow::Result<String> {
    if request.hardware_threads < 1 {
        bail!(
            "a VMM of {} hardware threads cannot be written as a jobspec",
            request.hardware_threads
        );
    }
    let mut wanted =
        vec![json!({ "type": "core", "count": request.hardware_threads })];
    let memory = (request.reservoir_ram + MIB - 1) / MIB;
    if memory > 0 {
        wanted
            .push(json!({ "type": "memory", "count": memory, "unit": "MiB" }));
    }
    Ok(json!({
        "version": 9999,
        "resources": [{
            "type": "node",
            "count": 1,
            "with": [{
                "type": "slot",
                "count": 1,
                "label": "vmm",
                "with": wanted,
            }],
        }],
        // The graph has no other jobs in it and no time, so the duration
        // only has to be there.
        "attributes": { "system": { "duration": 3600 } },
        "tasks": [{
            "command": ["vmm"],
            "slot": "vmm",
            "count": { "per_slot": 1 },
        }],
    })
    .to_string())
}

// The number of the one node in the resources Fluxion matched.
fn matched_node(resources: &str) -> anyhow::Result<usize> {
    let resources: Value = serde_json::from_str(resources)
        .context("the matched resources are not JSON")?;
    let nodes: Vec<u64> = resources["graph"]["nodes"]
        .as_array()
        .ok_or_else(|| anyhow!("the matched resources have no vertices"))?
        .iter()
        .filter(|v| v["metadata"]["type"] == "node")
        .filter_map(|v| v["metadata"]["id"].as_u64())
        .collect();
    match nodes.as_slice() {
        [index] => Ok(*index as usize),
        _ => bail!("Fluxion matched {} nodes, not one", nodes.len()),
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use omicron_uuid_kinds::InstanceUuid;

    const GIB: i64 = 1 << 30;

    fn request(threads: i64, memory: i64) -> SledSchedulerRequest {
        SledSchedulerRequest {
            instance_id: InstanceUuid::new_v4(),
            hardware_threads: threads,
            rss_ram: 0,
            reservoir_ram: memory,
        }
    }

    // Sleds of 128 threads and 1012 GiB of guest memory with the given
    // (threads, bytes of memory) reserved, ordered by id as a scheduler is
    // given them.
    fn candidates(reserved: &[(i64, i64)]) -> Vec<SledCandidate> {
        let mut ids: Vec<SledUuid> =
            reserved.iter().map(|_| SledUuid::new_v4()).collect();
        ids.sort();
        ids.into_iter()
            .zip(reserved)
            .map(|(sled_id, &(threads, memory))| SledCandidate {
                sled_id,
                usable_hardware_threads: 128,
                reserved_hardware_threads: threads,
                usable_physical_ram: 1024 * GIB,
                reserved_rss_ram: 0,
                reservoir_size: 1012 * GIB,
                reserved_reservoir_ram: memory,
            })
            .collect()
    }

    async fn choose(
        policy: FluxionPolicy,
        request: &SledSchedulerRequest,
        candidates: &[SledCandidate],
    ) -> anyhow::Result<usize> {
        let chosen =
            FluxionScheduler::new(policy).choose(request, candidates).await?;
        Ok(candidates
            .iter()
            .position(|c| c.sled_id == chosen)
            .expect("the scheduler named a candidate"))
    }

    #[tokio::test]
    async fn low_and_high_start_from_opposite_ends() {
        let candidates = candidates(&[(0, 0), (64, 0), (8, 0), (0, 0)]);
        let request = request(16, 64 * GIB);
        assert_eq!(
            choose(FluxionPolicy::Low, &request, &candidates).await.unwrap(),
            0
        );
        assert_eq!(
            choose(FluxionPolicy::High, &request, &candidates).await.unwrap(),
            3
        );
    }

    // Fluxion does its own count of the threads: a sled that was offered but
    // has too few free is passed over.
    #[tokio::test]
    async fn a_sled_without_the_threads_is_passed_over() {
        let candidates = candidates(&[(120, 0), (96, 0), (125, 0)]);
        let request = request(32, 64 * GIB);
        for policy in [FluxionPolicy::Low, FluxionPolicy::High] {
            assert_eq!(choose(policy, &request, &candidates).await.unwrap(), 1);
        }
    }

    #[tokio::test]
    async fn a_sled_without_the_memory_is_passed_over() {
        let candidates =
            candidates(&[(0, 1000 * GIB), (0, 900 * GIB), (0, 1012 * GIB)]);
        let request = request(8, 64 * GIB);
        for policy in [FluxionPolicy::Low, FluxionPolicy::High] {
            assert_eq!(choose(policy, &request, &candidates).await.unwrap(), 1);
        }
    }

    // Memory is rounded to mebibytes against the request: a request that
    // takes all that is free still fits, and one byte more does not.
    #[tokio::test]
    async fn memory_is_matched_to_the_mebibyte() {
        let candidates = candidates(&[(0, 1011 * GIB)]);
        let exact = request(8, GIB);
        assert_eq!(
            choose(FluxionPolicy::Low, &exact, &candidates).await.unwrap(),
            0
        );
        let over = request(8, GIB + 1);
        let error =
            choose(FluxionPolicy::Low, &over, &candidates).await.unwrap_err();
        assert!(
            format!("{error:#}").contains("no sled with room"),
            "{error:#}"
        );
    }

    // The control plane asks for threads without guest memory in some tests;
    // the jobspec then asks for threads alone.
    #[tokio::test]
    async fn a_request_without_memory_is_matched_on_threads() {
        let candidates = candidates(&[(128, 0), (0, 1012 * GIB)]);
        assert_eq!(
            choose(FluxionPolicy::Low, &request(4, 0), &candidates)
                .await
                .unwrap(),
            1
        );
    }

    #[tokio::test]
    async fn a_request_that_fits_nowhere_is_an_error() {
        let candidates = candidates(&[(120, 0), (125, 0)]);
        let error = choose(FluxionPolicy::Low, &request(32, GIB), &candidates)
            .await
            .unwrap_err();
        assert!(
            format!("{error:#}").contains("no sled with room"),
            "{error:#}"
        );

        let error = choose(FluxionPolicy::Low, &request(0, GIB), &candidates)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("jobspec"), "{error:#}");
    }

    // One graph is made and dropped for each call; many calls, some at the
    // same time, leave nothing behind that changes an answer.
    #[tokio::test(flavor = "multi_thread")]
    async fn many_calls_give_the_same_answer() {
        let candidates = candidates(&[(128, 0), (0, 0), (0, 0), (128, 0)]);
        let request = request(16, 64 * GIB);
        let mut calls = tokio::task::JoinSet::new();
        for i in 0..64 {
            let (request, candidates) = (request.clone(), candidates.clone());
            calls.spawn(async move {
                let policy = if i % 2 == 0 {
                    FluxionPolicy::Low
                } else {
                    FluxionPolicy::High
                };
                (policy, choose(policy, &request, &candidates).await.unwrap())
            });
        }
        while let Some(result) = calls.join_next().await {
            let (policy, index) = result.unwrap();
            let expected = if policy == FluxionPolicy::Low { 1 } else { 2 };
            assert_eq!(index, expected);
        }
    }

    // A rack of 16 sleds of 128 threads: what one decision costs.
    #[tokio::test]
    async fn a_rack_is_matched_quickly() {
        let candidates = candidates(&[(0, 0); 16]);
        let request = request(32, 128 * GIB);
        let rounds = 50;
        let started = std::time::Instant::now();
        for _ in 0..rounds {
            choose(FluxionPolicy::Low, &request, &candidates).await.unwrap();
        }
        let each = started.elapsed() / rounds;
        eprintln!("one Fluxion decision for 16 sleds: {each:?}");
        assert!(each < std::time::Duration::from_millis(100), "{each:?}");
    }
}
