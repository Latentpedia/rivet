//! Pure in-memory k-core and WCC algorithms applied to a partition's SQLite snapshot.

use std::collections::{BTreeMap, BTreeSet};

/// Mutable vertex state kept in SQLite `node_Vertex`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VertexState {
	pub id: i64,
	pub cluster: i64,
	pub degree: i64,
	pub core: i64,
	pub active: i64,
	pub label: String,
}

/// Builds an undirected adjacency map from directed edge pairs.
pub fn adjacency(vertices: &[VertexState], edges: &[(i64, i64)]) -> BTreeMap<i64, BTreeSet<i64>> {
	let mut adj: BTreeMap<i64, BTreeSet<i64>> =
		vertices.iter().map(|v| (v.id, BTreeSet::new())).collect();
	for &(src, dst) in edges {
		if src == dst {
			continue;
		}
		adj.entry(src).or_default().insert(dst);
		adj.entry(dst).or_default().insert(src);
	}
	adj
}

/// Iterative k-core peeling. Returns `(supersteps, changed_vertices)`.
pub fn compute_kcore(vertices: &mut [VertexState], edges: &[(i64, i64)], k: i64) -> (u64, Vec<i64>) {
	let adj = adjacency(vertices, edges);
	let mut active: BTreeSet<i64> = vertices.iter().map(|v| v.id).collect();
	let mut supersteps = 0u64;

	loop {
		supersteps += 1;
		let to_peel: Vec<i64> = active
			.iter()
			.copied()
			.filter(|id| {
				adj.get(id)
					.map_or(0, |nbrs| nbrs.iter().filter(|n| active.contains(n)).count() as i64)
					< k
			})
			.collect();
		if to_peel.is_empty() {
			break;
		}
		for id in to_peel {
			active.remove(&id);
		}
	}

	let mut changed = Vec::new();
	for v in vertices.iter_mut() {
		let new_active = i64::from(active.contains(&v.id));
		let new_deg = adj
			.get(&v.id)
			.map_or(0, |nbrs| nbrs.iter().filter(|n| active.contains(n)).count() as i64);
		let new_core = if new_active == 1 { k } else { v.core };
		if v.active != new_active || v.degree != new_deg || v.core != new_core {
			v.active = new_active;
			v.degree = new_deg;
			v.core = new_core;
			changed.push(v.id);
		}
	}
	(supersteps, changed)
}

/// Label-propagation weakly connected components. Returns `(supersteps, changed_vertices)`.
pub fn compute_wcc(vertices: &mut [VertexState], edges: &[(i64, i64)]) -> (u64, Vec<i64>) {
	let adj = adjacency(vertices, edges);
	let orig: BTreeMap<i64, i64> = vertices.iter().map(|v| (v.id, v.cluster)).collect();
	let mut label: BTreeMap<i64, i64> = vertices.iter().map(|v| (v.id, v.id)).collect();
	let mut supersteps = 0u64;

	loop {
		supersteps += 1;
		let mut updated = false;
		let ids: Vec<i64> = label.keys().copied().collect();
		for id in ids {
			let cur = label[&id];
			let min_nbr = adj
				.get(&id)
				.into_iter()
				.flatten()
				.filter_map(|n| label.get(n).copied())
				.min()
				.unwrap_or(cur);
			if min_nbr < cur {
				label.insert(id, min_nbr);
				updated = true;
			}
		}
		if !updated {
			break;
		}
	}

	let mut changed = Vec::new();
	for v in vertices.iter_mut() {
		let new_cluster = label[&v.id];
		if orig.get(&v.id).copied() != Some(new_cluster) {
			v.cluster = new_cluster;
			changed.push(v.id);
		}
	}
	(supersteps, changed)
}

#[cfg(test)]
mod tests {
	use super::*;

	fn v(id: i64, cluster: i64) -> VertexState {
		VertexState {
			id,
			cluster,
			degree: 0,
			core: 0,
			active: 1,
			label: format!("v{id}"),
		}
	}

	#[test]
	fn kcore_peels_pendant_tail() {
		// Triangle (0,1,2) + tail (2-3-4)
		let mut vertices = vec![v(0, 0), v(1, 0), v(2, 0), v(3, 1), v(4, 1)];
		let edges = vec![(0, 1), (1, 2), (2, 0), (2, 3), (3, 4)];
		let (steps, _) = compute_kcore(&mut vertices, &edges, 2);
		assert!(steps >= 2);
		assert_eq!(vertices[0].active, 1);
		assert_eq!(vertices[1].active, 1);
		assert_eq!(vertices[2].active, 1);
		assert_eq!(vertices[3].active, 0);
		assert_eq!(vertices[4].active, 0);
	}

	#[test]
	fn wcc_merges_connected_component() {
		let mut vertices = vec![v(10, 1), v(20, 2), v(30, 3), v(40, 4)];
		let edges = vec![(10, 20), (20, 30)];
		let (steps, changed) = compute_wcc(&mut vertices, &edges);
		assert!(steps >= 2);
		assert!(!changed.is_empty());
		assert_eq!(vertices[0].cluster, 10);
		assert_eq!(vertices[1].cluster, 10);
		assert_eq!(vertices[2].cluster, 10);
		assert_eq!(vertices[3].cluster, 40);
	}
}
