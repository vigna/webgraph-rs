/*
 * SPDX-FileCopyrightText: 2024 Matteo Dell'Acqua
 * SPDX-FileCopyrightText: 2025 Sebastiano Vigna
 *
 * SPDX-License-Identifier: Apache-2.0 OR MIT
 */

use crate::sccs::Sccs;
use dsi_progress_logger::ProgressLog;
use webgraph::traits::RandomAccessGraph;

#[derive(Clone, Debug)]
pub(super) struct SccGraphConnection {
    /// The component this connection is connected to
    pub(super) target: usize,
    /// The start node of the connection
    pub(super) start: usize,
    /// The end node of the connection
    pub(super) end: usize,
}

/// The DAG of strongly connected components.
///
/// The default value can be used only if there are no components.
#[derive(Debug, Default)]
pub(super) struct SccGraph {
    /// The connections of component `i` are those in [`Self::data`] from the
    /// `i`-th offset (included) to the following one (excluded).
    offsets: Box<[usize]>,
    data: Box<[SccGraphConnection]>,
}

impl SccGraph {
    /// For each arc in the DAG of strongly connected components, finds a
    /// corresponding arc in the graph, that is, one maximizing the sum of the
    /// indegree of the start node and of the outdegree of the end node. This
    /// arc is used in the `all_cc_upper_bound` method.
    pub(super) fn new(
        graph: &impl RandomAccessGraph,
        transpose: &impl RandomAccessGraph,
        sccs: &Sccs,
        pl: &mut impl ProgressLog,
    ) -> Self {
        pl.item_name("node");
        pl.expected_updates(graph.num_nodes());
        pl.start("Computing DAG of strongly connected components...");

        let components = sccs.components();
        let mut nodes_in_scc = vec![Vec::new(); sccs.num_components()];
        for (node, &component) in components.iter().enumerate() {
            nodes_in_scc[component].push(node);
        }

        let mut offsets = Vec::with_capacity(sccs.num_components() + 1);
        offsets.push(0);
        let mut data = Vec::new();
        // The values of the connections of the current component
        let mut values = Vec::new();
        // For each component, the position in data of the last connection
        // towards it
        let mut positions = vec![usize::MAX; sccs.num_components()];

        for (component, nodes) in nodes_in_scc.into_iter().enumerate() {
            let first = data.len();
            for start in nodes {
                for end in graph.successors(start) {
                    let target = components[end];
                    if target == component {
                        continue;
                    }
                    let value = transpose.outdegree(start) + graph.outdegree(end);
                    let connection = SccGraphConnection { target, start, end };
                    let position = positions[target];
                    if !(first..data.len()).contains(&position) {
                        positions[target] = data.len();
                        data.push(connection);
                        values.push(value);
                    } else if value > values[position - first] {
                        data[position] = connection;
                        values[position - first] = value;
                    }
                }
                pl.light_update();
            }
            values.clear();
            offsets.push(data.len());
        }

        pl.done();

        Self {
            offsets: offsets.into(),
            data: data.into(),
        }
    }

    /// The successors of the specified strongly connected component.
    pub(super) fn successors(&self, component: usize) -> &[SccGraphConnection] {
        &self.data[self.offsets[component]..self.offsets[component + 1]]
    }
}
