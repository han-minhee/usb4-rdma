use super::*;

impl RouteTable {
    pub(in crate::fabric) fn flat_pair(&self, src: NodeId, dst: NodeId) -> Option<usize> {
        (self.route_stride > 0
            && (src as usize) < self.route_stride
            && (dst as usize) < self.route_stride)
            .then_some(src as usize * self.route_stride + dst as usize)
    }

    pub(in crate::fabric) fn find_route(
        &self,
        flat: &[Option<(NodeId, u8)>],
        map: &FastMap<(NodeId, NodeId, u8), (NodeId, u8)>,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        if path_id >= MAX_ROUTE_PATHS {
            return None;
        }
        let entry = if let Some(pair) = self.flat_pair(src, dst) {
            flat[pair * MAX_ROUTE_PATHS + path_id]
        } else {
            map.get(&(src, dst, path_id as u8)).copied()
        };
        entry.map(|(hop, vc)| (hop, vc as usize))
    }

    pub(in crate::fabric) fn tx_route(
        &self,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        self.find_route(&self.tx_routes_flat, &self.tx_routes, src, dst, path_id)
    }

    pub(in crate::fabric) fn rx_route(
        &self,
        src: NodeId,
        dst: NodeId,
        path_id: usize,
    ) -> Option<(NodeId, usize)> {
        self.find_route(&self.rx_routes_flat, &self.rx_routes, src, dst, path_id)
    }

    pub(in crate::fabric) fn path_count(&self, src: NodeId, dst: NodeId) -> usize {
        if let Some(pair) = self.flat_pair(src, dst) {
            self.tx_path_counts_flat[pair] as usize
        } else {
            self.tx_path_counts.get(&(src, dst)).copied().unwrap_or(0) as usize
        }
    }

    fn fast_path_count(&self, src: NodeId, dst: NodeId) -> usize {
        let count = if let Some(pair) = self.flat_pair(src, dst) {
            self.path_fast_count_flat[pair] as usize
        } else {
            self.path_fast_count.get(&(src, dst)).copied().unwrap_or(0) as usize
        };
        count.max(1)
    }

    fn path_schedule(&self, src: NodeId, dst: NodeId) -> &[u8] {
        if let Some(pair) = self.flat_pair(src, dst) {
            &self.path_stripe_schedule_flat[pair]
        } else {
            self.path_stripe_schedule
                .get(&(src, dst))
                .map_or(&[], Vec::as_slice)
        }
    }

    pub(in crate::fabric) fn peer_order(&self, peer: NodeId) -> Result<&[usize]> {
        if (peer as usize) < self.peer_ports_flat.len()
            && !self.peer_ports_flat[peer as usize].is_empty()
        {
            Ok(&self.peer_ports_flat[peer as usize])
        } else {
            self.peer_ports
                .get(&peer)
                .filter(|o| !o.is_empty())
                .map(Vec::as_slice)
                .ok_or(Error::Disconnected)
        }
    }

    fn peer_fast_len(&self, peer: NodeId) -> usize {
        let len = if (peer as usize) < self.peer_fast_count_flat.len() {
            self.peer_fast_count_flat[peer as usize]
        } else {
            self.peer_fast_count.get(&peer).copied().unwrap_or(0)
        };
        len.max(1)
    }

    fn peer_schedule(&self, peer: NodeId) -> &[usize] {
        if (peer as usize) < self.peer_stripe_schedule_flat.len() {
            &self.peer_stripe_schedule_flat[peer as usize]
        } else {
            self.peer_stripe_schedule
                .get(&peer)
                .map_or(&[], Vec::as_slice)
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::fabric) fn select_port(
        &self,
        left: &[Port],
        ingress_idx: usize,
        right: &[Port],
        node: NodeId,
        routes: &Routes,
        depth: usize,
        assignments: &FastMap<AssignmentKey, (usize, u8)>,
        header: &FrameHeader,
    ) -> Result<Option<SelectedPort>> {
        let data = header.kind.is_data_plane();
        // Keep strictly ordered QP control/immediate frames pinned to one fast lane, while
        // allowing request-keyed responses/requests (`Ack`, `Grant`, `RdmaWriteAck`, `RdmaReadReq`)
        // to pick the lowest-queue-cost lane and avoid bulk head-of-line blocking.
        let ordered_on_link = header.connection != 0
            && (matches!(
                header.kind,
                crate::protocol::Kind::Open
                    | crate::protocol::Kind::OpenAck
                    | crate::protocol::Kind::Close
                    | crate::protocol::Kind::Rts
                    | crate::protocol::Kind::Error
            ) || (data && (header.flags & FLAG_WITH_IMM) != 0 && header.total <= CHUNK as u64));
        let assigned = if data && header.total <= CHUNK as u64 && !assignments.is_empty() {
            let key = (
                header.source,
                header.destination,
                header.connection,
                header.request,
                header.kind as u16,
            );
            assignments.get(&key).copied()
        } else {
            None
        };

        if header.source == node {
            let path_count = self.path_count(node, header.destination);
            if path_count == 0 {
                let _ = routes
                    .next_on_path(header.source, header.destination, 0, node)?
                    .ok_or(Error::Protocol("cannot send to self"))?;
                unreachable!()
            }
            if !data {
                let fast_paths = self
                    .fast_path_count(node, header.destination)
                    .min(path_count);
                let path_id = if header.connection != 0 {
                    (header.connection as usize) % fast_paths
                } else {
                    0
                };
                let (next, vc) = self
                    .tx_route(node, header.destination, path_id)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let order = self.peer_order(next)?;
                let fast_count = self.peer_fast_len(next).min(order.len());
                let fixed =
                    ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
                let mut selected = None;
                let mut score = (u64::MAX, u64::MAX);
                for (ordinal, &port_idx) in order.iter().enumerate() {
                    if fixed.is_some_and(|x| x != ordinal) {
                        continue;
                    }
                    let p = port_ref(left, ingress_idx, right, port_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    if !p.ready || p.control.len() >= depth * 4 {
                        continue;
                    }
                    let cost = p.weighted_queue_cost(self.num_vcs);
                    let candidate = (cost, p.speed_normalized_tx_bytes());
                    if candidate < score {
                        score = candidate;
                        selected = Some(port_idx);
                    }
                }
                return Ok(selected.map(|port_idx| SelectedPort {
                    port_idx,
                    vc,
                    path_id,
                    assigned,
                }));
            }

            if let Some((assigned_port, assigned_path)) = assigned {
                let (_, vc) = self
                    .tx_route(node, header.destination, assigned_path as usize)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let p = port_ref(left, ingress_idx, right, assigned_port)
                    .ok_or(Error::Protocol("routing loop"))?;
                if p.ready && p.tx_vc[vc].len() < depth {
                    return Ok(Some(SelectedPort {
                        port_idx: assigned_port,
                        vc,
                        path_id: assigned_path as usize,
                        assigned,
                    }));
                }
                return Ok(None);
            }

            let multi = header.total > CHUNK as u64;
            let chunk_idx = if multi {
                header.offset as usize / CHUNK
            } else {
                0
            };
            let path_sched = self.path_schedule(node, header.destination);
            let pref_path = if multi && !path_sched.is_empty() {
                path_sched[chunk_idx % path_sched.len()] as usize
            } else {
                0
            };
            let fast_paths = self
                .fast_path_count(node, header.destination)
                .min(path_count);
            let fixed_path = (!multi && header.connection != 0)
                .then_some((header.connection as usize) % fast_paths);
            let path_sched_len = path_sched.len().max(1);
            let mut selected = None;
            let mut score = (true, true, true, u64::MAX, u64::MAX);
            for path_id in 0..path_count {
                if fixed_path.is_some_and(|p| p != path_id) {
                    continue;
                }
                let (next, vc) = self
                    .tx_route(node, header.destination, path_id)
                    .ok_or_else(|| Error::Config("unknown route".into()))?;
                let order = self.peer_order(next)?;
                let fast_count = self.peer_fast_len(next).min(order.len());
                let fixed_link =
                    ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
                let peer_sched = self.peer_schedule(next);
                let pref_link = if multi && !peer_sched.is_empty() {
                    peer_sched[(chunk_idx / path_sched_len) % peer_sched.len()]
                } else {
                    0
                };
                for (ordinal, &port_idx) in order.iter().enumerate() {
                    if fixed_link.is_some_and(|x| x != ordinal) {
                        continue;
                    }
                    let p = port_ref(left, ingress_idx, right, port_idx)
                        .ok_or(Error::Protocol("routing loop"))?;
                    if !p.ready || p.tx_vc[vc].len() >= depth {
                        continue;
                    }
                    let cost = p.weighted_queue_cost(self.num_vcs);
                    let credit_stalled = p.credits[vc] == 0;
                    let candidate = (
                        credit_stalled,
                        multi && path_id != pref_path,
                        multi && ordinal != pref_link,
                        cost,
                        p.speed_normalized_tx_bytes(),
                    );
                    if candidate < score {
                        score = candidate;
                        selected = Some((port_idx, vc, path_id));
                    }
                }
            }
            return Ok(selected.map(|(port_idx, vc, path_id)| SelectedPort {
                port_idx,
                vc,
                path_id,
                assigned,
            }));
        }

        // Forwarding path: route_path and VC are already determined by the wire header.
        let path_id = header.route_path();
        let (next, vc) = match self.tx_route(header.source, header.destination, path_id) {
            Some(entry) => entry,
            None => {
                let _ = routes
                    .next_on_path(header.source, header.destination, path_id, node)?
                    .ok_or(Error::Protocol("cannot send to self"))?;
                unreachable!()
            }
        };
        if data && header.virtual_channel() != vc {
            return Err(Error::Protocol("incorrect traffic class"));
        }
        let order = self.peer_order(next)?;
        let fast_count = self.peer_fast_len(next).min(order.len());
        let fixed = ordered_on_link.then_some((header.connection % fast_count as u64) as usize);
        let peer_sched = self.peer_schedule(next);
        let stripe = (data && header.total > CHUNK as u64 && !peer_sched.is_empty())
            .then(|| peer_sched[(header.offset as usize / CHUNK) % peer_sched.len()]);
        let mut selected = None;
        let mut score = (true, true, u64::MAX, u64::MAX);
        for (ordinal, &port_idx) in order.iter().enumerate() {
            if fixed.is_some_and(|x| x != ordinal) || assigned.is_some_and(|(ap, _)| ap != port_idx)
            {
                continue;
            }
            let p = port_ref(left, ingress_idx, right, port_idx)
                .ok_or(Error::Protocol("routing loop"))?;
            if !p.ready
                || (data && p.tx_vc[vc].len() >= depth)
                || (!data && p.control.len() >= depth * 4)
            {
                continue;
            }
            let cost = p.weighted_queue_cost(self.num_vcs);
            let credit_stalled = data && p.credits[vc] == 0;
            let candidate = (
                credit_stalled,
                stripe.is_some_and(|preferred| ordinal != preferred),
                cost,
                p.speed_normalized_tx_bytes(),
            );
            if candidate < score {
                score = candidate;
                selected = Some(port_idx);
            }
        }
        Ok(selected.map(|port_idx| SelectedPort {
            port_idx,
            vc,
            path_id,
            assigned,
        }))
    }
}
