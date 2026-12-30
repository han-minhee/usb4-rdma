//! Multiprocess end-to-end RDMA integration tests over emulated USB4 links.

#[path = "rdma_integration/basic.rs"]
mod basic;
mod support;
#[path = "rdma_integration/topology.rs"]
mod topology;
#[path = "rdma_integration/transport/mod.rs"]
mod transport;

pub(crate) const THREE_NODE_CHAIN_CFG: &str = r#"
epoch = 202
queue_depth = 16
timeout_ms = 5000

[[nodes]]
id = 0
name = "node0"

[[nodes]]
id = 1
name = "node1"

[[nodes]]
id = 2
name = "node2"

[[links]]
id = "l01"
a = 0
b = 1
endpoint_a = "e0"
endpoint_b = "e1"
controller_a = "c0"
controller_b = "c0"
speed_mbps = 40000

[[links]]
id = "l12"
a = 1
b = 2
endpoint_a = "e2"
endpoint_b = "e3"
controller_a = "c1"
controller_b = "c0"
speed_mbps = 40000
"#;
