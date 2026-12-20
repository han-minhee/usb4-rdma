use super::*;

#[test]
fn peer_defaults_to_port_19400_and_parses_size_lists() {
    assert_eq!(normalize_peer("198.51.100.2"), "198.51.100.2:19400");
    assert_eq!(normalize_peer("198.51.100.2:20000"), "198.51.100.2:20000");
    assert_eq!(normalize_peer("[::1]:19400"), "[::1]:19400");
    assert_eq!(normalize_peer("[::1]"), "[::1]:19400");
    assert_eq!(normalize_peer("::1"), "[::1]:19400");
    assert_eq!(normalize_peer("fe80::1"), "[fe80::1]:19400");
    assert_eq!(
        parse_sizes("64,4K,1M").unwrap(),
        vec![64, 4096, 1024 * 1024]
    );
}
