use super::handles::resolve_default_socket;
use std::ffi::OsString;
use std::path::PathBuf;

#[test]
fn default_socket_prefers_env_then_xdg_then_uid_tmp() {
    assert_eq!(
        resolve_default_socket(
            Some(OsString::from("/custom/node.sock")),
            Some(OsString::from("/run/user/1000")),
            1000,
        ),
        PathBuf::from("/custom/node.sock")
    );
    assert_eq!(
        resolve_default_socket(
            Some(OsString::new()),
            Some(OsString::from("/run/user/1000")),
            1000,
        ),
        PathBuf::from("/run/user/1000/usb4-rdma/node.sock")
    );
    assert_eq!(
        resolve_default_socket(None, Some(OsString::new()), 1000),
        PathBuf::from("/tmp/usb4-rdma-1000/node.sock")
    );
    assert_eq!(
        resolve_default_socket(None, None, 0),
        PathBuf::from("/tmp/usb4-rdma-0/node.sock")
    );
}
