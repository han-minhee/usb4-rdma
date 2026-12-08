//! Run against two local emulated daemons. Pass the peer's socket as the argument.
use std::{env, thread, time::Duration};
use usb4_rdma::{AccessFlags, Context, Result, WcStatus};

const MESSAGE: &[u8] = b"hello over USB4";
const TIMEOUT: Duration = Duration::from_secs(5);

fn main() -> Result<()> {
    let peer_socket = env::args_os().nth(1).expect("pass node 1's socket path");
    let local = Context::open_default()?;
    let peer = Context::open(peer_socket)?;
    let local_pd = local.alloc_pd();
    let peer_pd = peer.alloc_pd();
    let local_cq = local.create_cq()?;
    let peer_cq = peer.create_cq()?;

    let listener = peer_pd.listen()?;
    let handle = listener.handle();
    let accept = thread::spawn(move || listener.accept(&peer_cq, &peer_cq, TIMEOUT));
    let connection = local_pd.connect(&handle, &local_cq, &local_cq)?;
    let _peer_connection = accept.join().expect("peer thread panicked")?;

    let access = AccessFlags::LOCAL_READ | AccessFlags::LOCAL_WRITE;
    let local_mr = local_pd.alloc_mr(MESSAGE.len(), access)?;
    let peer_mr = peer_pd.alloc_mr(
        MESSAGE.len(),
        access | AccessFlags::REMOTE_READ | AccessFlags::REMOTE_WRITE,
    )?;
    local_mr.write_bytes(0, MESSAGE)?;
    connection.post_rdma_write(1, &local_mr, 0..MESSAGE.len(), peer_mr.rkey(), 0)?;
    assert_eq!(local_cq.poll_blocking(TIMEOUT)?.status, WcStatus::Success);

    let mut received = [0; MESSAGE.len()];
    local_mr.write_bytes(0, &received)?;
    connection.post_rdma_read(2, &local_mr, 0..MESSAGE.len(), peer_mr.rkey(), 0)?;
    assert_eq!(local_cq.poll_blocking(TIMEOUT)?.status, WcStatus::Success);
    local_mr.read_bytes(0, &mut received)?;
    assert_eq!(&received, MESSAGE);
    println!(
        "Verified one-sided write and read: {}",
        String::from_utf8_lossy(&received)
    );
    Ok(())
}
