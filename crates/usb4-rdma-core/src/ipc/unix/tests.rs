use super::mr::SharedRegion;
use super::*;
use std::os::unix::net::UnixListener;
use std::time::Duration;

#[test]
fn layout() {
    assert_eq!(size_of::<Descriptor>(), 104);
    assert_eq!(size_of::<Slot>(), 192 + WINDOW);
}

#[test]
fn fd_passing_slot_ownership_and_mr_control() {
    let path = std::env::temp_dir().join(format!("u4rd-ipc-test-{}.sock", std::process::id()));
    let server = Server::bind(
        &path,
        Welcome {
            node: 7,
            epoch: 1,
            digest: [3; 32],
            client: 0,
        },
    )
    .unwrap();
    let (complete, allow_complete) = std::sync::mpsc::sync_channel(0);
    let worker = std::thread::spawn(move || {
        let mut s = loop {
            if let Some(s) = server.accept().unwrap() {
                break s;
            }
            std::thread::yield_now();
        };
        let mut mapped_mr: Option<SharedRegion> = None;
        for _ in 0..200_000 {
            match s.poll_control().unwrap() {
                ControlEvent::RegMr { fd, len, access } => {
                    let region =
                        SharedRegion::map_fd(fd, len, access.contains(AccessFlags::REMOTE_WRITE))
                            .unwrap();
                    region.write_range(0, b"daemon-wrote").unwrap();
                    mapped_mr = Some(region);
                    s.reply_control(ControlReply {
                        status: STATUS_OK,
                        mr_id: 1,
                        rkey: 0xABCD_1234,
                    })
                    .unwrap();
                }
                ControlEvent::DeregMr { mr_id } => {
                    assert_eq!(mr_id, 1);
                    mapped_mr = None;
                    s.reply_control(ControlReply {
                        status: STATUS_OK,
                        mr_id,
                        rkey: 0,
                    })
                    .unwrap();
                }
                ControlEvent::RegDmabufMr { .. } => {
                    panic!("unexpected dmabuf mr event in test")
                }
                ControlEvent::Disconnected => break,
                ControlEvent::None => {}
            }
            if let Some(d) = s.claim(0).unwrap() {
                assert_eq!(d.tag_or_imm, 42);
                let mut data = [0; 4];
                s.read_payload(0, &mut data).unwrap();
                assert_eq!(&data, b"test");
                allow_complete.recv_timeout(Duration::from_secs(2)).unwrap();
                s.publish(0, d, &[], COMPLETE).unwrap();
            }
            std::thread::yield_now();
        }
        assert!(mapped_mr.is_none());
    });

    let mut c = Client::connect(&path).unwrap();
    assert_eq!(c.welcome.node, 7);

    let mr = SharedRegion::allocate(4096).unwrap();
    let (mr_id, rkey) = c
        .register_mr(
            mr.raw_fd(),
            mr.len(),
            AccessFlags::LOCAL_WRITE | AccessFlags::REMOTE_WRITE,
        )
        .unwrap();
    assert_eq!((mr_id, rkey), (1, 0xABCD_1234));
    let mut seen = [0u8; 12];
    mr.read_range(0, &mut seen).unwrap();
    assert_eq!(&seen, b"daemon-wrote");

    let i = c
        .post(
            Descriptor {
                op: OP_SEND,
                total: 4,
                length: 4,
                tag_or_imm: 42,
                ..Default::default()
            },
            b"test",
        )
        .unwrap()
        .unwrap();
    assert!(c.finish(i).is_err());
    complete.send(()).unwrap();
    while c.state(i).unwrap() != COMPLETE {
        std::thread::yield_now();
    }
    c.finish(i).unwrap();
    c.deregister_mr(mr_id).unwrap();
    drop(c);
    worker.join().unwrap();
    assert!(!path.exists());
    std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
}

#[test]
fn socket_ownership_stale_recovery_and_foreign_path() {
    let path = std::env::temp_dir().join(format!("u4rd-ownership-{}.sock", std::process::id()));
    let welcome = Welcome {
        node: 0,
        epoch: 1,
        digest: [0; 32],
        client: 0,
    };
    let first = Server::bind(&path, welcome).unwrap();
    assert!(Server::bind(&path, welcome).is_err());
    assert!(path.exists());
    drop(first);
    assert!(!path.exists());
    assert!(Server::bind(&path, welcome).is_err());
    let stale = UnixListener::bind(&path).unwrap();
    drop(stale);
    let recovered = Server::bind(
        &path,
        Welcome {
            epoch: 2,
            ..welcome
        },
    )
    .unwrap();
    drop(recovered);
    std::fs::write(&path, b"preserve").unwrap();
    assert!(Server::bind(&path, welcome).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"preserve");
    std::fs::remove_file(&path).unwrap();
    std::fs::remove_file(format!("{}.lock", path.display())).unwrap();
}
