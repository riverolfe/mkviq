    use super::*;
    use crate::ebml::testmkv;

    #[test]
    fn embedded_player_script_is_plain_js() {
        // The player HTML lives in a Rust raw string; a refactor once injected
        // Rust tokens into it and broke the page with a JS syntax error.
        assert!(!WEB_PLAYER_HTML.contains("pub(crate)"));
    }

    #[test]
    fn gop_buf_snapshot_and_drain() {
        fn cat(snap: &[Arc<Vec<u8>>]) -> Vec<u8> {
            snap.iter().flat_map(|c| c.iter().copied()).collect()
        }
        let mut g = GopBuf::default();
        assert!(g.is_empty());
        assert_eq!(g.len(), 0);
        g.push_slice(b"");
        assert!(g.is_empty());
        g.push_slice(b"abc");
        g.push_slice(b"defg");
        assert_eq!(g.len(), 7);
        let snap = g.snapshot();
        assert_eq!(cat(&snap), b"abcdefg");
        // Drain whole chunk boundary.
        g.drain_front(3);
        assert_eq!(g.len(), 4);
        assert_eq!(cat(&g.snapshot()), b"defg");
        // Snapshot taken before mutation still holds the old bytes.
        assert_eq!(cat(&snap), b"abcdefg");
        // Partial-chunk drain splits correctly.
        g.drain_front(2);
        assert_eq!(g.len(), 2);
        assert_eq!(cat(&g.snapshot()), b"fg");
        // clear() drops the room's references but old snapshots stay valid.
        g.clear();
        assert!(g.is_empty());
        assert_eq!(cat(&snap), b"abcdefg");
        // Draining more than present empties safely.
        g.push_slice(b"xy");
        g.drain_front(99);
        assert!(g.is_empty());
    }

    #[test]
    fn splice_min_tc_handles_missing_last_tc() {
        let mut tr = ClusterTracker::new();
        assert_eq!(
            splice_min_tc(&tr),
            0,
            "no Cluster handled yet: TC 0 keyframe is valid"
        );
        tr.last_tc = Some(100);
        tr.last_dur = 40;
        assert_eq!(splice_min_tc(&tr), 140);
        tr.last_dur = 0;
        assert_eq!(splice_min_tc(&tr), 101);
    }

    // view() never EOFs now (viewers outlive publishers); collect what arrives
    // within `dur` and let the timeout cancel the read.
    async fn view_for(
        addr: SocketAddr,
        cert: &[u8],
        room: &str,
        token: &str,
        dur: Duration,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        let _ = tokio::time::timeout(dur, view(addr, cert, room, token, &mut buf)).await;
        buf
    }

    // End-to-end: publisher pipes a synthetic Matroska stream, a late viewer
    // joins mid-stream and must receive init + keyframe cluster + live clusters.
    #[tokio::test]
    async fn relay_midstream_join() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let init = testmkv::init();
        let c1 = testmkv::cluster(true, b"frame1");
        let c2 = testmkv::cluster(false, b"frame2");

        // publisher: init + keyframe cluster, pause so the viewer joins mid-stream
        let pub_task = tokio::spawn({
            let (cert, init, c1, c2) = (cert.clone(), init.clone(), c1.clone(), c2.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&c1).await.unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
                send.write_all(&c2).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(300)).await;
            }
        });

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        pub_task.await.unwrap();
        let got = viewer.await.unwrap();

        let mut want = init.clone();
        want.extend(&c1);
        want.extend(&c2);
        assert_eq!(got, want);

        // A viewer joining after the publisher ended still gets the snapshot.
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(late, want);
    }

    #[tokio::test]
    async fn auth_and_room_isolation() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("sekret".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        // wrong token: closed before any media
        let mut buf = Vec::new();
        let res = tokio::time::timeout(
            Duration::from_secs(3),
            view(addr, &cert, "r", "wrong", &mut buf),
        )
        .await
        .expect("bad-token conn should close promptly");
        assert!(res.is_err());
        assert!(buf.is_empty());

        let stream = {
            let mut s = testmkv::init();
            s.extend(testmkv::cluster(true, b"frame"));
            s
        };
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P roomA sekret\n").await.unwrap();
                send.write_all(&stream).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        // viewer in another room never receives room A's stream
        let other = view_for(addr, &cert, "roomB", "sekret", Duration::from_millis(400)).await;
        assert!(other.is_empty(), "room B must not receive room A's stream");

        let got = view_for(addr, &cert, "roomA", "sekret", Duration::from_millis(800)).await;
        pub_task.await.unwrap();
        assert_eq!(got, stream);
    }

    #[test]
    fn buffer_mb_maps_to_ring_events() {
        assert_eq!(ring_events(1), 256);
        assert_eq!(ring_events(4), 1024);
        assert_eq!(ring_events(64), 16384);
        assert_eq!(ring_events(0), 16);
    }

    #[tokio::test]
    async fn spool_ring_wraps_and_survives_paused_consumer() {
        let spool = Arc::new(Spool::new(16 * 1024).unwrap());
        let data: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let producer = {
            let (spool, data) = (spool.clone(), data.clone());
            tokio::spawn(async move {
                // >6x the ring size: wraps and backpressures while the
                // consumer is "paused" (not popping yet).
                spool.push(&data).await.unwrap();
                spool.close();
            })
        };
        tokio::time::sleep(Duration::from_millis(50)).await; // paused consumer: producer fills ring and waits
        assert!(
            !producer.is_finished(),
            "producer must block on a full ring while paused"
        );
        let mut got = Vec::new();
        while let Some(c) = spool.pop().await.unwrap() {
            got.extend_from_slice(&c);
        }
        producer.await.unwrap();
        assert_eq!(got, data);
    }

    #[tokio::test]
    async fn try_push_writes_across_ring_wrap() {
        let spool = Spool::new(1024).unwrap();
        assert_eq!(spool.try_push(&vec![1u8; 800]).unwrap(), 800);
        spool.pop().await.unwrap().unwrap();
        // w = r = 800: 800 bytes fit contiguously then 224 at the ring end,
        // 176 after wrapping. The whole push must be accepted in one call.
        let n = spool.try_push(&vec![2u8; 400]).unwrap();
        assert_eq!(n, 400, "wrapped push should use free space after the wrap");
        let mut got = Vec::new();
        while got.len() < 400 {
            got.extend_from_slice(&spool.pop().await.unwrap().unwrap());
        }
        assert_eq!(got.len(), 400);
        assert!(got.iter().all(|&b| b == 2));
    }

    #[test]
    fn cluster_tracker_finds_cluster_boundaries() {
        let init = testmkv::init();
        let c1 = testmkv::cluster(true, b"a");
        let c2 = testmkv::cluster(false, b"b");
        let mut tr = ClusterTracker::new();
        let mut bounds = Vec::new();
        let all = [init.clone(), c1.clone(), c2.clone()].concat();
        for (i, &b) in all.iter().enumerate() {
            if tr.feed(b) {
                bounds.push(i + 1);
            }
        }
        let e1 = init.len() + c1.len();
        assert_eq!(bounds, vec![e1, e1 + c2.len()]);
    }

    // A known-size Segment (normal file, not live stream) is still descended
    // into so Cluster boundaries inside it are found.
    #[test]
    fn cluster_tracker_descends_known_size_segment() {
        let ebml = testmkv::el(
            &[0x1A, 0x45, 0xDF, 0xA3],
            &testmkv::el(&[0x42, 0x82], b"matroska"),
        );
        let info = testmkv::el(
            &[0x15, 0x49, 0xA9, 0x66],
            &testmkv::el(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
        );
        let c1 = cluster_at(100, true, b"a");
        let c2 = cluster_at(200, false, b"b");
        let mut body = info;
        body.extend(&c1);
        body.extend(&c2);
        assert!(body.len() < 127);
        let mut seg = vec![0x18, 0x53, 0x80, 0x67, 0x80 | body.len() as u8];
        seg.extend(&body);
        let all = [ebml, seg].concat();
        let mut tr = ClusterTracker::new();
        let mut tcs = Vec::new();
        for &b in &all {
            if tr.feed(b) {
                tcs.push(tr.last_tc.unwrap());
            }
        }
        assert_eq!(tcs, vec![100, 200]);
    }

    #[tokio::test]
    async fn view_record_writes_received_stream() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                publish(addr, &cert, "live", "tok", &stream[..])
                    .await
                    .unwrap();
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        let rec_path =
            std::env::temp_dir().join(format!("mkviq-test-rec-{}.mkv", std::process::id()));
        let mut out = Vec::new();
        let _ = tokio::time::timeout(
            Duration::from_millis(500),
            view_spool(
                addr,
                &cert,
                "live",
                "tok",
                0,
                Some(rec_path.clone()),
                &mut out,
            ),
        )
        .await;
        pub_task.await.unwrap();
        assert_eq!(out, stream);
        assert_eq!(std::fs::read(&rec_path).unwrap(), stream);
        let _ = std::fs::remove_file(&rec_path);
    }

    #[tokio::test]
    async fn spool_truncate_drops_queued_backlog() {
        let spool = Spool::new(64).unwrap();
        spool.push(b"abcdefghij").await.unwrap(); // w = 10
        assert!(spool.truncate_to(6)); // drop "ghij"
        assert_eq!(spool.pop().await.unwrap(), Some(b"abcdef".to_vec()));
        assert_eq!(spool.r(), 6);
        assert!(!spool.truncate_to(4), "cannot truncate behind the consumer");
        spool.push(b"XYZ").await.unwrap(); // continues at absolute offset 6
        assert_eq!(spool.pop().await.unwrap(), Some(b"XYZ".to_vec()));
        spool.close();
        assert_eq!(spool.pop().await.unwrap(), None);
    }

    #[tokio::test]
    async fn slow_viewer_is_disconnected_not_gapped() {
        let (tx, mut rx) = broadcast::channel::<Event>(2);
        tx.send(Event::Chunk(b"a".to_vec())).unwrap();
        tx.send(Event::Chunk(b"b".to_vec())).unwrap();
        tx.send(Event::Chunk(b"c".to_vec())).unwrap();
        let mut out = Vec::new();
        let err = pump(&mut rx, &mut out).await.unwrap_err();
        assert!(
            err.to_string().contains("lagged"),
            "unexpected error: {err}"
        );
        assert!(out.is_empty(), "lagged viewer must not get a gapped stream");

        let (tx, mut rx) = broadcast::channel::<Event>(8);
        tx.send(Event::Init(b"i".to_vec())).unwrap();
        tx.send(Event::Chunk(b"a".to_vec())).unwrap();
        tx.send(Event::Chunk(b"b".to_vec())).unwrap();
        drop(tx); // relay gone -> receiver ends
        let mut out = Vec::new();
        pump(&mut rx, &mut out).await.unwrap();
        assert_eq!(out, b"iab");
    }

    // A rejected second publisher cannot disturb an active stream, and a rogue
    // publisher sending garbage does not wipe the cached snapshot.
    #[tokio::test]
    async fn second_publisher_rejected_and_bad_stream_preserves_snapshot() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));

        // publisher A stays connected for a while
        let pub_a = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&stream).await.unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        // publisher B is rejected while A is active
        let b = publish(addr, &cert, "live", "tok", &b"garbage"[..]).await;
        assert!(b.is_err(), "second concurrent publisher must be rejected");
        assert!(
            b.unwrap_err()
                .to_string()
                .contains("already has a publisher")
        );

        // viewer still gets A's stream untouched
        let got = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(got, stream);
        pub_a.await.unwrap();

        // now that A is gone, a rogue publisher with garbage is rejected and
        // must leave the cached snapshot intact for late joiners
        let rogue = publish(addr, &cert, "live", "tok", &b"garbage"[..]).await;
        assert!(rogue.is_err(), "non-Matroska publisher must be rejected");
        assert!(
            rogue
                .unwrap_err()
                .to_string()
                .contains("relay rejected publisher")
        );
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        assert_eq!(late, stream, "snapshot must survive a failed publisher");
    }

    // An oversized element header is rejected before allocation and the relay
    // keeps serving other publishers.
    #[tokio::test]
    async fn oversized_element_rejected_relay_survives() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));

        let mut bad = testmkv::init();
        // Info element id + 8-byte vint size = 4 GB
        bad.extend_from_slice(&[
            0x15, 0x49, 0xA9, 0x66, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
        ]);
        let r = publish(addr, &cert, "live", "tok", &bad[..]).await;
        assert!(r.is_err(), "oversized element must be rejected");

        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        let pub_task = tokio::spawn({
            let (cert, stream) = (cert.clone(), stream.clone());
            async move {
                publish(addr, &cert, "live", "tok", &stream[..])
                    .await
                    .unwrap();
            }
        });
        let got = view_for(addr, &cert, "live", "tok", Duration::from_millis(500)).await;
        pub_task.await.unwrap();
        assert_eq!(got, stream);
    }

    // Stalled connections (a publisher mid-cluster, or a connection that never
    // opens a stream) are dropped after their timeout and release the room slot.
    #[tokio::test]
    async fn stalled_and_idle_connections_are_dropped() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            Duration::from_millis(200),
        ));

        // idle connection that completes the handshake but never opens a stream
        let (_idle_ep, idle_conn) = connect(addr, &cert).await.unwrap();

        // publisher sends init + a Cluster header claiming 1 MB, then stalls
        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        let mut partial = testmkv::init();
        partial.extend_from_slice(&[0x1F, 0x43, 0xB6, 0x75, 0x2F, 0x42, 0x40, b'a', b'b']);
        send.write_all(&partial).await.unwrap();

        let closed = tokio::time::timeout(Duration::from_secs(8), pub_conn.closed())
            .await
            .expect("stalled publisher must be dropped, not hang");
        assert!(
            matches!(&closed, quinn::ConnectionError::ApplicationClosed(ac) if ac.error_code.into_inner() == 1),
            "expected relay error close, got {closed:?}"
        );
        drop(send);

        tokio::time::timeout(Duration::from_secs(8), idle_conn.closed())
            .await
            .expect("idle connection must be closed");

        // the room slot is free again
        let mut stream = testmkv::init();
        stream.extend(testmkv::cluster(true, b"frame"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();
    }

    // Parse a viewer output byte stream: returns (init bytes, Cluster Timecodes).
    // Panics on any non-Cluster element after the first Cluster (e.g. a second
    // EBML/Segment header from a concatenated stream).
    async fn split_stream(bytes: &[u8]) -> (Vec<u8>, Vec<u64>) {
        let mut r = bytes;
        let first = ebml::read_element(&mut r).await.unwrap().unwrap();
        assert_eq!(first.id, ebml::ID_EBML);
        let mut init = first.header;
        init.extend(first.data);
        init.extend(ebml::read_segment_header(&mut r).await.unwrap());
        let mut tcs = Vec::new();
        loop {
            let Some((id, header, size)) = ebml::read_header(&mut r).await.unwrap() else {
                break;
            };
            let data = ebml::read_bytes(&mut r, size as usize).await.unwrap();
            if id == ebml::ID_CLUSTER {
                tcs.push(ebml::cluster_timecode(&data).unwrap());
            } else {
                init.extend(header);
                init.extend(data);
                if !tcs.is_empty() {
                    panic!("unexpected non-Cluster element {id:#x} after first Cluster");
                }
            }
        }
        (init, tcs)
    }

    // Minimal single-video-track init whose Tracks fields can vary per case.
    fn init_with_track(track_type: &[u8], codec_private: &[u8]) -> Vec<u8> {
        let mut out = testmkv::el(
            &[0x1A, 0x45, 0xDF, 0xA3],
            &testmkv::el(&[0x42, 0x82], b"matroska"),
        );
        out.extend_from_slice(&[
            0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        ]);
        out.extend(testmkv::el(
            &[0x15, 0x49, 0xA9, 0x66],
            &testmkv::el(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
        ));
        let mut video = testmkv::el(&[0xD7], &[1]);
        video.extend(testmkv::el(&[0x83], track_type));
        video.extend(testmkv::el(&[0x86], b"V_MPEG4/ISO/AVC"));
        video.extend(testmkv::el(&[0x63, 0xA2], codec_private));
        out.extend(testmkv::el(
            &[0x16, 0x54, 0xAE, 0x6B],
            &testmkv::el(&[0xAE], &video),
        ));
        out
    }

    fn cluster_without_timecode(keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = testmkv::simple_block(1, keyframe, payload);
        body.extend(testmkv::simple_block(2, true, b"aud"));
        testmkv::el(&[0x1F, 0x43, 0xB6, 0x75], &body)
    }

    // A viewer connection survives a compatible publisher reconnect: the new
    // publisher's Clusters are spliced into the existing stream (no second
    // header, Timecodes rebased on the old timeline).
    #[tokio::test]
    async fn viewer_survives_publisher_reconnect() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;

        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"c"));
        stream2.extend(cluster_at(100, false, b"d"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(2500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !viewer.is_finished(),
            "viewer must stay connected after publisher leaves"
        );
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let got = viewer.await.unwrap();
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(
            got_init, init,
            "compatible reconnect must keep the original init"
        );
        assert_eq!(tcs, vec![0, 100, 200, 300]);
        for frame in [b"a".as_slice(), b"b", b"c", b"d"] {
            assert!(
                got.windows(frame.len()).any(|w| w == frame),
                "missing frame {frame:?}"
            );
        }
    }

    // A reconnecting Cluster whose keyframe video block sits after >64 KB of
    // audio data must still be recognized as a keyframe and spliced (no second
    // EBML header).
    #[tokio::test]
    async fn reconnect_keyframe_found_after_64k_prefix() {
        fn el_long(id: &[u8], payload: &[u8]) -> Vec<u8> {
            let n = payload.len();
            let mut out = id.to_vec();
            out.extend_from_slice(&[0x10 | (n >> 24) as u8, (n >> 16) as u8, (n >> 8) as u8, n as u8]);
            out.extend_from_slice(payload);
            out
        }
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        // 70 KB audio SimpleBlock (track 2), then the video keyframe block.
        let mut blk = vec![0x82, 0, 0, 0x80];
        blk.extend_from_slice(&vec![0u8; 70_000]);
        let mut body = testmkv::el(&[0xE7], &0u16.to_be_bytes());
        body.extend(el_long(&[0xA3], &blk));
        body.extend(testmkv::simple_block(1, true, b"c"));
        let mut stream2 = init.clone();
        stream2.extend(el_long(&[0x1F, 0x43, 0xB6, 0x75], &body));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, init, "late keyframe must splice under old init");
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    // After the relay starts rejecting viewers (token rotated), a viewer whose
    // connection drops must surface the error instead of retrying forever.
    #[tokio::test]
    async fn reconnect_gives_up_on_relay_rejection() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;
        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                tokio::time::timeout(
                    Duration::from_secs(3),
                    view(proxy_addr, &cert, "live", "tok", &mut buf),
                )
                .await
            }
        });
        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("rotated".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let joined = tokio::time::timeout(Duration::from_secs(2), viewer)
            .await
            .expect("viewer must stop retrying on permanent rejection")
            .unwrap();
        let res = joined.expect("viewer must return, not hit its own timeout");
        assert!(res.is_err(), "relay rejection must be surfaced");
    }

    // Different Tracks/CodecPrivate cannot share a Segment: the old behavior
    // (concatenated second EBML/Segment header) remains the fallback.
    #[tokio::test]
    async fn reconnect_tracks_changed_appends_new_init() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init1 = init_with_track(&[1], b"cp1");
        let init2 = init_with_track(&[1], b"cp2");
        assert_ne!(init1, init2);
        let mut stream1 = init1.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        let mut stream2 = init2.clone();
        stream2.extend(cluster_at(0, true, b"b"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(
            got, want,
            "incompatible Tracks must append a new EBML/Segment header"
        );
    }

    // A viewer joining after a splice gets a GOP snapshot from the new
    // publisher with rebased Timecodes under the original init.
    #[tokio::test]
    async fn reconnect_late_viewer_gets_continuous_snapshot() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        // Nonzero local start (e.g. a remuxed source): the first spliced
        // Cluster must map to the target TC, not target + 5000.
        stream2.extend(cluster_at(5000, true, b"c"));
        stream2.extend(cluster_at(5100, false, b"d"));

        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        // Snapshot starts at publisher 2's keyframe on the rebased timeline.
        assert_eq!(tcs, vec![200, 300]);
    }

    // A reconnect whose first Cluster is not a keyframe cannot be spliced after
    // the old encoder's frames: fall back to a new Matroska segment.
    #[tokio::test]
    async fn reconnect_non_keyframe_first_cluster_falls_back() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, false, b"c"));
        stream2.extend(cluster_at(100, true, b"d"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(got, want, "non-keyframe reconnect must start a new segment");
    }

    // If a publisher dies mid-Cluster, the next compatible publisher must not
    // splice after the truncated Cluster; it starts a fresh segment instead.
    #[tokio::test]
    async fn truncated_cluster_forces_new_segment() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let c1 = cluster_at(0, true, b"a");
        let c2 = cluster_at(100, false, b"b");
        let cut = 10;
        let mut p1_truncated = init.clone();
        p1_truncated.extend(&c1);
        p1_truncated.extend(&c2[..cut]);

        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"c"));

        let _ = publish(addr, &cert, "live", "tok", &p1_truncated[..]).await; // errors: truncated
        // The truncated snapshot must not be served to viewers joining meanwhile.
        let during = view_for(addr, &cert, "live", "tok", Duration::from_millis(300)).await;
        assert!(
            during.is_empty(),
            "truncated stream must not serve a partial snapshot"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        // After the truncated publisher, publisher 2 must start a new segment
        // instead of being spliced after the partial Cluster: its snapshot TC
        // is its own 0 rather than rebased past publisher 1's TC 100.
        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        assert_eq!(
            tcs,
            vec![0],
            "publisher after a truncated Cluster must start a new segment"
        );
    }

    // A connected viewer must be reset cleanly when the publisher dies
    // mid-Cluster: no partial Cluster plus swallowed init; it rejoins and gets
    // the next publisher's fresh segment.
    #[tokio::test]
    async fn mid_cluster_publisher_death_resets_connected_viewer() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let c1 = cluster_at(0, true, b"a");
        let c2 = cluster_at(100, false, b"bbbbbbbbbbbbbbbbbbbb");
        let k1 = cluster_at(0, true, b"c");

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let pub1 = tokio::spawn({
            let (cert, init, c1, c2) = (cert.clone(), init.clone(), c1.clone(), c2.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&c1).await.unwrap();
                // Let the viewer join and catch up on c1 before breaking mid-Cluster.
                tokio::time::sleep(Duration::from_millis(250)).await;
                send.write_all(&c2[..20]).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        pub1.await.unwrap();

        let mut stream2 = init.clone();
        stream2.extend(&k1);
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        let got = viewer.await.unwrap();
        let mut want = init.clone();
        want.extend(&c1);
        want.extend(&init);
        want.extend(&k1);
        assert_eq!(
            got, want,
            "reset viewer must get a clean new segment, not corrupt framing"
        );
    }

    // A snapshot is only served once a keyframe starts it: a stream whose first
    // Clusters are non-keyframes must not hand viewers a corrupt snapshot.
    #[tokio::test]
    async fn snapshot_waits_for_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let delta = cluster_at(0, false, b"d");
        let kf = cluster_at(100, true, b"k");

        let pub_task = tokio::spawn({
            let (cert, init, delta, kf) = (cert.clone(), init.clone(), delta.clone(), kf.clone());
            async move {
                let (_ep, conn) = connect(addr, &cert).await.unwrap();
                let (mut send, _recv) = conn.open_bi().await.unwrap();
                send.write_all(b"P live tok\n").await.unwrap();
                send.write_all(&init).await.unwrap();
                send.write_all(&delta).await.unwrap();
                tokio::time::sleep(Duration::from_millis(600)).await;
                send.write_all(&kf).await.unwrap();
                send.finish().unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        let early = view_for(addr, &cert, "live", "tok", Duration::from_millis(250)).await;
        assert!(
            early.is_empty(),
            "must not serve a snapshot that starts with a non-keyframe"
        );
        pub_task.await.unwrap();

        let late = view_for(addr, &cert, "live", "tok", Duration::from_millis(400)).await;
        let (got_init, tcs) = split_stream(&late).await;
        assert_eq!(got_init, init);
        assert_eq!(
            tcs,
            vec![100],
            "snapshot must start at the keyframe, not the leading delta"
        );
    }

    // A relay rejection is reported even when stdin is silent (no bytes flow).
    #[tokio::test]
    async fn publish_reports_rejection_with_silent_stdin() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let (_writer, reader) = tokio::io::duplex(64); // stays open, sends nothing
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            publish(addr, &cert, "live", "wrong", reader),
        )
        .await
        .expect("publish must not block on silent stdin after relay rejection");
        let err = res.unwrap_err().to_string();
        assert!(err.contains("bad token"), "unexpected error: {err}");
    }

    // Jump-to-live must not hang forever when no live keyframe arrives.
    #[tokio::test]
    async fn fresh_join_times_out_without_live_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();

        let mut cur_init = testmkv::init();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                500,
                false,
                Duration::from_millis(200),
            ),
        )
        .await
        .expect("fresh_join must time out on its own");
        let err = res
            .err()
            .expect("no live keyframe should fail the jump")
            .to_string();
        assert!(err.contains("no live keyframe"), "unexpected error: {err}");

        // Empty room with no publisher at all: the wait must bound read_init too.
        let mut empty_init = testmkv::init();
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            fresh_join(
                addr,
                &cert,
                "empty-room",
                "tok",
                &mut empty_init,
                0,
                false,
                Duration::from_millis(200),
            ),
        )
        .await
        .expect("fresh_join must time out when no publisher exists");
        assert!(res.is_err(), "empty room must fail the jump");
    }

    // UDP proxy so a test can point a viewer at a new relay without rebinding
    // the same port.
    async fn udp_proxy(
        backend: SocketAddr,
    ) -> (SocketAddr, tokio::sync::watch::Sender<SocketAddr>) {
        let front = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let front_addr = front.local_addr().unwrap();
        let back = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (tx, rx) = tokio::sync::watch::channel(backend);
        tokio::spawn(async move {
            let mut client: Option<SocketAddr> = None;
            let mut front_buf = vec![0u8; 64 * 1024];
            let mut back_buf = vec![0u8; 64 * 1024];
            loop {
                tokio::select! {
                    r = front.recv_from(&mut front_buf) => {
                        let Ok((n, from)) = r else { continue };
                        client = Some(from);
                        let target = *rx.borrow();
                        let _ = back.send_to(&front_buf[..n], target).await;
                    }
                    r = back.recv_from(&mut back_buf) => {
                        let Ok((n, _)) = r else { continue };
                        if let Some(c) = client {
                            let _ = front.send_to(&back_buf[..n], c).await;
                        }
                    }
                }
            }
        });
        (front_addr, tx)
    }

    // Run a viewer across a relay restart (new server, same cert, fresh room)
    // and return what it wrote to stdout. Publisher 2's stream has a keyframe
    // at TC 200, which the viewer splices after its last played Cluster (TC 100).
    async fn run_relay_restart_case(spool_mb: u64) -> Vec<u8> {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(
                    Duration::from_millis(3000),
                    view_spool(proxy_addr, &cert, "live", "tok", spool_mb, None, &mut buf),
                )
                .await;
                buf
            }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;

        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        stream1.extend(cluster_at(100, false, b"b"));
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Start a new relay, point the proxy at it, then kill the old relay.
        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let mut stream2 = init.clone();
        stream2.extend(cluster_at(0, true, b"x"));
        stream2.extend(cluster_at(100, false, b"y"));
        stream2.extend(cluster_at(200, true, b"z"));
        publish(addr2, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();

        viewer.await.unwrap()
    }

    #[tokio::test]
    async fn viewer_reconnects_direct_pipe() {
        let got = run_relay_restart_case(0).await;
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, testmkv::init());
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    #[tokio::test]
    async fn viewer_reconnects_with_spool() {
        let got = run_relay_restart_case(1).await;
        let (got_init, tcs) = split_stream(&got).await;
        assert_eq!(got_init, testmkv::init());
        assert_eq!(tcs, vec![0, 100, 200]);
    }

    // A viewer whose initial join loses the connection (relay restarts before
    // any stream started) must retry instead of exiting.
    #[tokio::test]
    async fn viewer_retries_initial_join_after_relay_restart() {
        let (cfg, cert) = server_config().unwrap();
        let endpoint = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        let control = endpoint.clone();
        let _server1 = tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        let (proxy_addr, proxy_target) = udp_proxy(addr).await;

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move {
                let mut buf = Vec::new();
                let _ = tokio::time::timeout(
                    Duration::from_secs(4),
                    view(proxy_addr, &cert, "live", "tok", &mut buf),
                )
                .await;
                buf
            }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;

        // Restart the relay while the viewer is still waiting for its first stream.
        let endpoint2 = Endpoint::server(cfg.clone(), "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr2 = endpoint2.local_addr().unwrap();
        let _server2 = tokio::spawn(run(
            endpoint2,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        proxy_target.send(addr2).unwrap();
        control.close(0u32.into(), b"restart");

        let mut stream = testmkv::init();
        stream.extend(cluster_at(0, true, b"a"));
        publish(addr2, &cert, "live", "tok", &stream[..])
            .await
            .unwrap();

        assert_eq!(
            viewer.await.unwrap(),
            stream,
            "viewer must retry its initial join after a relay restart"
        );
    }

    // A reconnected Cluster whose payload does not start with a Timecode cannot
    // be rebased: the relay falls back to a new Matroska segment.
    #[tokio::test]
    async fn reconnect_without_leading_timecode_falls_back() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let mut stream1 = init.clone();
        stream1.extend(cluster_at(0, true, b"a"));
        let mut stream2 = init.clone();
        stream2.extend(cluster_without_timecode(true, b"b"));

        let viewer = tokio::spawn({
            let cert = cert.clone();
            async move { view_for(addr, &cert, "live", "tok", Duration::from_millis(1500)).await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        publish(addr, &cert, "live", "tok", &stream1[..])
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        publish(addr, &cert, "live", "tok", &stream2[..])
            .await
            .unwrap();
        let got = viewer.await.unwrap();

        let mut want = stream1;
        want.extend(&stream2);
        assert_eq!(
            got, want,
            "unrewritable Cluster must fall back to a new Matroska stream"
        );
    }

    // Cluster with an explicit Timecode (testmkv::cluster hardcodes 0).
    fn cluster_at(tc_ms: u16, keyframe: bool, payload: &[u8]) -> Vec<u8> {
        let mut body = testmkv::el(&[0xE7], &tc_ms.to_be_bytes());
        body.extend(testmkv::simple_block(1, keyframe, payload));
        body.extend(testmkv::simple_block(2, true, b"aud"));
        testmkv::el(&[0x1F, 0x43, 0xB6, 0x75], &body)
    }

    async fn spawn_server(cert_out: &mut Vec<u8>) -> SocketAddr {
        let (cfg, cert) = server_config().unwrap();
        *cert_out = cert;
        let endpoint = Endpoint::server(cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = endpoint.local_addr().unwrap();
        tokio::spawn(run(
            endpoint,
            Arc::new(Mutex::new(HashMap::new())),
            Arc::new("tok".to_string()),
            4,
            DEFAULT_MAX_INIT_MB,
            PUBLISHER_IDLE_TIMEOUT,
        ));
        addr
    }

    #[test]
    fn token_match_is_length_independent() {
        assert!(token_matches("secret", "secret"));
        assert!(!token_matches("secret", "secreT"));
        assert!(!token_matches("sec", "secret"));
        assert!(!token_matches("secret", "sec"));
        assert!(!token_matches("", "x"));
        let long = "x".repeat(MAX_HANDSHAKE + 1);
        assert!(!token_matches(&long, &long));
    }

    #[test]
    fn token_validation() {
        assert!(valid_token("secret"));
        assert!(!valid_token(""));
        assert!(!valid_token("with space"));
        assert!(!valid_token("line\nbreak"));
        assert!(valid_token(&"x".repeat(189)));
        assert!(!valid_token(&"x".repeat(190)));
    }

    // A generated cert + PKCS#8 key can be reloaded to rebuild the TLS config.
    #[test]
    fn cert_identity_roundtrips() {
        let ck = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert = ck.cert.der().to_vec();
        let key = ck.key_pair.serialize_der();
        assert!(build_server_config(&cert, &key).is_ok());
        assert!(build_server_config(&cert, &[0u8; 32]).is_err());
    }

    // Jump-to-live splice: skips snapshot clusters before min_tc and non-keyframe
    // clusters, then returns the next live keyframe Cluster whole.
    #[tokio::test]
    async fn jump_splice_skips_to_next_live_keyframe() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init = testmkv::init();
        let kf100 = cluster_at(100, true, b"k1");
        let delta200 = cluster_at(200, false, b"d2");
        let kf300 = cluster_at(300, true, b"k3");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init).await.unwrap();
        send.write_all(&kf100).await.unwrap();
        send.write_all(&delta200).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let late = kf300.clone();
        let publisher = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(150)).await;
            send.write_all(&late).await.unwrap();
            tokio::time::sleep(Duration::from_millis(500)).await;
            let _ = send.finish();
        });

        let mut cur_init = init.clone();
        let (_ep, _conn, _uni, kept) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                250,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump splice timed out")
        .unwrap();
        publisher.await.unwrap();
        assert_eq!(kept, kf300);
        assert_eq!(cur_init, init, "same Tracks must not rewrite init");
    }

    // Jump-to-live across a Tracks change: appends the new init + first Cluster
    // header and updates the tracked current init.
    #[tokio::test]
    async fn jump_tracks_changed_returns_new_init() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let init2 = init_with_track(&[1], b"cp1");
        let c = cluster_at(500, true, b"k");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init2).await.unwrap();
        send.write_all(&c).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut cur_init = init_with_track(&[1], b"cp2");
        let (_ep, _conn, _uni, pending) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                0,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump timed out")
        .unwrap();
        assert_eq!(cur_init, init2);
        let mut want = init2;
        want.extend_from_slice(&c[..5]); // first Cluster's header only
        assert_eq!(pending, want);
        drop(send);
    }

    // A fresh join whose init differs only in volatile fields (Void padding,
    // DateUTC, TrackUID) still splices under the existing init.
    #[tokio::test]
    async fn jump_volatile_init_difference_splices() {
        let mut cert = Vec::new();
        let addr = spawn_server(&mut cert).await;
        let mut init2 = testmkv::init();
        init2.extend(testmkv::el(&[0xEC], b"x")); // extra Void element only
        let c = cluster_at(500, true, b"k");

        let (_pub_ep, pub_conn) = connect(addr, &cert).await.unwrap();
        let (mut send, _recv) = pub_conn.open_bi().await.unwrap();
        send.write_all(b"P live tok\n").await.unwrap();
        send.write_all(&init2).await.unwrap();
        send.write_all(&c).await.unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut cur_init = testmkv::init();
        let (_ep, _conn, _uni, kept) = tokio::time::timeout(
            Duration::from_secs(3),
            fresh_join(
                addr,
                &cert,
                "live",
                "tok",
                &mut cur_init,
                0,
                false,
                Duration::from_secs(3),
            ),
        )
        .await
        .expect("jump timed out")
        .unwrap();
        assert_eq!(cur_init, testmkv::init(), "compatible init must not change");
        assert_eq!(kept, c, "splice cluster only, no second init");
        drop(send);
    }
