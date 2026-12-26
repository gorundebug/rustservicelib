use super::*;

#[test]
fn verification_barrier_rejection_and_recovery() {
    for panic in [false, true] {
        let env = RuntimeEnvironment::default();
        let initial = env.runtime_config();
        let next = Arc::new(RuntimeConfig::default());
        let rejected = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let calls = Arc::new(Mutex::new(Vec::new()));
        for name in ["first", "last"] {
            let reject = rejected.clone();
            let verify_calls = calls.clone();
            let apply_calls = calls.clone();
            let owner = env.clone();
            let old = initial.clone();
            env.register_config_listener(Arc::new(ConfigListenerFunctions {
                verify: move |_: &RuntimeConfig| {
                    assert!(Arc::ptr_eq(&owner.runtime_config(), &old));
                    verify_calls.lock().unwrap().push(format!("verify:{name}"));
                    if name == "first" && reject.load(Ordering::Relaxed) {
                        if panic {
                            panic!("invalid")
                        }
                        return Err(RuntimeError::InvalidConfiguration("invalid".into()));
                    }
                    Ok(())
                },
                apply: move |_: &RuntimeConfig| {
                    apply_calls.lock().unwrap().push(format!("apply:{name}"));
                },
            }));
        }
        assert!(env.publish_runtime_config(next.clone()).is_err());
        assert!(Arc::ptr_eq(&env.runtime_config(), &initial));
        assert_eq!(*calls.lock().unwrap(), vec!["verify:first", "verify:last"]);
        calls.lock().unwrap().clear();
        rejected.store(false, Ordering::Relaxed);
        env.publish_runtime_config(next).unwrap();
        assert_eq!(
            *calls.lock().unwrap(),
            vec!["verify:first", "verify:last", "apply:first", "apply:last"]
        );
        env.close_config_listeners();
    }
}
#[test]
fn apply_panic_propagates() {
    let env = RuntimeEnvironment::default();
    env.register_config_listener(Arc::new(ConfigListenerFunctions {
        verify: |_: &RuntimeConfig| Ok(()),
        apply: |_: &RuntimeConfig| panic!("impossible"),
    }));
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || env.publish_runtime_config(Arc::new(RuntimeConfig::default()))
        ))
        .is_err()
    );
}

#[test]
fn shutdown_joins_in_progress_notification() {
    let env = RuntimeEnvironment::default();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let completed_callback = completed.clone();
    env.register_config_listener(Arc::new(ConfigListenerFunctions {
        verify: |_: &RuntimeConfig| Ok(()),
        apply: move |_: &RuntimeConfig| {
            entered_tx.send(()).unwrap();
            release_rx.lock().unwrap().recv().unwrap();
            completed_callback.store(true, std::sync::atomic::Ordering::Release);
        },
    }));
    let publishing = env.clone();
    let publisher = std::thread::spawn(move || {
        publishing.publish_runtime_config(Arc::new(RuntimeConfig::default()))
    });
    entered_rx.recv().unwrap();
    let closing = env.clone();
    let closer = std::thread::spawn(move || {
        closing.close_config_listeners();
        assert!(completed.load(std::sync::atomic::Ordering::Acquire));
    });
    release_tx.send(()).unwrap();
    publisher.join().unwrap().unwrap();
    closer.join().unwrap();
}
