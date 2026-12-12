use super::*;

#[test]
fn accepted_snapshot_delivery_and_shutdown() {
    let env = RuntimeEnvironment::default();
    let initial = env.runtime_config();
    let next = Arc::new(RuntimeConfig::default());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let owner = env.clone();
    let observed = calls.clone();
    let expected = next.clone();
    env.register_config_listener(Arc::new(move |snapshot| {
        assert!(Arc::ptr_eq(&snapshot, &expected));
        assert!(Arc::ptr_eq(&owner.runtime_config(), &snapshot));
        observed.lock().unwrap().push("first");
        let late = observed.clone();
        owner.register_config_listener(Arc::new(move |_| late.lock().unwrap().push("late")));
    }));
    env.register_config_listener(Arc::new(|_| panic!("observer failure")));
    let observed = calls.clone();
    env.register_config_listener(Arc::new(move |_| observed.lock().unwrap().push("last")));
    assert!(calls.lock().unwrap().is_empty());
    assert!(Arc::ptr_eq(&env.runtime_config(), &initial));
    env.publish_runtime_config(next.clone());
    assert_eq!(*calls.lock().unwrap(), vec!["first", "last"]);
    calls.lock().unwrap().clear();
    env.publish_runtime_config(next);
    assert_eq!(*calls.lock().unwrap(), vec!["first", "last", "late"]);
    env.close_config_listeners();
    calls.lock().unwrap().clear();
    env.publish_runtime_config(initial);
    assert!(calls.lock().unwrap().is_empty());
}

#[test]
fn shutdown_joins_in_progress_notification() {
    let env = RuntimeEnvironment::default();
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let completed_callback = completed.clone();
    env.register_config_listener(Arc::new(move |_| {
        entered_tx.send(()).unwrap();
        release_rx.lock().unwrap().recv().unwrap();
        completed_callback.store(true, std::sync::atomic::Ordering::Release);
    }));
    let publishing = env.clone();
    let publisher = std::thread::spawn(move || publishing.publish_runtime_config(Arc::new(RuntimeConfig::default())));
    entered_rx.recv().unwrap();
    let closing = env.clone();
    let closer = std::thread::spawn(move || {
        closing.close_config_listeners();
        assert!(completed.load(std::sync::atomic::Ordering::Acquire));
    });
    release_tx.send(()).unwrap();
    publisher.join().unwrap();
    closer.join().unwrap();
}
