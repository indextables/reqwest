#![cfg(feature = "rustls-tls-native-roots")]

use reqwest::{Client, ClientBuilder};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

#[test]
fn a_scoped_build_can_share_the_resulting_rustls_config() {
    let captured = Arc::new(Mutex::new(None));
    let save = captured.clone();
    ClientBuilder::with_rustls_config_hook(
        move |config| *save.lock().unwrap() = Some(config.clone()),
        build_client,
    );
    let config = captured.lock().unwrap().take().unwrap();
    assert_eq!(config.alpn_protocols, [b"http/1.1".to_vec()]);
    Client::builder()
        .use_preconfigured_tls(config)
        .build()
        .unwrap();
    assert!(captured.lock().unwrap().is_none(), "the hook was removed");
}

#[test]
fn nested_hook_is_removed_on_unwind() {
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let outer = hook_calls.clone();
    ClientBuilder::with_rustls_config_hook(
        move |_| {
            outer.fetch_add(1, Ordering::Relaxed);
        },
        || {
            let panic = std::panic::catch_unwind(|| {
                ClientBuilder::with_rustls_config_hook(|_| panic!("inner hook"), build_client)
            })
            .unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"inner hook"));
            build_client();
        },
    );
    build_client();
    assert_eq!(hook_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn native_root_loader_runs_before_config_capture_and_its_owner_follows_the_verifier() {
    let owner = Arc::new(());
    let weak = Arc::downgrade(&owner);
    let captured = Arc::new(Mutex::new(None));
    let save = captured.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let client = ClientBuilder::with_rustls_native_certs(
        move || {
            count.fetch_add(1, Ordering::Relaxed);
            let roots = rustls_native_certs::load_native_certs();
            assert!(
                !roots.certs.is_empty(),
                "the test needs a native trust store"
            );
            Ok((roots, owner.clone()))
        },
        || {
            ClientBuilder::with_rustls_config_hook(
                move |config| *save.lock().unwrap() = Some(config.clone()),
                || Client::builder().use_rustls_tls().build().unwrap(),
            )
        },
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    drop(client);
    let config = captured.lock().unwrap().take().unwrap();
    assert!(
        weak.upgrade().is_some(),
        "the shared verifier still owns the load"
    );
    drop(config);
    assert!(weak.upgrade().is_none(), "the last verifier retired");
}

fn build_client() -> Client {
    Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .http1_only()
        .build()
        .unwrap()
}
