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

fn build_client() -> Client {
    Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .http1_only()
        .build()
        .unwrap()
}
