#![no_std]
#![no_main]

use hyperflux_fluxos::fluxos::runtime;
use hyperflux_fluxos::serial_println;

hyperflux_fluxos::entry!(main);

fn main() {
    let mut args = runtime::args();
    match args.next() {
        None => {
            assert!(
                runtime::env().next().is_none(),
                "empty env should iterate as empty"
            );
            assert!(
                runtime::env_var("MODE").is_none(),
                "missing env var should stay absent"
            );
            assert!(
                runtime::config_blob().is_empty(),
                "empty config blob should be exposed as an empty slice"
            );
            serial_println!("api_runtime_config: empty");
        }
        Some(first) => {
            assert_eq!(first, "guest-app");
            assert_eq!(args.next(), Some("--mode"));
            assert_eq!(args.next(), Some("serve"));
            assert_eq!(args.next(), None);

            let mut env = runtime::env();
            assert_eq!(env.next(), Some(("MODE", "serve")));
            assert_eq!(env.next(), Some(("PORT", "8080")));
            assert_eq!(env.next(), None);
            assert_eq!(runtime::env_var("MODE"), Some("serve"));
            assert_eq!(runtime::env_var("PORT"), Some("8080"));
            assert_eq!(runtime::env_var("MISSING"), None);
            assert_eq!(runtime::config_blob(), b"guest-config-v1");
            serial_println!("api_runtime_config: populated");
        }
    }

    serial_println!("api_runtime_config: success");
}
