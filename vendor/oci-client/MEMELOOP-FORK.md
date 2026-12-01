# OCI client timestamp backport

This is the Apache-2.0 source tree of [`oci-client` v0.17.0](https://github.com/oras-project/rust-oci-client/tree/1f9a41e49158634cf590903981162fa67ffdf039), with the timestamp migration from [upstream PR 330](https://github.com/oras-project/rust-oci-client/pull/330) backported to `Cargo.toml` and `src/config.rs`. `ConfigFile.created` and `History.created` now use `jiff::Timestamp` rather than `chrono::DateTime`. Registry transport, credentials, signature policy and digest verification are unchanged. Keep the original `LICENSE` with distributions.

For reproducibility, the upstream Git tree is `b8434fe0ec35248402ab5e46d695d7e0812b5a74`; the backported tree before adding this notice is `ab35e93416951e98c6069561811ca862e5da0326`. All other upstream files, including the registry test fixture, are retained. Remove the override when a maintained upstream release passes the installer contracts.
