# Object store timestamp and duration compatibility backport

Upstream Apache Arrow object_store 0.14.1, tag `v0.14.1` / commit
`c7316d29face118e7409eead0cda098f38589428`.
Crates.io archive SHA-256:
`d354792e39fa5f0009e47623cf8b15b099bf9a652fa55c6f817fe28ac84fea50`.

Use the maintained time 0.3.55 API for object metadata, conditional headers,
credential lifetimes and signing dates. RFC 3339 credential payloads retain
their string representation; HTTP and signing formats remain explicit UTC.
Use the exact standard-library duration parser and formatter from
humantime 2.4.0's duration module (archive SHA-256
`15cdd26707701c53297e2fa6afb323d55fbc1d0810c3aec078ae3ef0424c3c15`)
under the corresponding duration-LICENSE files to preserve accepted
configuration grammar and output while retiring the unmaintained crate edge.
Upstream issue tracking for duration config: apache/arrow-rs-object-store#908.
Remove the fork when upstream provides equivalent maintained date and duration APIs.
