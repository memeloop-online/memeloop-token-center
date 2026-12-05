# Duration compatibility

This private, standard-library-only crate maintains the accepted duration grammar
for Object Store configuration and Cucumber retry arguments. Only Object Store
uses its formatter. The fixed ASCII `us` spelling matches the existing product.

The implementation derives from `src/duration.rs` in humantime 2.4.0, crates.io
archive SHA-256 `15cdd26707701c53297e2fa6afb323d55fbc1d0810c3aec078ae3ef0424c3c15`.
The original authors' MIT and Apache-2.0 terms are preserved alongside this file.
It is locally maintained compatibility code, not a patched upstream release.

Review upstream duration fixes and advisories when updating either consumer or
preparing a release. Update this crate once, run its corpus and both consumers'
contracts, and keep signing and timestamp tests independent. Retire it when a
maintained replacement passes the same acceptance, precise duration, overflow,
and formatter contracts, or both consumers cease to use this grammar.
