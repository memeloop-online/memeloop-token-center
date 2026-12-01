# Cucumber Rust development dependency

Source: crates.io cucumber 0.23.0, upstream git commit
`022fc0b54dcb2af10879dc0065de022e9db3b0f4`, crate archive SHA-256
`96a87e18d925b19ebe0fd47ea45316abd216d81ec0879c2448c3f9a0e9da62be`.
The licensed crate code, tests and normalized Cargo manifest are kept here.
The test runner remains a development dependency.

Replace the unmaintained humantime crate edge (RUSTSEC-2026-0542) with
its audited, standard-library-only duration parser so retry delay arguments
and scenario tags retain their exact grammar. No timestamp or formatting
code is copied. Parser source: crates.io humantime 2.4.0 src/duration.rs,
crate archive SHA-256
`15cdd26707701c53297e2fa6afb323d55fbc1d0810c3aec078ae3ef0424c3c15`.
The parser's MIT and Apache-2.0 terms are in retry-duration-LICENSE-*.
Remove this fork when upstream replaces the dependency in a tagged release.
