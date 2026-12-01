# Cucumber Rust development dependency

Source: crates.io cucumber 0.23.0, upstream git commit
`022fc0b54dcb2af10879dc0065de022e9db3b0f4`, crate archive SHA-256
`96a87e18d925b19ebe0fd47ea45316abd216d81ec0879c2448c3f9a0e9da62be`.
The licensed crate code, tests and normalized Cargo manifest are kept here.
The test runner remains a development dependency.

The retry CLI and tags use only the parser from the shared
[duration-compat](../duration-compat/README.md) library.
Remove this fork when upstream replaces the dependency in a tagged release.
