# Third-party notices

MemeLoop Token Center depends on third-party open-source software. Published
container images include image-level SPDX SBOM and SLSA provenance evidence.

The distributed release artifact also contains these separately identifiable
components:

- Sigstore Cosign, official `v3.1.4` Linux amd64 release binary, pinned to
  SHA-256 `424e2c97d0b45fd7a6b608a87f090f35633f4c23ece5f092d48bba11aaf4bbfa`.
  Its release SBOM records Go `1.27.3` and `github.com/klauspost/compress v1.20.1`.
  Its upstream Apache-2.0 license from commit
  `0e48502cf5ef34e2e60bbd3617aa19945712f705` is included
  as `third-party-licenses/cosign-LICENSE`.
- The source-vendored `rust_decimal` crate. Its MIT license is included as
  `third-party-licenses/rust_decimal-LICENSE`.
- The source-vendored `oci-client` 0.17.0 crate includes the upstream timestamp
  migration described in `vendor/oci-client/MEMELOOP-FORK.md`. Its Apache-2.0
  license is included as `third-party-licenses/oci-client-LICENSE`.

- The source-vendored `wreq-util` 3.0.0-rc.14 crate, with only its zstd
  dependency constraint updated. Its Apache-2.0 license is included as
  `third-party-licenses/wreq-util-LICENSE`. The authenticated upstream archive
  and manifest patch are documented in `vendor/wreq-util/MEMELOOP-FORK.md`.

- Apache Arrow Object Store 0.14.1, with timestamp and duration compatibility changes. Its Apache-2.0 license and upstream attribution are included as `third-party-licenses/object_store-LICENSE` and `third-party-licenses/object_store-NOTICE`.
- Object Store and Cucumber use the same duration compatibility library, derived from humantime 2.4.0, copyright the humantime contributors. Its Apache-2.0 and MIT terms are included as `third-party-licenses/humantime-duration-LICENSE-APACHE` and `third-party-licenses/humantime-duration-LICENSE-MIT`.

These notices do not replace or modify the licenses of any dependency.
