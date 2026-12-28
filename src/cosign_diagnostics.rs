// Shared wire labels. Neither the installer nor the host needs the other's feature.
pub(crate) const PATTERNS: &[(&str, &str)] = &[
    ("no space left on device", "storage_full"),
    ("permission denied", "permission_denied"),
    (
        "x509: certificate signed by unknown authority",
        "tls_authority",
    ),
    ("no such host", "dns"),
    ("context deadline exceeded", "deadline"),
    ("i/o timeout", "deadline"),
    ("connection refused", "connection_refused"),
    ("network is unreachable", "network_unreachable"),
    ("connection reset by peer", "connection_reset"),
    ("unexpected EOF", "unexpected_eof"),
    ("MANIFEST_UNKNOWN", "manifest_unknown"),
    ("BLOB_UNKNOWN", "blob_unknown"),
    ("TOOMANYREQUESTS", "registry_rate_limit"),
    ("no signatures found", "no_signatures_found"),
    ("no matching signatures", "no_matching_signatures"),
];
