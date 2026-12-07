CREATE TABLE operator_identity_links (
    link_id TEXT NOT NULL UNIQUE,
    issuer TEXT NOT NULL,
    subject TEXT NOT NULL,
    service_principal_id TEXT NOT NULL UNIQUE REFERENCES service_principals(id),
    PRIMARY KEY (issuer, subject)
);
