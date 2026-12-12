# Archive object backend binding

The archive can bind an additional object backend alongside the primary archive.
A binding identifies a stable object store; changing its address, bucket or
region changes its identity. Credentials may rotate without changing identity.

New archive writes use the primary unless the configured placement policy
selects the bound backend. Scoped response placement uses the authenticated
tenant and key. An already recorded attempt, object, or receipt keeps its
original backend through retries, promotion and cleanup.

Unqualified locations and older staging records without a backend identity
refer to the primary. Qualified locations use the exact recorded identity.
The historical locator labels remain part of the storage format. If a recorded
binding is unavailable or does not match the configuration, reads and cleanup
fail without looking for the object in another backend.

Apply binding configuration and write placement together when upgrading all
archive readers and writers. Keep the original backend bound while existing
objects or pending receipts still require it.
