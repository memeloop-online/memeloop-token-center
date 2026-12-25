# Backend provisioning and weekly allowances

For a prepaid credential, set `body.policy = { weekly_budget: "10.00" }` and omit `initial_balance` or set it to `"0"`. The account receives 10 currency units immediately. Every seven days from the first grant, the worker restores the allowance to 10 without carrying unused funds forward. Editing the amount preserves spending already recorded in that cycle. Clearing the weekly budget withdraws unused allowance and ends renewal.

## Prepare a service credential

Ask an administrator for a tenant-bound service credential. Provisioning requires `keys:write`; cycle reconciliation requires `entitlements:write`. Separate jobs can use separate credentials. Neither needs service credential administration.

Scopes apply across the tenant. `keys:write` also allows managing other credentials in that tenant and setting initial balances. Application names, user ID prefixes and separate secrets do not isolate applications within a tenant. Use separate tenants for mutually untrusted applications or a trusted broker that checks account ownership, routes and amounts.

Both operation pages provide Node.js examples generated from OpenAPI. Set `MTC_CONTROL_ORIGIN` (HTTPS control-plane origin), `MTC_SERVICE_SECRET` (service credential) and `MTC_IDEMPOTENCY_KEY` (stable identifier for one business operation) on the trusted backend. These examples write data. Replace sample values and integrate secure storage before running. Never send a service credential to a browser or use it for inference.

## Provision once

1. Open [Create a client credential](../api/createClientCredential.md). Replace the tenant, stable user ID, alias, currency and authorized route group UUID. Start at zero balance for cycle funding to avoid crediting the account twice.
2. Persist an idempotency key such as `app:member-42:create:v1`. On 201, store `result.key` in a secret manager and associate `key_id` and `account_id` with the user. Reuse this account in subsequent weeks.
3. After a timeout, retry the same request with the same tenant and idempotency key. The provisioning response can be replayed for 24 hours. If it has expired, locate the original account and arrange authorized rotation. Do not provision again with another key.

## Use an external subscription schedule

For Monday resets or contract-specific billing dates, leave `weekly_budget` unset and reconcile entitlements from the application backend.

Use [Reconcile an entitlement](../api/reconcileEntitlement.md) with the returned `account_id`. Keep the provider, subscription ID and currency stable. Compute weekly boundaries in the business time zone; the example uses Unix milliseconds. `desired` is the target total for the cycle, not an increment. Use decimal strings with up to six fractional digits.

Start with version 1 and a separate idempotency key such as `app:member-42:week-2026-01-05:v1`. Next week change the cycle ID and boundaries, increment the subscription version and choose a new idempotency key. Reconciliation withdraws the previous cycle's revocable remainder and funds the new cycle. **Schedule reconciliation in your application.** An end timestamp alone does not create the next cycle. On termination, [cancel the entitlement](../api/cancelEntitlement.md).

Retry the same event with the original body and idempotency key. On 409, check the version, cycle and idempotency key before proceeding. If provisioning succeeded but initial funding failed, retry only the funding step.

## Limit rolling spend only

For independently funded accounts and credentials created with a positive initial balance, `weekly_budget` caps spending over the last 168 hours. Pending reservations also reduce available headroom.
