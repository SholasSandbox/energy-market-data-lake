# Domain 1 Evidence - Billing Console IAM Access Activation - 2026-09-02

## Status

Completed by the account owner outside Codex. The Organizations management
account Billing and Cost Management setting now shows IAM user and role access
to billing information as `Activated`.

## Trigger

The Billing and Cost Management home page showed Cost Explorer
`AccessDeniedException` panels for a management-account session. The reported
error context included `IAM user access not activated`, which blocked the
planned least-privilege `BillingAdmin` IAM Identity Center path from using the
Billing console and Cost Explorer pages.

## Target And Scope

- Account: Organizations management account `[redacted-account]`.
- Control: IAM user and role access to Billing information.
- Change actor: account owner using the management-account root-user sign-in
  flow with MFA.
- Region: Billing and Cost Management global console context.

This evidence does not authorize or record any IAM Identity Center assignment,
budget, payment, tax, contact, Organizations, SCP, Security Tooling, workload,
Cost Optimization Hub, or delegated-administrator change.

## Evidence Source

At 2026-09-02T09:11:56Z, the user provided a console screenshot showing:

- heading: `IAM user and role access to Billing information`;
- setting: `IAM user/role access to billing information`;
- state: `Activated`.

The screenshot itself is not committed because this repository is public and
root-session/browser evidence should remain private.

## Expected Effect

IAM users and roles, including IAM Identity Center-created roles, can now be
granted Billing and Cost Management console access through IAM policy in the
management account. This activation does not grant access by itself; the
follow-on `BillingAdmin` permission set and management-account assignment still
need a separate bounded implementation step and validation.

## Validation Boundary

The next validation must use a fresh IAM Identity Center session after the
`BillingAdmin` assignment is created. Success means the intended role can view
Billing home, Budgets, Cost Explorer, and approved cost-allocation-tag
information without receiving the prior `IAM user access not activated`
message.

## Public Evidence Boundary

Do not commit:

- the screenshot;
- root email, MFA details, browser state, source IP, or root-session metadata;
- payment, tax, address, account-contact, or billing-instrument data;
- exact private owner or notification-recipient details.

## SAP-C02 Relevance

This supports Domain 1 by showing the correct root-only prerequisite for
federated billing access, while preserving least privilege, short-lived
Identity Center roles, and separation from workload and security delegated
administration.
