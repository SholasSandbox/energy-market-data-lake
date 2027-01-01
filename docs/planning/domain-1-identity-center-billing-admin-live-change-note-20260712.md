# Domain 1 Governance Change Note - BillingAdmin IAM Identity Center Assignment - Pending

## Status

The 2026-09-02 Cost Explorer access-denied incident moved this note from
design-only readiness into a bounded live-fix path. The root-only Billing
console IAM-access prerequisite is now complete, based on account-owner
attestation and public-safe console evidence recorded in
`docs/evidence/domain1-governance-billing-root-iam-access-activation-20260902.md`.

Codex must not handle root credentials, store root-session evidence, or perform
non-billing root-user activity. After the root-only gate is complete, the
follow-on IAM Identity Center assignment can proceed under the exact
management-account `BillingAdmin` boundary below.

This is deliberately separate from the future budget-change note. A billing
permission-set rollout must not be bundled with budget creation, threshold
updates, notification changes, tag changes, or any Organizations action.

## Target Account and Scope

| Field | Intended boundary |
|---|---|
| Target account | Organizations management account only |
| Identity Center scope | One future `BillingAdmin` permission set and the dedicated `billing-admins` Workforce Identity group only |
| Session duration | `PT1H` |
| Region | IAM Identity Center home Region; Billing, Budgets, and Cost Explorer use their applicable AWS endpoints |
| Excluded accounts | Lakehouse workload, Security Tooling, Security Log Archive, sandbox, and closed legacy account |

This is not an AWS Organizations delegated-administrator migration. AWS Billing
and Cost Management remains a management-account billing authority path; the
Security Tooling account remains the home for security delegated-administrator
services only.

## 2026-09-02 Incident Trigger

The AWS Billing and Cost Management home page returned Cost Explorer
`AccessDeniedException` panels for the management-account session, including
the service context `Cost Explorer` and the message `IAM user access not
activated`. The screenshot and raw request details are private incident
evidence and must not be committed to this public repository.

Resolved prerequisite: the management account has now completed the
account-level Billing console setting that allows IAM users and roles,
including IAM Identity Center-created roles, to access Billing and Cost
Management console pages when they also have suitable IAM permissions.

## Proposed Change

Use a two-step change sequence:

1. Root prerequisite: sign in as the management-account root user, activate
   IAM access to the Billing and Cost Management console, capture only a
   public-safe outcome statement, then sign out. Completed 2026-09-02; see
   `docs/evidence/domain1-governance-billing-root-iam-access-activation-20260902.md`.
2. Identity Center access: create or update the `BillingAdmin` permission set
   with `PT1H`, attach billing and cost-management read access sufficient for
   Billing home, Budgets view, Cost Explorer, and cost-allocation-tag review,
   and assign the `billing-admins` group in the management account only.

For the immediate access-denied fix, prefer the read-only AWS managed
`AWSBillingReadOnlyAccess` policy over the broader job-function `Billing`
policy. The existing custom inline policy example remains the candidate future
budget-update boundary, but do not attach or exercise budget write access until
a separate budget-change approval explicitly permits it. If validation shows a
small inline read add-on is needed for Cost Explorer forecast panels, validate
that policy with IAM Access Analyzer before provisioning it.

The primary/backup owners and group membership remain intentionally unpopulated.
Without them, this is not ready for the Identity Center assignment step.

## Current Evidence

- `BillingAdmin` remains design-only; its accepted group, session, and policy
  boundary are recorded in
  `docs/planning/domain-1-billing-admin-foundation-design-20260713.md`.
- The budget and notification ownership decision remains pending stronger cost
  evidence and private owner confirmation in
  `docs/planning/domain-1-budget-threshold-notification-ownership-decision-20260712.md`.
- Existing `SecurityAudit`, `SecurityToolingAdmin`, and management-only
  emergency paths are outside this change.
- The root-only Billing console IAM-access prerequisite is complete via
  `docs/evidence/domain1-governance-billing-root-iam-access-activation-20260902.md`.
- AWS documentation confirms that IAM users and roles cannot access the
  Billing and Cost Management console by default until the account root user
  activates IAM access, and that activation alone still requires appropriate
  IAM permissions on the role.

## Required Immediate Precheck

Immediately before any execution, capture public-safe read-only evidence of:

1. the management-account AWS identity and IAM Identity Center instance;
2. the root-only Billing console IAM-access setting outcome recorded in the
   public-safe evidence note, without storing root-session details;
3. the target group and its membership count, without publishing personal data;
4. `BillingAdmin` absence or the exact current permission-set state;
5. management-account assignment counts for the target group and all
   `AdministratorAccess`, `BreakGlassAdmin`, and `BillingAdmin` paths;
6. the final policy or AWS managed policy attachment boundary and IAM Access
   Analyzer results for any custom inline policy; and
7. representative allowed and denied policy simulation results.

Stop if the policy, principal/group scope, target account, or existing
assignment state differs from the approved change request.

## Completed Root-Only Billing Console Prerequisite

The only root-user activity in scope was:

1. Use the standard AWS root-user sign-in flow for the Organizations
   management account, not the AWS access portal and not an IAM user.
2. Complete MFA.
3. In Billing and Cost Management account settings, activate IAM access to the
   Billing and Cost Management console.
4. Record only the date, target account, setting outcome, and signer role in
   private notes or a redacted evidence summary.
5. Sign out of the root session immediately.

The user confirmed completion on 2026-09-02 with a console screenshot showing
the setting as `Activated`. The screenshot itself remains outside the public
repository.

Out of scope: payment methods, tax settings, account contact values, budget
thresholds, cost-allocation-tag status changes, Cost Optimization Hub
delegated administration, Security Tooling changes, SCPs, workload resources,
and any root credential storage.

## Expected Blast Radius

The root prerequisite only changes whether IAM users and roles can use Billing
and Cost Management console pages in the management account. It does not grant
access by itself.

The Identity Center step grants new portal access for the approved Workforce
Identity group in the management account only. The immediate fix is read-only
for billing and cost visibility. Budget threshold, notification, tag, payment,
tax, Organizations, SCP, workload, and security-service changes remain outside
this change.

## Rollback

Delete only the new `BillingAdmin` management-account assignment and wait for
the deletion request to succeed. Confirm the permission set is no longer
available in the affected portal. Do not alter existing routine administrator,
auditor, or emergency assignments. Permission-set deletion, if later desired,
is a separately reviewed cleanup decision.

Do not reverse the root IAM-access activation casually once a least-privilege
BillingAdmin path exists, because it would break all IAM role access to Billing
and Cost Management console pages in that account. Reversal is an emergency or
deliberate access-model rollback only.

## Validation

- Fresh portal session assumes the intended `BillingAdmin` role only in the
  management account.
- Read-only Billing, Budgets, Cost Explorer, and approved tag visibility match
  the final policy simulation.
- The Billing and Cost Management home page no longer shows the Cost Explorer
  `IAM user access not activated` denial for the approved role.
- Organizations, SCP, workload, security-service, IAM-lifecycle, and
  cross-account actions remain denied.
- Existing administrator, audit, and emergency paths remain unchanged.
- CloudTrail records only the approved IAM Identity Center actions after the
  root prerequisite.

## Cost and Evidence Impact

Creating the permission set and assignment has no expected direct runtime
charge. It generates administrative audit events. Do not use the role to
create or change a budget until the separate budget note is explicitly
approved. Store root-session notes, subscriber identities, and private
ownership confirmations outside the public repository; run
`scripts/check_public_evidence_redaction.sh` before staging evidence.

## Approval

**Bounded approval recorded 2026-09-02.** The user approved proceeding with the
Billing and Cost Management access fix and documentation after the
`IAM user access not activated` Cost Explorer denial. This approval covers the
root IAM-access prerequisite and the follow-on management-account
`BillingAdmin` Identity Center path only.

Still pending before the Identity Center assignment: the approved
`billing-admins` group membership, public-safe prechange evidence, final policy
attachment choice, and validation evidence. This approval does not include Cost
Optimization Hub delegated administration, budget creation or updates,
Security Tooling billing access, Organizations changes, SCP changes, workload
changes, or security-service changes.

## SAP-C02 Relevance

This supports Domain 1 by separating federated billing access from broad
administrator access and by requiring least-privilege simulation, rollback,
and audit evidence before an assignment is made.

## References

- [AWS Billing - Overview of managing access permissions](https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/control-access-billing.html)
- [AWS managed policy - AWSBillingReadOnlyAccess](https://docs.aws.amazon.com/aws-managed-policy/latest/reference/AWSBillingReadOnlyAccess.html)
- [IAM Identity Center permission sets](https://docs.aws.amazon.com/singlesignon/latest/userguide/permissionsetsconcept.html)
