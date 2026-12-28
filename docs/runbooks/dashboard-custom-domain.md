# Dashboard custom hostname operations

Preferred URL: https://energy.mixidility.com/

Owner selected energy rather than analytics because it identifies the power and
gas subject. It routes to existing CloudFront distribution E2H9BGRGYAHKPN
(d28yo76if4k3l1.cloudfront.net) without another hosted zone or distribution.
This supports Lakehouse case-study delivery, DNS/TLS governance and SAP-C02
networking/security evidence. No P3 expansion or AI call is involved.

## Live configuration and continuity

- Existing authoritative public zone mixidility.com, ID[private-configuration].
- A and AAAA aliases energy.mixidility.com point at the existing CloudFront
  hostname, canonical zoneZ2FDTNDATAQYW2; EvaluateTargetHealth=false.
- Exact-name, non-exportable, DNS-validated ACM certificate in us-east-1:
  [private-configuration].
  ACM manages the certificate; Terraform references its existing ARN. Retain the
  energy DNS-validation CNAME for managed renewal. Do not put certificate private
  keys in Terraform or Git. No other hostname is covered by this certificate.
- CloudFront uses SNI and TLSv1.2_2021 minimum; HTTP redirects to HTTPS. OAC,
  private S3 policy, origins and all other distribution settings unchanged.
- dashboard_domain.tf declares A/AAAA records; both were imported into existing
  Terraform state after direct scoped DNS creation. No broad apply was executed.
  cloudfront.tf and the private weekly-small4.production.tfvars.json retain the hostname,
  certificate, zone and enabled existing dashboard/CloudFront flags. The previous
  overlay omitted those flags, which prevented a DNS import until corrected.
- Initial import read the unrelated ENTSO-E check and warned that its token was
  absent. No ENTSO-E configuration was altered. Future broad plans still require
  review of all unrelated dirty changes; Terraform validate is not a clean plan.
- Superseded task-created analytics certificate and validation CNAME removed only
  after confirming certificate InUseBy was empty. No analytics application alias
  was created. Other domains and their certificates were preserved.

## Verify and recover

Check DNS A/AAAA, valid HTTPS/SAN, HTTP301 to HTTPS, HTML/current asset loading,
`/power_profile_v1.json` and `/dashboard_snapshot_v1.json` via the preferred host.
Profile/source dates should match the weekly snapshot. The default CloudFront
URL remains available; the new domain changes the endpoint, not the refresh cadence.

Certificate must remain ISSUED with DNS validation successful; CloudFront must
reach Deployed. Keep validation CNAME intact. For a regression use the default
CloudFront URL while diagnosing DNS/certificate state. Original distribution
configuration is privately archived under
`operations/domain/20261222-energy/`. Restore only alias/viewer certificate
settings from that reviewed snapshot if required; do not weaken S3 access.
Removing a hostname requires first reviewing references and DNS records and
aligning the Terraform overlay/state. Do not delete certificates in use.

No new hosted zone was added. The standard non-exportable public ACM certificate
for CloudFront carries no additional certificate charge; existing service usage
and fees continue. See https://aws.amazon.com/certificate-manager/faqs/ and
https://docs.aws.amazon.com/AmazonCloudFront/latest/DeveloperGuide/cnames-and-https-requirements.html.

Next tracker gate remains scheduled28December run observation, actual-spend
review and then the owner-authorized scoped commit. Include this hostname,
Terraform/README/evidence/runbook and relevant handover changes; no push authorized.
