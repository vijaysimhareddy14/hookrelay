# Security policy

## Reporting a vulnerability

Please **do not open a public issue**. Report privately through GitHub's
**Security → Report a vulnerability** on this repository. I aim to reply within 72 hours.

Include the affected version or commit, steps to reproduce, and the impact you expect.

## Scope

In scope: the API, the worker, signature generation and verification, authentication,
tenant isolation and SSRF protections.

## Built-in protections

| Threat | Mitigation |
|---|---|
| Forged or tampered webhooks | HMAC-SHA256 signatures (Standard Webhooks), constant-time compare |
| Replayed webhooks | 5-minute timestamp tolerance; stable `webhook-id` for dedupe |
| Leaked credentials | API keys stored as SHA-256 and shown once; bcrypt passwords; secret rotation with an overlap window |
| SSRF via endpoint URLs | Private, loopback, link-local and metadata addresses rejected at creation **and** at send time; redirects not followed |
| Brute force and abuse | Login limit per email + IP; token-bucket rate limit per key; daily quotas |
| Cross-tenant access | Every query scoped by tenant; foreign IDs return 404 |
| Vulnerable dependencies and images | pip-audit, CodeQL, gitleaks, Trivy and Dependabot in CI |

Test fixtures contain public sample values only (for example the Standard Webhooks test
vector). None of them are real credentials.
