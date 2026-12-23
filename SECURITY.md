# Security Policy

## Supported Versions

| Version | Supported |
|---|---|
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, email **security@mahoosuc.ai** with:
- A description of the vulnerability and potential impact
- Steps to reproduce or a minimal proof-of-concept
- Affected `mahoosuc-data` version and Python version

We aim to acknowledge reports within 2 business days and coordinate a fix and disclosure timeline with you.

## Security Design Guarantees

- **Fail-closed approval gates:** Schema migrations and batch commits require exact `plan_hash` / `import_plan_hash`, `actor`, and `approval_id`.
- **Path confinement:** Staging, backup, and restore operations confine paths within `MAHOOSUC_DATA_HOME`.
- **Secret redaction:** URL userinfo (`user:pass@host`) and secret-tagged fields are redacted in logs, error messages, and quarantine payloads.
- **No silent compliance bypass:** Missing commercial extensions (`vault`, `phi_baa`, `autonomy`) fail closed with `CommercialCapabilityRequiredError`.
