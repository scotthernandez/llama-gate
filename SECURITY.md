# Security Policy

## Supported Versions

| Version | Supported |
| :--- | :--- |
| `0.1.x` | Yes |

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report potential vulnerabilities privately by emailing `skot@scotthernandez.com`
with:

- A description of the vulnerability and affected endpoints or configuration
- Minimal reproduction steps or proof-of-concept
- Any suggested remediation if known

We aim to acknowledge reports within 72 hours and coordinate a fix before public disclosure.

## Deployment Hardening Notes

- `llama-gate` is designed as a localhost/internal reverse proxy in front of `llama-server` and binds to `127.0.0.1:1233` by default.
- Avoid exposing `llama-gate` or upstream `llama-server` directly to untrusted networks without TLS termination and authentication at a front proxy (e.g., HAProxy or Nginx).
- The reference systemd unit runs under a dedicated unprivileged `llama-gate` user with filesystem sandboxing enabled.
