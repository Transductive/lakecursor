# Reporting a security issue

Please [report a vulnerability privately](https://github.com/Transductive/lakecursor/security/advisories/new).
Keep sensitive details out of public issues and discussions.

Include the Lakecursor version, affected component, deployment mode, reproduction steps
and expected impact. Use synthetic table names and remove credentials, authentication
headers, customer data and storage paths from examples.

## Deployment

Use the latest release. Bind local deployments to loopback. When other machines
need access, configure Basic authentication and terminate TLS at a trusted
gateway. Restrict access to storage cleanup endpoints to trusted operators.
See the [deployment guide](deploy/README.md) for credential files and proxy settings.
