# Security policy

This repository is a **local synthetic-data demonstration**, not a secured
production trading platform. All services bind to `127.0.0.1` for host access;
container-to-container traffic is not encrypted. Default ClickHouse and Redpanda
configurations are inappropriate for public network exposure.

- Never commit secrets, real banking records, nonpublic market information or
  licensed vendor feeds. `.env` is ignored by Git.
- Do not expose Docker ports to the Internet or public cloud security groups.
- API endpoints are read-only and enforce basic query parameter validation;
  authentication, TLS, authorization, rate limits, and network controls are
  required before any public deployment.
- Grafana's demo admin credentials must be replaced before network exposure.
- Container image versions are examples, not evidence of ongoing patching.
- For vulnerability reports, open a private maintainer contact instead of
  publicly exposing exploit details. No security SLA is offered.

The project is for engineering education and does not execute actual trades.
