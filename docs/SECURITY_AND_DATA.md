# Synthetic data, constraints and security

All event records are synthetic. Ticker labels are familiar exchange symbols
but generated prices/fills are not quotes or financial advice. Portfolio labels
are made up. Data is reproducible from integer seeds.

- No brokerage API keys, credentials, orders, investment instructions or
  custody records are included.
- Local Docker port bindings use `127.0.0.1` for APIs, Flink UI, Kafka and
  ClickHouse; containers communicate on Docker's private network.
- The demo API does not include auth, HTTPS or access control; do not publish
  the Docker stack to the open Internet.
- Input validation in the Python engine rejects invalid size, price, side and
  timestamp values; Flink SQL separately routes invalid fields to quarantine.
- ClickHouse queries use typed parameter binding and bounded limits.
- Parquet archive/S3 export, when enabled, is an **optional offline exporter**,
  not an assured continuously replicated disaster-recovery system.
- Grafana demo credentials are not secure by default.

Before presenting this as a deployed platform, add TLS, principal-based Kafka
ACLs, ClickHouse roles, secrets management, network policies, resource quotas,
retention and GDPR data deletion governance as appropriate.
