# Contributing

1. Open an issue with the problem, proposed behavior, and tests.
2. Fork the repo, work on a focused feature branch, and add regression tests.
3. Run `python -m pytest -q` and `make lint` before opening a pull request.
4. Document schema and event-time changes. Update the expected Python reference
   engine when business rules change.
5. For Flink/ClickHouse changes, attach an isolated Docker smoke-test report.
6. Do not introduce real customer records or exchange credentials.

Pull requests without tests explaining the change may be rejected.
