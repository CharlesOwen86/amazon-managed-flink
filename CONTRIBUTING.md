# Contributing

Thanks for improving this pipeline. Keep changes small, tested, and free of secrets.

## Setup

```bash
python3.11 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
```

Copy examples, never commit the filled-in files:

```bash
cp .env.example .env
cp terraform/terraform.tfvars.example terraform/terraform.tfvars
```

## Checks to run locally

```bash
make lint
make test
```

GitHub Actions runs the same Ruff + Pytest job on Python 3.11. Unit tests must pass without Flink, Java, Kafka, Maven, or AWS credentials. `python -m streaming.local_run` is the no-cluster path.

## Project conventions

- `streaming/windows.py` is the event-time tumbling-window engine used by tests and `streaming.local_run`.
- `streaming/pyflink_job.py` and `flink-job/` are MSF-shaped skeletons. Keep operator names aligned with `job_graph()`.
- Sample events live in `data/events/`. Extra edge rows stay in `tests/fixtures/`.
- Terraform compute flags (`enable_kinesis`, `enable_msk`, `enable_msf`, `enable_opensearch`) default **false**.
- Do not commit `.env`, `terraform.tfvars`, JARs with secrets, tokens, or lake dumps.
- Do not add a Decodable project in this tree.

## Pull requests

1. Branch from `main`.
2. Include tests for parse, window, sink, or producer changes.
3. Describe whether you touched the Python simulator, the Java/PyFlink skeleton, or AWS Terraform.
