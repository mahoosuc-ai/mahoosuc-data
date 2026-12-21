# Contributing to `mahoosuc-data`

Thank you for your interest in contributing to `mahoosuc-data`!

## Developer Certificate of Origin (DCO)

All commits must include a `Signed-off-by` line certifying the Developer Certificate of Origin (https://developercertificate.org/). Use `git commit -s` when committing:

```bash
git commit -s -m "feat(connectors): add ..."
```

## Development Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest -q
```

## Extension Seams

New connectors, storage backends, secret resolvers, or policy gates can also be packaged externally using standard Python `entry_points`:

- `mahoosuc_data.backends`
- `mahoosuc_data.connectors`
- `mahoosuc_data.secret_resolvers`
- `mahoosuc_data.approval_gates`
- `mahoosuc_data.policy_gates`
