# Contract Schemas & Fixtures

This directory contains the JSON Schema Draft 2020-12 contracts and validation fixtures used across SpiderPro's Python management plane and Go Gateway/Worker runtime:

- **Core v1/v2 Contracts**: `task.schema.json`, `task.v2.schema.json`, `event.schema.json`, `runtime.schema.json`, `browser.schema.json`, `project.schema.json`, `audit-event.schema.json`
- **Deployment & Infrastructure Contracts**: `infrastructure.schema.json`, `images.lock.schema.json`, `linux-deployment-inputs.schema.json`, `linux-services.schema.json`, `node-topology.schema.json`, `offline-assets.schema.json`, `python-https-services.schema.json`, `storage-layout.schema.json`
- **Validation Fixtures**: `fixtures/` (`manifest.json` + 54 positive/negative contract test cases)

## Running Contract Tests

```bash
PYTHONPATH=src python -m unittest tests/test_project_contract.py tests/test_task_protocol.py
```

See [docs/guide/01-introduce.md](../docs/guide/01-introduce.md) and [docs/guide/07-python-browser.md](../docs/guide/07-python-browser.md) for contract details.
