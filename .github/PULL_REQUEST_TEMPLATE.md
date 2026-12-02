## Summary

<!-- Describe what this PR changes and why. -->

## Type of Change

- [ ] Bug fix
- [ ] New feature
- [ ] Security / operational hardening
- [ ] Documentation update

## Verification Checklist

- [ ] Python suite passed: `PYTHONPATH=src python -m unittest discover -s tests -p "test_*.py"`
- [ ] Go suite passed: `go test ./gateway/... ./worker/...`
- [ ] UI behavior tests passed: `node --test tests/management_ui_behavior.cjs`
- [ ] Or ran unified runner: `python run_regressions.py`
- [ ] No secrets, private keys, internal IPs, or real webhook keys committed
- [ ] Existing migrations (`0001`–`0047`) were not modified (new schema changes use a new forward-only migration)
