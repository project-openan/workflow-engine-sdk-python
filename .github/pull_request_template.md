## Summary

Describe what changed and why.

## Compatibility

- [ ] No public API or protocol compatibility impact
- [ ] Breaking changes are documented with a migration path

## Verification

- [ ] Installed development and sample dependencies with `python -m pip install -e ".[dev,samples]"`
- [ ] `python -m pytest tests samples -q`
- [ ] `python -m build`
- [ ] `python scripts/check_distribution.py dist`
- [ ] Tests added or updated
- [ ] Updated affected documentation and examples in both languages
- [ ] Logs and examples contain no credentials or production data
- [ ] Commit includes a DCO sign-off (`git commit -s`)
