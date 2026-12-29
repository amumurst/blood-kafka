This is a Blood workspace (`workspace.blood` lists member packages).
Run `blood guide` for syntax/laws, `blood guide std` for typed stdlib signatures, and `blood guide list` for all topics.
Run `blood check` and `blood test --skip-tag it` after edits (both auto-sync disk). Tests tagged `it` need a real broker (see CONTRIBUTING.md). A client bug a model test finds is pinned in `kafka/client/model_regressions_tests.blood`, tagged `known-bug` until it is fixed (add `--skip-tag known-bug` meanwhile).
See [CONTRIBUTING.md](CONTRIBUTING.md) for every check CI runs (including `tools/compile-fail/check.sh` and `tools/check-snippets.sh`), the integration tests and the conventions. Documentation lives in `docs/`; its Blood code blocks are copies of marked regions in `examples/` and are checked.
