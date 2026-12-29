# Grand: Documentation

API reference documentation is available under `reference/` in this directory (https://github.com/aplbrain/grand/tree/master/docs/reference).

Reference documentation was generated with [Docshund](https://github.com/fitmango/docshund).

## Publishing to PyPI

Set the `PYPI_API_TOKEN` [Actions secret](https://github.com/aplbrain/grand/settings/secrets/actions)
to a PyPI token scoped to `grand-graph`.

Run `uv build` from the tagged commit. Attach the wheel and source archive from
`dist/` to the draft GitHub release before publishing it. Publishing a stable
release such as `v0.9.0` uploads those two files to PyPI.

For an existing release or a retry, open [Publish to PyPI](https://github.com/aplbrain/grand/actions/workflows/publish.yml),
choose **Run workflow** on `master`, and enter the release tag including the
`v`. Files that already match on PyPI are skipped.
