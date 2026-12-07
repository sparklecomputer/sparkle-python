# Contributing

Issues and pull requests are welcome.

## Run the checks

You need Python 3.10 or later and [Task](https://taskfile.dev).

```sh
task setup
task lint
task test
```

## Generated code

Don't edit `src/sparklecomputer/types.py` or `src/sparklecomputer/_sync/`. The first comes from
`openapi.yaml`, the second from `src/sparklecomputer/_async/`. Change the source, then run:

```sh
task generate
```

`openapi.yaml` is the API's published spec, so don't edit it either. When the API changes, update it and
what is generated from it:

```sh
task spec
```

It then runs the tests, which fail while a generated file is stale, and while an operation of the spec
has no method.

## Release

Set the version in `src/sparklecomputer/_version.py`, describe it in `CHANGELOG.md`, and once both are
on `main`, push a tag such as `v0.1.0` and run `task release`. It publishes to PyPI and writes the GitHub
release, so it needs a PyPI API token and a `GITHUB_TOKEN`. `task release:snapshot` tries the build and
publishes nothing.
