# Contributing to DataJoint

## Development Setup

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) (Docker daemon must be running)
- [pixi](https://pixi.sh) (recommended) or Python 3.11+

### Quick Start with pixi

[pixi](https://pixi.sh) manages all dependencies including Python, graphviz, and test tools:

```bash
git clone https://github.com/datajoint/datajoint-python.git
cd datajoint-python

# Run tests (containers managed automatically)
pixi run -e test test

# Run with coverage
pixi run -e test test-cov

# Run pre-commit hooks
pixi run -e dev pre-commit run --all-files
```

### Alternative: Using pip

```bash
pip install -e ".[test]"
pytest tests/
```

---

## Running Tests

Tests use [testcontainers](https://testcontainers.com/) to automatically manage MySQL, PostgreSQL, and S3 ([SeaweedFS](https://github.com/seaweedfs/seaweedfs)) containers. No manual `docker-compose up` required.

Integration tests are **backend-parameterized** — tests using the `backend` fixture run automatically against both MySQL and PostgreSQL.

```bash
pixi run -e test test                            # All tests (both backends)
pixi run -e test test-cov                        # With coverage
pixi run -e test pytest tests/unit/              # Unit tests only
pixi run -e test pytest tests/integration/test_blob.py -v  # Specific file
pixi run -e test pytest -m mysql                 # MySQL tests only
pixi run -e test pytest -m postgresql            # PostgreSQL tests only
```

MySQL tests run on the official `mysql:8.4` image. To test another MySQL version, set `DJ_TEST_MYSQL_IMAGE` (for example, `DJ_TEST_MYSQL_IMAGE=mysql:8.0`); with docker compose, set `MYSQL_VER=8.0`. CI runs both 8.0 and 8.4.

**macOS Docker Desktop users:** If tests fail to connect:
```bash
export DOCKER_HOST=unix://$HOME/.docker/run/docker.sock
```

### Database Backends

DataJoint supports MySQL 8.0.18+ and PostgreSQL 16+ as production database backends. On connecting to an older MySQL server, DataJoint emits a warning (it does not refuse the connection): older servers can be orders of magnitude slower for the complement of a restriction (`A - B`) inside a `DELETE`, a `HAVING` clause or an `OR` condition. Each database driver is an optional extra, and the `test` and `dev` extras install both:

```bash
pip install -e ".[postgres]"    # Installs psycopg2-binary
pip install -e ".[mysql]"       # Installs pymysql[rsa]
```

Tests automatically spin up both MySQL and PostgreSQL containers via testcontainers. Backend-parameterized tests (those using the `backend` fixture in `tests/conftest.py`) run against both backends to ensure feature parity.

### External Containers (for debugging)

```bash
# MySQL + S3
docker compose up -d db s3
DJ_USE_EXTERNAL_CONTAINERS=1 pixi run -e test test
docker compose down

# MySQL + PostgreSQL + S3
docker compose up -d db postgres s3
DJ_USE_EXTERNAL_CONTAINERS=1 pixi run -e test test
docker compose down
```

### Full Docker

```bash
docker compose --profile test up djtest --build
```

---

## Pre-commit Hooks

Hooks run automatically on `git commit`. All must pass.

```bash
pixi run -e dev pre-commit install       # First time only
pixi run -e dev pre-commit run --all-files      # Run manually
```

Hooks include: **ruff** (lint/format), **codespell**, YAML/JSON/TOML validation.

---

## Before Submitting a PR

1. `pixi run -e test test` — All tests pass
2. `pixi run -e dev pre-commit run --all-files` — Hooks pass
3. `pixi run -e test test-cov` — Coverage maintained

---

## Environment Variables

For `DJ_USE_EXTERNAL_CONTAINERS=1`:

### MySQL

| Variable | Default | Description |
|----------|---------|-------------|
| `DJ_HOST` | `localhost` | MySQL hostname |
| `DJ_PORT` | `3306` | MySQL port |
| `DJ_USER` | `root` | MySQL username |
| `DJ_PASS` | `password` | MySQL password |

### PostgreSQL

| Variable | Default | Description |
|----------|---------|-------------|
| `DJ_PG_HOST` | `localhost` | PostgreSQL hostname |
| `DJ_PG_PORT` | `5432` | PostgreSQL port |
| `DJ_PG_USER` | `postgres` | PostgreSQL username |
| `DJ_PG_PASS` | `password` | PostgreSQL password |

### Object Storage

| Variable | Default | Description |
|----------|---------|-------------|
| `S3_ENDPOINT` | `localhost:8333` | S3 endpoint |

---

## Docstring Style

Use **NumPy-style** docstrings for all public APIs:

```python
def insert(self, rows, *, skip_duplicates=False):
    """
    Insert rows into the table.

    Parameters
    ----------
    rows : iterable
        Rows to insert. Each row can be a dict, numpy record, or sequence.
    skip_duplicates : bool, optional
        If True, skip rows whose keys are already present. Default is False.

    Returns
    -------
    None

    Raises
    ------
    DuplicateError
        When inserting a duplicate key without ``skip_duplicates=True``.

    Examples
    --------
    >>> Mouse.insert1({"mouse_id": 1, "dob": "2024-01-15"})
    """
```

### Section Order

1. Short summary (one line, imperative mood)
2. Extended description
3. Parameters
4. Returns / Yields
5. Raises
6. Examples (strongly encouraged)
7. See Also

### Style Rules

- **Do:** Imperative mood ("Insert rows" not "Inserts rows")
- **Do:** Include examples for public APIs
- **Don't:** Document private methods extensively
- **Don't:** Repeat function signature in description

See [NumPy Docstring Guide](https://numpydoc.readthedocs.io/en/latest/format.html) for full reference.

## Releases

Releases are annotated tags whose messages are the release notes; there is no changelog file to
update in a pull request. A pull request's title states its user-visible change, since the
notes are written from the titles. See [RELEASE_MEMO.md](RELEASE_MEMO.md) for how a release is
cut.
