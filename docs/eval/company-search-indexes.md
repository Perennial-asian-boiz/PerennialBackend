# Company search: prefix indexes

Local verification on November 30, 2026. No shared Supabase schema or data was
changed during this verification.

## What changes

`development/backend/src/api/read.py::_search_securities` searches names,
canonical tickers, and ticker aliases with database-side `lower(...) LIKE
escaped_prefix || '%'`. Values remain bound parameters; `%`, `_`, and `/` in
user input remain literal characters. Database-side case conversion preserves
PostgreSQL's case rules for non-ASCII company names.

Migration `0028` adds three B-tree expression indexes using `text_pattern_ops`:

| Index | Expression | Predicate |
| --- | --- | --- |
| `ix_securities_symbol_prefix` | `lower(securities.symbol)` | None |
| `ix_securities_name_prefix` | `lower(securities.name)` | None |
| `ix_security_identifiers_ticker_prefix` | `lower(security_identifiers.value)` | `scheme = 'ticker'` |

The query separates matching paths with `UNION ALL`. Ticker and name branches
each keep at most `offset + limit + 1` candidates. If those already provide
enough unique companies, the alias branch is not executed. Otherwise aliases
are included and matching IDs are grouped at their best priority before paging.
Multiple aliases therefore cannot duplicate a company or crowd it off a page.

The HTTP contract and frontend do not change. Ranking remains exact canonical
ticker, ticker prefix, name prefix, alias-only match, then canonical ticker for
ties. Companies without profiles or publications remain searchable.

## Execution-plan verification

The PostgreSQL integration test in
`development/backend/tests/test_company_search_indexes.py` uses a disposable
PostgreSQL 17 database with 50,004 synthetic companies and ticker identifiers.
It executes the real query as the restricted API role, then runs
`EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)` on that same parameterized statement.

For a selective prefix that matches all three paths, the test requires all three
new indexes and no sequential scan of `securities` or `security_identifiers`.
It does not disable sequential scans or force planner settings. A second query
checks that aliases are not scanned when higher-priority matches fill the page.

PostgreSQL can still choose a scan for a small catalog or a prefix matching much
of the table. The aim is a useful index path, not to prohibit every table scan.

## Illustrative local benchmark

The original query from commit `cdc242d`, without the new indexes, and the new
query with migration `0028` were run on the same synthetic catalog. The table
below reports median database execution time from five measured runs after one
warm-up. All returned rows and their order matched. These are local synthetic
measurements, not production latency guarantees; network time is excluded.

| Prefix | Original query (ms) | New query (ms) |
| --- | ---: | ---: |
| `zzneedle` (ticker, name, and alias matches) | 63.812 | 0.076 |
| `zzbg000` (many ticker matches) | 66.539 | 0.802 |
| `no-match` | 63.118 | 0.040 |
| `zz` (very broad ticker prefix) | 68.869 | 31.547 |
| `background` (very broad name prefix) | 138.730 | 0.102 |

## Other validation

- 30 search behavior, migration, and PostgreSQL index-plan tests passed.
- 70 related read API, column-grant, schema, owner-migration, and migration-guard
  tests passed. Lint, formatting, strict core types, and the migration
  base/head round-trip with model drift detection passed.
- A read-only comparison using the live API database role returned identical
  results and ordering for eight sample queries, including aliases, no matches,
  and literal wildcard characters. No live index migration was applied.
- The full local suite was not green: an attempted run encountered failures in
  the unchanged backup tests on macOS, including missing PostgreSQL command-line
  tools, and was stopped. This is not a claim that the complete CI suite passed.

## Deployment

Apply `0028` using the repository's normal owner-role Alembic migration process;
the API role needs no new grants. Refresh planner statistics with `ANALYZE
perennial.securities` and `ANALYZE perennial.security_identifiers` using an
authorized maintenance role, then check representative real query plans.
The catalog currently has a small row count; the transactional migration uses a
five-second lock timeout. For a substantially larger or busy deployment, plan an
appropriate concurrent index build instead of assuming this migration is
lock-free. Downgrading `0028` removes only these indexes and keeps company data.

The code remains functional before the migration is applied, but its indexing
benefit is not deployed until the indexes exist in the target database.
