# Perennial read API, v1

**Status:** M5 R1, public reads of published data. **Design:** `docs/work-items/m5-read-api-design-note.md`. **Code:** `development/backend/src/api/read.py`. **Schema snapshot:** `development/backend/tests/fixtures/api/openapi_v1.json`. Any change to a v1 shape fails that snapshot test, so every change is deliberate.

R1 serves no user data and needs no token (Bryan's question A; public is the recommended answer). `GET /v1/publications/{id}` isn't in R1 (question E). `GET /v1/me/watchlist` is R2, after #22.

## Conventions

- **Version:** every path starts with `/v1`, and every body carries `api_version: "v1"`.
- **Encoding:** bodies are UTF-8 JSON, serialized canonically (sorted keys, no insignificant whitespace). A publication's body is byte-identical every time it's served.
- **Errors:** every error body is exactly `{"detail": "...", "code": "..."}`, with a fixed `code`. The detail never echoes request input.

| code | status | when |
|---|---|---|
| `no_current_publication` | 404 | `GET /v1/watchlist` when no publication is current |
| `unknown_security` | 404 | `GET /v1/securities/{symbol}` when no security has that ticker or alias |
| `invalid_request` | 422 | a path parameter is invalid (for example a symbol with spaces, bad characters or more than 20 characters) |
| `rate_limited` | 429 | the client is over its rate limit (see "Rate limiting") |

## `GET /v1/watchlist`

The current production publication.

- **`200`:** `{"api_version": "v1", "publication": <publication>, "watchlist": <output>}`.
- **Headers:** `ETag: "v1-<id>"` and `Cache-Control: no-cache`. The production pointer moves, so clients revalidate.
- **Conditional request:** `If-None-Match` with the current tag returns `304` with no body.
- **`404 no_current_publication`:** when nothing is current.

`watchlist` is `publications.output`, verbatim: `{schema_version, ranking_version, generated_at, popular_stable, affordable_growing, unresolved, errors}`, plus `size_basis` from `watchlist-v6`. Each served record has `ticker`, `bucket`, `rank`, `signals`, `source_dates` and `warnings`. The API never recomputes or reshapes it; it equals `replay()` of the publication, with two exceptions, both because no source has a licence to display the value (decision 95):

- **The market cap is never served** (decision 112 A1). Every record stored before `watchlist-v6` has a `market_cap`, and the API drops it from every record in every bucket, whatever its value, in `/v1/watchlist` and in `/v1/securities/{symbol}`'s `entry`. The bucket a record is in, its `market_cap_unavailable` warning and the envelope's `market_caps_unavailable` count are still served as stored.
- **ARK's share price is never served** (L5 a). Ranking `watchlist-v5` doesn't publish it, and for an older publication that stores it, the API drops `signals.ark.share_price` from every record, on the same two routes.

The stored publication is unchanged, and the `ETag` still names the publication.

### Company size from `watchlist-v6`

Ranking `watchlist-v6` (decision 112) is used when the pipeline's market-cap adapter is `sec_public_float`. Its records have no `market_cap`. SEC's public float is public domain, so these fields are served as stored:

| field | type | meaning |
|---|---|---|
| `size_basis` | string | on the output: `sec_public_float` |
| `public_float` | number or null | SEC's public float in USD, company-wide. It isn't a market cap: it leaves out shares held by insiders and affiliates. `null` on an `unresolved` record |
| `public_float_as_of` | string or null | ISO date the float was measured (the end of the company's second fiscal quarter), so it is months old by design. The label is "Public float (as of <date>)" |
| `size_flags` | array | `size_estimate_stale` when `public_float_as_of` is more than 548 days before `generated_at`; `size_unavailable` on an `unresolved` record. These are never `warnings`, so they don't make a dashboard row "Watch" |

Buckets and order are `watchlist-v5`'s, with the public float in place of the market cap.

The dashboard's `GET /api/watchlist` rows carry the same size as `public_float` and `public_float_as_of`, plus `size_caution`: true when the record has any `size_flags`. A row's "Watch" still comes from `warnings` alone. Before `watchlist-v6` the three are `null`, `null` and `false`.

In publication mode, each dashboard row's `confidence_score` comes from the same `current_scores['production']` batch and validation as `GET /v1/securities/{symbol}/score`. Both buckets are enriched in one bulk query without changing publication membership or rank. Missing or unavailable current scores remain `null`; a score carried in an older publication is never a fallback. Fixture mode is unchanged.

### The `publication` object

Every field comes from immutable data: the `publications` row, its quality event and its at most one `degraded` event. Fields are whitelisted, so a new key in an event never reaches the API without a v1 change.

| field | type | meaning |
|---|---|---|
| `id` | integer | publication id |
| `created_at` | string | ISO 8601 creation time, UTC |
| `ranking_version` | string | ranking algorithm version, e.g. `watchlist-v3` |
| `demo` | boolean | true only when the quality event marks a demo publication |
| `degraded` | boolean | true when the publication has a `degraded` event: a reused source, Congress history gaps or a market-cap fallback. `stale_sources` can be `[]` while this is true |
| `stale_sources` | array | the reused sources, sorted by `source`: `{source, collected_at, age_seconds}`. `[]` when not degraded |
| `market_caps_unavailable` | integer | records in `watchlist`, across all buckets, whose `warnings` contain `market_cap_unavailable` or, from `watchlist-v6`, whose `size_flags` contain `size_unavailable`. This doesn't imply `degraded` |
| `congress_history_gaps` | integer | the degraded event's Congress gap count, else `0` |
| `source_as_of` | object | observation date per watchlist source (`congress_trades`, `ark_holdings`, `insider_trades`, `short_interest`), or `null` |

## `GET /v1/securities?q={query}&limit=50&offset=0`

Global company search across stored securities, independent of user sector
preferences, ranking buckets, score availability and the current publication.
Matches the beginning of company names, ticker symbols and ticker aliases,
case-insensitively. `N` returns names/tickers starting with N; `NV` narrows that
list. A match only in the middle of a name or ticker is not included.
One character is sufficient; `%` and `_` are literal, not wildcards.

- **Parameters:** `q` (1–100 characters, not blank after trimming), `limit`
  (1–100, default 50), `offset` (0–100000, default 0).
- **200:** `{api_version: "v1", query, results: [{symbol, name, sector}], limit,
  offset, has_more}`. Name and sector may be null. No match returns `results: []`.
- **Order:** exact canonical ticker, ticker prefix, company-name prefix, then
  alias-only matches; ties use the canonical ticker. Aliases never duplicate rows.
- Fetch the next page with `offset + limit` when `has_more` is true.
- **Headers:** `Cache-Control: no-cache`. Existing read rate limits and read-only
  API transactions apply. No new database grants are required.
- **Search indexes (0028):** B-tree `text_pattern_ops` indexes on `lower(symbol)`,
  `lower(name)`, and `lower(value)` for ticker identifiers. The query searches
  each expression separately, keeps up to `offset + limit + 1` ticker/name
  candidates per branch, and only searches aliases if those cannot fill the page.
  Matching IDs are combined at each company's best priority before paging.
  Apply migration 0028 before expecting the
  performance benefit; the endpoint and response shape are unchanged.
- **Errors:** `422 invalid_request` for invalid parameters, `429 rate_limited`.

## `GET /v1/securities/{symbol}`

A security by ticker or alias, with its entry in the current publication.

- **Symbol handling:** `symbol` is trimmed and uppercased, must match `^[A-Z0-9][A-Z0-9./-]{0,19}$`, and resolves through `security_identifiers` (`scheme = 'ticker'`). So `BRK-B`, `brk-b` and `BRK.B` all find `BRK.B`.
- **Inactive securities:** still resolve, with `is_active: false`.
- **`200`:** `{"api_version": "v1", "security": <security>, "current": {"publication": <publication or null>, "entry": <record or null>}}`, with `Cache-Control: no-cache`.
- **`current`:** `publication` is the same object as in `/v1/watchlist`. `entry` is the record in the current output whose `ticker` equals the security's `symbol`, or `null`. Both are `null` when no publication is current.
- **Errors:** `404 unknown_security`, `422 invalid_request`.

### The `security` object

| field | type | meaning |
|---|---|---|
| `id` | integer | security id |
| `symbol` | string | display ticker |
| `name` | string or null | security name |
| `security_type` | string or null | e.g. `common`, `adr`, `etf` |
| `exchange` | string or null | listing exchange |
| `currency` | string or null | trading currency |
| `country` | string or null | ISO country code |
| `is_active` | boolean | false for a retired security |
| `sector` | string or null | from the reviewed company profile |
| `industry` | string or null | from the reviewed company profile |
| `summary` | object or null | a brief company summary (S1-12); see below. Always present |

The profile's `legal_name`, `cik` and other columns are never served.

### The `summary` object

A short excerpt of a published company description, stored at ingestion. The API reads only stored columns: no provider, model or network call happens at request time.

```json
"summary": {
  "text": "Synthetic Widgets makes small parts for home tools. It sells them to stores in many states.",
  "source": {"name": "Synthetic Filings", "url": "https://filings.example.com/zzsw/profile"},
  "as_of": "2026-10-20T12:00:00+00:00"
}
```

- **`text`:** 2 to 4 sentences, verbatim from the source's description. There's no rewritten summary (Bryan declined Q9). Show it with "Source: <name>", linked to `source.url`.
- **`source.url`** is always `https` with a host. A summary whose stored URL is anything else is served as `null` (the database already refuses one).
- **`as_of`:** when the summary was stored, ISO 8601 in UTC (`+00:00`), like the publication's `created_at`.
- **`"summary": null`** when the security has no company profile, no stored summary, or its summary status is `unavailable`. Show "Summary not available".
- The route has no `ETag` (`Cache-Control: no-cache`). If one is ever added, it must cover `as_of`.
- The profile's readability grade and description digest are never served.

## `GET /v1/securities/{symbol}/score`

A security's current Confidence Score (S2-01), its breakdown (S2-02) and why Perennial recommends it (S2-03). One request serves all three.

- **Symbol handling and errors:** as `/v1/securities/{symbol}`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. An alias finds the canonical security, and `symbol` in the body is the canonical ticker.
- **What is served:** the row for the security in the batch that `current_scores` points at (channel `production`), and the newest explanation written for that row. Re-pointing `current_scores` is the rollback. The API never reads a newer, unpromoted batch, and never serves `watchlist_publication_id` or the explanation's `input_digest`.
- **`200` with `score.status: "unavailable"`** when there is no row for the security in the current batch (or no batch is current): `reason: "not_scored"`. It's never a `404`.
- **Headers:** `Cache-Control: no-cache` and an `ETag`. The `ETag` changes when the pointer moves and when the explanation is written (explanations are derived after the scores batch is promoted). `If-None-Match` with a matching tag returns `304` with no body. The `read` rate-limit bucket.
- **Numbers** are JSON numbers. The body is canonical JSON, like the other `/v1` routes.

Full score (here without event exposure: the company is on no Insights event list):

```json
{"api_version": "v1", "symbol": "ZZSA",
 "score": {"status": "ok", "value": 74.3, "score_version": "score-v1",
   "as_of": "2026-11-05T17:02:11+00:00", "recommended": true,
   "components": [
     {"name": "fundamentals", "status": "ok", "value": 78.0, "nominal_weight": 0.6, "weight": 0.7059,
      "contribution": 55.06, "input_as_of": "2025-06-30", "input_version": "fundamentals-v1",
      "record": {"table": "fundamental_scores", "id": 812}},
     {"name": "sentiment", "status": "ok", "value": 65.5, "nominal_weight": 0.25, "weight": 0.2941,
      "contribution": 19.26, "input_as_of": "2026-11-04", "input_version": "weights-v3",
      "record": {"table": "ticker_sentiment", "id": 77}},
     {"name": "event_exposure", "status": "unavailable", "value": null, "nominal_weight": 0.15,
      "weight": 0.0, "contribution": 0.0, "input_as_of": null, "input_version": null, "record": null,
      "note": "weight redistributed to the remaining components"}],
   "missing": ["event_exposure"]},
 "explanation": {"status": "ok", "template_version": "explain-v2", "as_of": "2026-11-05T17:02:11+00:00",
   "claims": [
     {"order": 1, "text": "Keeps 42 cents of every sales dollar as operating profit.", "component": "fundamentals",
      "measure": "operating_margin", "record": {"table": "fundamental_scores", "id": 812, "batch_id": 5},
      "as_of": "2025-06-30", "value": "0.420000"},
     {"order": 2, "text": "Profitability improved 3 points from last year.", "component": "fundamentals",
      "measure": "operating_margin_trend", "record": {"table": "fundamental_scores", "id": 812, "batch_id": 5},
      "as_of": "2025-06-30", "value": "0.030000"},
     {"order": 3, "text": "News coverage over the last 7 days leaned positive (12 articles).", "component": "sentiment",
      "measure": "value", "record": {"table": "ticker_sentiment", "id": 77, "batch_id": 9},
      "as_of": "2026-11-04", "value": "0.3100"}]}}
```

Score unavailable:

```json
{"api_version": "v1", "symbol": "ZZSU",
 "score": {"status": "unavailable", "reason": "only_fundamentals", "value": null, "score_version": "score-v1",
   "as_of": "2026-11-05T17:02:11+00:00", "recommended": false, "components": [],
   "missing": ["sentiment", "event_exposure"]},
 "explanation": {"status": "unavailable", "reason": "score_unavailable", "template_version": "explain-v2",
   "as_of": "2026-11-05T17:02:11+00:00", "claims": []}}
```

### The `score` object

| field | type | meaning |
|---|---|---|
| `status` | string | `ok` or `unavailable` |
| `reason` | string | only when unavailable: `no_fundamentals`, `only_fundamentals` (a score needs fundamentals and at least one other component), or `not_scored` |
| `value` | number or null | 0-100, to 0.1; `null` when unavailable |
| `score_version` | string or null | e.g. `score-v1`; `null` when `not_scored` |
| `as_of` | string or null | when the scores batch was promoted (`current_scores.promoted_at`), ISO 8601 UTC |
| `recommended` | boolean | score `ok`, at least 60, and in the production watchlist publication it was judged against |
| `components` | list | fundamentals, sentiment, event_exposure, in that order; empty when unavailable |
| `missing` | list of strings | the components that had no input |

Each component has `name`, `status` (`ok` or `unavailable`), `value` (0-100 or `null`), `nominal_weight` (score-v1: 0.60, 0.25, 0.15), `weight` (the effective weight: a missing component's weight is redistributed over the present ones, so score-v1 gives 0.7059 and 0.2941), `contribution` (`value` x `weight`, to 0.01; the contributions add up to `value` to its rounding), `input_as_of`, `input_version` and `record` (`{table, id}` of the stored input, or `null`). `event_exposure` (exposure-v1, decision 127) is the mean of the company's averages over the Insights events that list it, as `(mean + 1) x 50`: its `input_as_of` is the events' build date, `input_version` `exposure-v1` and `record` always `null`, since it averages several events. An unavailable component also has `note`: "weight redistributed to the remaining components". The breakdown is recomputed by score-v1 from the stored values: a stored row that disagrees with it is never served. The request fails closed with `500` and `{"detail": "request failed", "code": "internal_error"}`, nothing from the row in the body, and the server log names the security and the field.

### The `explanation` object

| field | type | meaning |
|---|---|---|
| `status` | string | `ok`, `not_recommended` (claims are written only for a recommended score) or `unavailable` |
| `reason` | string | only when unavailable: `score_unavailable`, `insufficient_supporting_data` (recommended, but no component had a claim to cite), `not_scored`, or `not_explained_yet` (the score is promoted but its explanation isn't written yet) |
| `template_version` | string | e.g. `explain-v2`; absent when no explanation is stored |
| `as_of` | string | as the score's `as_of`; absent when no explanation is stored |
| `claims` | list | up to three, in `order` |

A claim is `{order, text, component, measure, record: {table, id, batch_id}, as_of, value}`: a sentence and the stored record, measure, value and date it came from. Only a supporting signal is a claim (decision 103 (c)): fundamentals measures worth at least 50 points, highest first, then sentiment that leans positive, always last. The sentiment sentence names what was counted: news articles, social posts or both. A missing component never has a claim. Claims are served through a typed model, so a stored key outside that shape is never served, and a stored claim that isn't claim-shaped fails closed with the same `500 internal_error` as a refused score row (the log names only the ids).

## `GET /v1/securities/{symbol}/financials`

A security's yearly figures from SEC EDGAR (S2-04), for the Company Financials table and its chart.

- **Symbol handling and errors:** as `/v1/securities/{symbol}/score`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. `symbol` in the body is the canonical ticker.
- **What is served:** each fiscal year in the security's newest `fundamentals` batch (up to six) that holds at least one of the five figures below, newest first, and that batch's `batch_id`. A year with only other line items is left out, and so is the 10-K cover's share count, which is dated after the year end. Only successful imports store rows, so it's the latest good data.
- **`200` with `"status": "unavailable"`** and `"years": []` when nothing is stored for the security. It's never a `404`.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the batch; `If-None-Match` with a matching tag returns `304` with no body. The `read` rate-limit bucket.

```json
{"api_version": "v1", "symbol": "ZZFA", "source": "SEC EDGAR", "status": "ok", "batch_id": 41,
 "revenue_basis": "revenue",
 "years": [
   {"fiscal_year_end": "2025-12-31", "form": "10-K/A", "filed": "2026-03-15",
    "revenue": {"value": 1200.0, "unit": "USD"}, "net_income": {"value": 180.0, "unit": "USD"},
    "long_term_debt": {"value": 400.0, "unit": "USD"}, "equity": {"value": 800.0, "unit": "USD"},
    "operating_cash_flow": {"value": 250.0, "unit": "USD"},
    "revenue_growth": 0.2, "net_margin": 0.15, "debt_to_equity": 0.5},
   {"fiscal_year_end": "2024-12-31", "form": "10-K", "filed": "2025-02-03",
    "revenue": {"value": 1000.0, "unit": "USD"}, "net_income": {"value": 100.0, "unit": "USD"},
    "long_term_debt": {"value": 500.0, "unit": "USD"}, "equity": {"value": 1000.0, "unit": "USD"},
    "operating_cash_flow": {"value": 200.0, "unit": "USD"},
    "revenue_growth": null, "net_margin": 0.1, "debt_to_equity": 0.5}]}
```

Nothing stored:

```json
{"api_version": "v1", "symbol": "ZZFU", "source": "SEC EDGAR", "status": "unavailable", "batch_id": null,
 "revenue_basis": null, "years": []}
```

| field | type | meaning |
|---|---|---|
| `fiscal_year_end` | string | ISO date |
| `form`, `filed` | string | the form and filing date of the year's latest filed figure (an amendment, `10-K/A`, wins) |
| `revenue`, `net_income`, `long_term_debt`, `equity`, `operating_cash_flow` | object or null | `{value, unit}` as filed; `unit` is a currency code, since a foreign filer may report in non-USD. `null` when the line item isn't stored for that year |
| `revenue_growth` | number or null | revenue / the next-older year's revenue - 1, to 6 places |
| `net_margin` | number or null | net income / revenue |
| `debt_to_equity` | number or null | long-term debt / equity |

`revenue_basis` is `revenue`, or `revenue_net_of_interest` for a bank: a company whose filings report non-interest expense for its latest revenue year, as the fundamentals score decides. The table then shows the same revenue the score used.

A computed field is `null` when either input is missing, the two units differ, or the divisor is zero or negative (negative equity, revenue, or the prior year's revenue). `revenue_growth` is also `null` for the oldest year, and when the next-older year in the batch didn't end about a year earlier (365 ± 20 days), so a missing year never turns two years' change into one.

The route reads only `fundamentals`' granted columns, never `concept` or `row_number`. `market_cap` is not served on `/v1` (#100). From `watchlist-v6`, the company size is the `public_float` and `public_float_as_of` of the security's `entry` in `/v1/securities/{symbol}`.

## `GET /v1/securities/{symbol}/price`

A security's latest close (S3-01), for the Company page's Price Breakdown.

- **Symbol handling and errors:** as `/v1/securities/{symbol}/score`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. `symbol` in the body is the canonical ticker.
- **What is served:** the security's newest `daily_prices` row from a licensed provider. The prices job (`--job prices`) stores one row per watchlist company after the US close, from Finnhub's quote and 52-week range.
- **Licensed providers only:** `src/api/licensed_price_providers.json` lists each provider whose prices may be displayed, with a link to its terms, who approved it and when. Today it lists Finnhub, approved by Bryan on 2026-11-16. Rows from any other provider, such as FMP (decision 95), are left out before anything is computed. They never appear in the body, and they can't replace an older licensed row.
- **`200` with `"status": "unavailable"`** and every value `null` when no licensed price is stored. The body is the same whether nothing is stored or only unlicensed rows are. It's never a `404`.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the row, the licensed providers and `stale`; `If-None-Match` with a matching tag returns `304` with no body. The `read` rate-limit bucket.
- **On the dashboard too** (decision 119, extending decision 118): each `GET /api/watchlist` row's `price` and `change_percent` are this route's `close` and `change_percent` for the row's security, with `price_source`, `price_as_of` and `price_stale` (`source`, `as_of` and `stale`). They are looked up for every row in one statement, so the dashboard never calls this route once per company. Without a licensed row the five are `null`, `null`, `null`, `null` and `false`. A price, change or ARK share price carried in the publication's record is never served (decision 95). Fixture mode is unchanged.

```json
{"api_version": "v1", "symbol": "PLTR", "status": "ok", "source": "Finnhub", "as_of": "2026-11-13",
 "currency": "USD", "close": 182.41, "previous_close": 184.58, "change": -2.17, "change_percent": -1.175642,
 "high_52w": 207.52, "high_52w_date": "2026-02-18", "low_52w": 63.4, "low_52w_date": "2025-11-21",
 "stale": false}
```

No licensed price:

```json
{"api_version": "v1", "symbol": "CRSP", "status": "unavailable", "source": null, "as_of": null,
 "currency": null, "close": null, "previous_close": null, "change": null, "change_percent": null,
 "high_52w": null, "high_52w_date": null, "low_52w": null, "low_52w_date": null, "stale": false}
```

| field | type | meaning |
|---|---|---|
| `source` | string or null | the licensed provider's name |
| `as_of` | string or null | the trading day of the close, ISO date, New York time |
| `close`, `previous_close` | number or null | as the provider reported them; `previous_close` is `null` when it didn't report one |
| `change` | number or null | `close - previous_close`, to 6 places |
| `change_percent` | number or null | `change / previous_close × 100`, to 6 places |
| `high_52w`, `low_52w` | number or null | the provider's 52-week high and low; both `null` when it gave no usable range |
| `high_52w_date`, `low_52w_date` | string or null | the day each was reached, when the provider gave it |
| `stale` | boolean | `true` once `as_of` is more than 7 calendar days before today in New York (about five trading days) |

## `GET /v1/securities/{symbol}/fair-value`

A security's fair value range per share (fair-value-v2, decision 123), for the Company page's Price Breakdown.

- **Symbol handling and errors:** as `/v1/securities/{symbol}/score`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. An alias resolves as in search and every other `/securities/{symbol}` route. `symbol` in the body is the canonical ticker.
- **What is served:** the security's row in its newest `fair_values` batch. The fair values job (`--job fair_values`, after `--job fundamentals`) stores one row per company in the latest fundamentals batch, with low, base and high scenarios:
  - `method: dcf`: a discounted cash flow over SEC EDGAR filings;
  - `method: book_value`: for banks, book value per share × (ROE - terminal growth) / (discount rate - terminal growth).
- **`position`:** where the latest licensed close (the `/price` route's `close`) sits against the range: `below` under `low`, `above` over `high`, `in` otherwise. `null` without a licensed price or a range. `price_as_of` is that close's trading day.
- **`200` with `"status": "unavailable"`** and a `reason` when there's no range. The reason is one of the model's (`foreign_filer`, `non_usd_reporting`, `no_operating_cash_flow`, `no_capex`, `no_shares`, `insufficient_history`, `negative_free_cash_flow`, `negative_equity_value`, `low_return_on_equity`), or `not_valued` when no row is stored. `reason` is present only when unavailable. It's never a `404`.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the row and the price; `If-None-Match` with a matching tag returns `304` with no body. The `read` rate-limit bucket.

```json
{"api_version": "v1", "symbol": "ZZFV", "status": "ok", "model_version": "fair-value-v2", "method": "dcf",
 "as_of": "2025-12-31", "currency": "USD", "low": 28.91, "base": 41.84, "high": 64.47,
 "position": "in", "price_as_of": "2026-11-13",
 "inputs": {"revenue": 1331.0, "fcf_margin": 0.140784, "free_cash_flow": 187.38,
            "stock_based_compensation": 20.0, "growth_rate": 0.1, "cash": 600.0, "debt": 350.0,
            "book_value_per_share": null, "return_on_equity": null, "shares": 95.0,
            "share_basis": "current", "assumed_zero": []},
 "assumptions": {"years": 10, "terminal_growth": 0.025, "growth_cap": 0.2, "margin_years": 3, "roe_years": 3,
                 "scenarios": [{"name": "low", "growth_multiplier": 0.5, "discount_rate": 0.11},
                               {"name": "base", "growth_multiplier": 1.0, "discount_rate": 0.095},
                               {"name": "high", "growth_multiplier": 1.5, "discount_rate": 0.08}]}}
```

No range (`inputs` still shows what the model saw):

```json
{"api_version": "v1", "symbol": "ZZNF", "status": "unavailable", "reason": "negative_free_cash_flow",
 "model_version": "fair-value-v2", "method": null, "as_of": "2025-12-31", "currency": null,
 "low": null, "base": null, "high": null, "position": null, "price_as_of": null,
 "inputs": {"revenue": 200.0, "fcf_margin": -0.2, "free_cash_flow": -40.0, "stock_based_compensation": 12.0,
            "growth_rate": 0.2, "cash": 15.0, "debt": null, "book_value_per_share": null,
            "return_on_equity": null, "shares": 100.0, "share_basis": "diluted", "assumed_zero": ["debt"]},
 "assumptions": {"years": 10, "terminal_growth": 0.025, "growth_cap": 0.2, "scenarios": ["(as above)"]}}
```

| field | type | meaning |
|---|---|---|
| `as_of` | string or null | the fiscal year end of the filings used |
| `method` | string or null | `dcf`, or `book_value` for banks |
| `low`, `base`, `high` | number or null | per-share values of the three scenarios, USD, to 2 places |
| `position` | string or null | `below`, `in` or `above`: the latest licensed close against the range |
| `inputs.fcf_margin` | number or null | dcf: the average free cash flow margin over `margin_years`; a year's free cash flow is operating cash flow - capex - capitalized software - stock-based compensation |
| `inputs.free_cash_flow` | number or null | dcf: `fcf_margin` × the latest `revenue` |
| `inputs.growth_rate` | number or null | dcf: the starting growth, 3-year revenue growth capped to [0, `growth_cap`] |
| `inputs.cash`, `inputs.debt` | number or null | dcf: cash and short-term investments; long-term and current debt |
| `inputs.book_value_per_share`, `inputs.return_on_equity` | number or null | book_value: common equity per share, and the average ROE over `roe_years` |
| `inputs.shares`, `inputs.share_basis` | number, string or null | the share count used: `current` (the latest 10-K's cover page) or `diluted` (the year's average) |
| `inputs.assumed_zero` | list | `cash`, `debt` and/or `stock_based_compensation` when not reported (counted as 0) |
| `assumptions` | object or null | the stored model version's years, terminal growth, growth cap, margin and ROE years, and scenarios |

## `GET /v1/securities/{symbol}/sentiment`

A security's Sentiment Pulse (S3-02, `docs/technical-specs/SENTIMENT_PULSE.md`): its current sentiment reading (value and label) and the share of positive, neutral and negative items behind it, for news and for social posts. One response holds both channels, so the page switches tabs without another request.

- **Symbol handling and errors:** as `/v1/securities/{symbol}/score`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. `symbol` in the body is the canonical ticker.
- **Which reading:** the security's row in the newest `ticker_sentiment` batch (only successful tallies store rows), summed from its `ticker_sentiment_items` (0026): every article and post that tally counted, with the label and final weight it used.
- **Headline (`value`, `label`):** the reading's stored `ticker_sentiment.value` (-1 to +1, to 4 places), served as is and never recomputed from the items, and its label under the same cutoffs as every item (`labels.label_for`: <= -0.2 negative, >= 0.2 positive, else neutral). A reading with items always has a value (`ck_ticker_sentiment_scored_or_empty`: a row that counted nothing has no items, so it is `no_breakdown`), so every `ok` body carries both. The weights version is not served (decision 120).
- **`news`** shares are `weighted`: a label's share is the sum of its items' weights (source credibility x age decay x relevance) over the sum of all weights. If every weight faded to 0, the shares fall back to plain counts.
- **`social`** shares are plain: a label's share is its posts' count over the count. Posts are labeled with the article cutoffs (score <= -0.2 negative, >= 0.2 positive, else neutral).
- **Coverage:** a channel with fewer than `min_items` (3) items has `"status": "not_enough_coverage"` and `"shares": null`; its `counts` are still served. The other channel is judged on its own.
- **`200` with `"status": "unavailable"`** and a `reason`: `no_reading` when the newest batch has no row for the security (or nothing is tallied yet), `no_breakdown` when its row was tallied before 0026 and has no items. It's never a `404`.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the reading; `If-None-Match` with a matching tag returns `304` with no body. The `read` rate-limit bucket.

```json
{"api_version": "v1", "symbol": "NVDA", "status": "ok", "tallied_on": "2026-11-17",
 "value": 0.2731, "label": "positive", "min_items": 3,
 "news": {"status": "ok", "weighted": true, "count": 13,
          "first_at": "2026-11-10T14:02:00+00:00", "last_at": "2026-11-17T09:30:00+00:00",
          "counts": {"positive": 8, "neutral": 3, "negative": 2},
          "shares": {"positive": 0.618, "neutral": 0.251, "negative": 0.131}},
 "social": {"status": "not_enough_coverage", "weighted": false, "count": 1,
            "first_at": "2026-11-16T23:59:59+00:00", "last_at": "2026-11-16T23:59:59+00:00",
            "counts": {"positive": 1, "neutral": 0, "negative": 0}, "shares": null}}
```

Nothing tallied for the security, or a reading from before 0026:

```json
{"api_version": "v1", "symbol": "ZZSU", "status": "unavailable", "reason": "no_reading"}
{"api_version": "v1", "symbol": "ZZSB", "status": "unavailable", "reason": "no_breakdown"}
```

| field | type | meaning |
|---|---|---|
| `tallied_on` | string | the UTC date the reading was tallied |
| `value` | number or null | the stored reading, -1 to +1, to 4 places |
| `label` | string or null | `positive`, `neutral` or `negative` for `value` |
| `min_items` | number | items a channel needs for `shares` |
| `status` (channel) | string | `ok` or `not_enough_coverage` |
| `weighted` | boolean | `true` for news, `false` for social |
| `count` | number | the channel's counted items |
| `first_at`, `last_at` | string or null | the earliest and latest item date, ISO 8601 UTC: an article's publication, a post's collection day end; `null` with no items |
| `counts` | object | items per label |
| `shares` | object or null | each label's share, to 4 places (they sum to 1 within rounding) |

The route reads only `ticker_sentiment(id, batch_id, security_id, tallied_on, value)` and `ticker_sentiment_items(id, ticker_sentiment_id, kind, label, weight, item_at)`, never a headline, URL, post id or score.

## `GET /v1/securities/{symbol}/sentiment/trend`

A security's 30-day Sentiment Pulse trend (S3-02 AC2, `docs/technical-specs/SENTIMENT_PULSE.md` §13): one point per UTC day, the oldest first, ending today (UTC).

- **Symbol handling and errors:** as `/v1/securities/{symbol}/score`: `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one. A known security with nothing tallied is `200` with 30 `null` points.
- **Each point** is the `value` (−1 to +1, to 4 places) of the security's `ticker_sentiment` row tallied that day (`tallied_on`). A day tallied more than once uses its newest batch.
- **Gaps:** a day with no row, or whose row counted nothing (`value` NULL), is `"value": null`: a gap, never zero. A stored `0` is a real neutral reading.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with a new tally or a new day; `If-None-Match` with a matching tag returns `304`. The `read` rate-limit bucket.

```json
{"api_version": "v1", "symbol": "NVDA", "days": 30, "start": "2026-10-21", "end": "2026-11-19",
 "points": [{"date": "2026-10-21", "value": 0.12}, {"date": "2026-10-22", "value": null},
            "... 30 points in all ...", {"date": "2026-11-19", "value": 0.32}]}
```

The route reads only `ticker_sentiment(batch_id, security_id, tallied_on, value)`.

## `GET /v1/securities/{symbol}/sentiment/articles`

The top 5 news articles behind a security's current Sentiment Pulse reading (S3-02 AC3, `docs/technical-specs/SENTIMENT_PULSE.md` §14): the articles the tally gave the most weight, heaviest first.

- **Which reading:** the same as `/v1/securities/{symbol}/sentiment`, and the same `200` `"status": "unavailable"` bodies (`no_reading`, `no_breakdown`). `404 unknown_security` for an unknown ticker, `422 invalid_request` for an invalid one.
- **Ranking:** the reading's news items (never social posts) by the final `weight` the tally used (source credibility x age decay x relevance), heaviest first; equal weights go to the newer article. At most 5.
- **`share`:** an article's weight over the weight of every article the reading counted, to 4 places (equal shares if every weight faded to 0). `count` is how many articles it counted; a reading with only social posts has `"count": 0` and no articles.
- **`url`** is the link stored with the article (http or https; for Finnhub stories, Finnhub's redirect to the publisher).
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the reading; `304` on a matching `If-None-Match`. The `read` rate-limit bucket.

```json
{"api_version": "v1", "symbol": "NVDA", "status": "ok", "tallied_on": "2026-11-17", "count": 13,
 "articles": [{"rank": 1, "headline": "NVIDIA beats estimates as data-center revenue jumps",
               "outlet": "Reuters", "url": "https://finnhub.io/api/news?id=123",
               "published_at": "2026-11-17T09:30:00+00:00", "label": "positive",
               "weight": 0.82, "share": 0.21}, "... up to 5 ..."]}
```

The route reads only `ticker_sentiment(id, batch_id, security_id, tallied_on)`, `ticker_sentiment_items(id, ticker_sentiment_id, kind, news_article_id, label, weight)` and `news_articles(id, headline, outlet, url, published_at)`: never an article's summary, `finnhub_id`, `match_rule` or `content_hash`, nor any score.

## `GET /v1/insights/events`

This week's top company news events for the Insights page (S4-01). The daily events job (`src/services/events/job.py`, rule `events-v1`), the last step of the scheduled sentiment run, groups the last 7 days of Finnhub company news into events and stores them as one `news_events` batch, which names the `news_articles` batch it read in `run_dependencies`.

- **Which events:** the newest `news_events` batch (only successful runs store one), its first 5 by rank. Events rank by distinct outlets (as Finnhub names them), then articles, then the newest article. An event needs at least 3 articles from 2 outlets; roundups tagged to more than 4 companies never count. There is no filler: fewer qualifying events means fewer in the list.
- **Each event:** `title` is one of its articles' headlines, word for word, and `title_url` that article's link. `symbols` are the tickers its articles are stored for, `article_count` / `outlet_count` its counts, `first_published_at` / `last_published_at` its date range (at most 2 days apart), and `articles` its stories oldest first (`headline`, `outlet`, `url`, `published_at`, `summary`). `description` is the title article's `summary`, word for word, or `null` when it has none; each article's `summary` is its own, as Finnhub stores it (decision 125). Nothing is generated.
- **Companies likely to be hurt or to benefit (S4-03, S4-02):** each event's `companies` lists the companies it names whose coverage in its own articles is unfavourable (`hurt`) or favourable (`benefit`).
  - The events job stores, for every ticker in `symbols`, the mean `article_sentiment` score over the event's articles scored for that company (rule `company-sentiment-v1`). A company is `hurt` at `unfavourable_at` (-0.2) or below and in `benefit` at `favourable_at` (0.2) or above, when at least `company_min_articles` (3) of the event's articles are scored for it.
  - Each entry has `ticker`, `name`, `articles` (how many of the event's articles are scored for it) and `score` (that mean, -1 to 1). `hurt` is most unfavourable first, `benefit` most favourable first.
  - A company has one average per event, so it's never on both lists. One in between, or with fewer than 3 scored articles, is on neither. Both lists may be empty; the page then shows "No companies identified". No company is added that the articles don't name.
  - `"status": "not_calculated"` with empty lists for an event stored before migration 0031.
  - The user's own watchlist isn't read here, so the body is the same for everyone. The page marks a row "On watchlist" from `GET /v1/me/watchlist`.
- **Freshness:** `as_of` is when the batch was built. `"stale": true` once it is more than 48 hours old (the page shows a notice). After 7 days, `"status": "unavailable", "reason": "expired"` with no events; with no batch at all, `"reason": "no_run"`. A newest batch with no event is `"status": "ok"` with `"events": []`, never the week before.
- **Headers:** `Cache-Control: no-cache` and an `ETag` that changes with the batch and its freshness; `304` on a matching `If-None-Match`. The `read` rate-limit bucket.

```json
{"api_version": "v1", "status": "ok", "reason": null, "as_of": "2026-12-07T17:31:02+00:00",
 "stale": false, "rule_version": "events-v1", "window_days": 7, "limit": 5,
 "favourable_at": 0.2, "unfavourable_at": -0.2, "company_min_articles": 3,
 "events": [{"rank": 1, "title": "Nvidia board ousts CEO Jensen Huang",
             "title_url": "https://finnhub.io/api/news?id=123",
             "description": "Nvidia's board voted to remove Jensen Huang as chief executive...",
             "symbols": ["NVDA"],
             "article_count": 9, "outlet_count": 4,
             "first_published_at": "2026-12-01T13:05:00+00:00",
             "last_published_at": "2026-12-02T20:40:00+00:00",
             "articles": [{"headline": "Nvidia board ousts CEO Jensen Huang", "outlet": "Reuters",
                           "url": "https://finnhub.io/api/news?id=123",
                           "published_at": "2026-12-01T13:05:00+00:00",
                           "summary": "Nvidia's board voted to remove Jensen Huang as chief executive..."}, "..."],
             "companies": {"status": "ok",
                           "hurt": [{"ticker": "NVDA", "name": "NVIDIA Corp", "articles": 9, "score": -0.61}],
                           "benefit": []}}, "... up to 5 ..."]}
```

The route reads only `news_events` (never `row_number`), `securities` (the company names), `news_event_articles`, `news_articles(id, headline, outlet, url, published_at, summary)` and `source_batches(id, source, record_count, imported_at)` (to find the newest events batch even when it holds no event; never `payload` or `content_hash`).

## `GET /v1/market-status`

Whether the US stock market (the NYSE calendar, `XNYS`) is in regular hours, and its next open and close (S1-11). It's public, touches no database and takes no input: query parameters and headers don't change the answer. Unlike the other routes, its body has no `api_version`.

Open (a Monday, 10:00 a.m. ET):

```json
{
  "exchange": "XNYS",
  "is_open": true,
  "session": "regular",
  "label": "Market Open",
  "note": "Regular hours, 9:30 a.m.–4:00 p.m. ET. Some brokers allow extended-hours trading.",
  "as_of": "2026-10-26T14:00:00Z",
  "next_close": "2026-10-26T16:00:00-04:00",
  "next_open": "2026-10-27T09:30:00-04:00",
  "early_close": false
}
```

Closed (a Saturday):

```json
{
  "exchange": "XNYS",
  "is_open": false,
  "session": "closed",
  "label": "Market Closed",
  "note": "Regular hours, 9:30 a.m.–4:00 p.m. ET. Some brokers allow extended-hours trading.",
  "as_of": "2026-10-31T16:00:00Z",
  "next_open": "2026-11-02T09:30:00-05:00",
  "next_close": "2026-11-02T16:00:00-05:00",
  "early_close": false
}
```

- **Open** means regular hours only, from the session's open (inclusive) to its close (exclusive). `session` is `regular` or `closed`, and `label` is exactly `Market Open` or `Market Closed`.
- **`next_open` and `next_close` are never null.** While open, `next_close` is today's close and `next_open` is the next session's open. While closed, `next_open` is the next session's open and `next_close` is that same session's close.
- **`early_close`** describes the session `next_close` belongs to. When it's true, `note` reads "Regular hours, 9:30 a.m.–1:00 p.m. ET (early close). Some brokers allow extended-hours trading.", with the closing time from the calendar.
- **Times:** ISO 8601. `next_open` and `next_close` carry the America/New_York offset (`-04:00` or `-05:00`), and `as_of` is UTC with whole seconds. The process time zone has no effect.
- **Holidays and early closes** come from the `exchange_calendars` library, never from a hand-kept list. Its calendars reach about a year ahead, and unscheduled closures arrive only in library releases, so keep its pin current.
- **Caching:** `Cache-Control: public, max-age=N`, where N is the whole seconds until the next open or close, at most 15 and at least 1. A cached answer never spans a transition, so a client polling every 30 seconds sees a change within 45.
- **Errors:** only `429 rate_limited`, from the `read` bucket.

## `GET /v1/me/alerts` and `POST /v1/me/alerts/seen`

The notification bell. Signed in only (`401` without a session); the `session` bucket.

- **`GET`** answers `200` with `{"alerts": [...], "unread": n}`, newest first, at most 20. Each alert is
  `{"id": "confidence_score:AAPL:42", "kind": "confidence_score", "ticker": "AAPL", "name": "Apple Inc.", "previous": 62.0, "current": 70.5, "at": "<ISO 8601>"}`.
- **What makes an alert:** a company on the user's watchlist whose Confidence Score moved by **5 points or more** between two of its consecutive scored runs, both `ok`. Only the last 30 `company_scores` batches up to the one `current_scores['production']` names are read, so a batch not yet promoted never shows. `at` is the newer batch's `imported_at`. Nothing is stored per alert: the list is worked out on each request.
- **`unread`** counts the alerts newer than the user's last `POST /v1/me/alerts/seen` (`app.notifications.alerts_seen_at`, migration 0033), or all of them before the first.
- **The Settings switches:** with `confidence_score_enabled` off, the answer is `{"alerts": [], "unread": 0}`. Earnings alerts have no data source yet, so `earnings_alerts_enabled` changes nothing today.
- **`POST /v1/me/alerts/seen`** answers `204` and sets `alerts_seen_at` to now, creating the user's settings row with both switches on if there is none. It never changes the switches.

## Rate limiting

Every route above is limited per client, before any other work: a limited request opens no database transaction. Each request costs one token, including `304` responses and `404` and `422` errors.

- **Over the limit:** `429` with `{"detail": "too many requests; retry later", "code": "rate_limited"}`, `Retry-After: <whole seconds until the next token, at least 1>` and `Cache-Control: no-store`. There is no `ETag` and no publication data, and no `RateLimit-*` headers in v1.
- **Buckets:** token buckets per client key, set through the environment. Every limit must be a positive integer; an invalid setting refuses startup with the fixed error `rate_limit_config_invalid`.

| setting | default | meaning |
|---|---|---|
| `API_RATE_LIMIT_BURST` | `30` | read bucket capacity (the routes above) |
| `API_RATE_LIMIT_PER_MINUTE` | `60` | read bucket refill rate |
| `API_AUTH_RATE_LIMIT_BURST` | `5` | auth bucket capacity: #22's signup and forgot-password together |
| `API_AUTH_RATE_LIMIT_PER_HOUR` | `30` | auth bucket refill rate |
| `API_CREDENTIAL_RATE_LIMIT_BURST` | `10` | credential bucket capacity (#22's password and code routes, below) |
| `API_CREDENTIAL_RATE_LIMIT_PER_HOUR` | `60` | credential bucket refill rate |
| `API_SESSION_RATE_LIMIT_BURST` | `30` | session bucket capacity (logout and the other `/v1/me` routes) |
| `API_SESSION_RATE_LIMIT_PER_MINUTE` | `60` | session bucket refill rate |
| `API_REFRESH_RATE_LIMIT_BURST` | `10` | refresh bucket capacity (`POST /v1/auth/refresh`) |
| `API_REFRESH_RATE_LIMIT_PER_HOUR` | `60` | refresh bucket refill rate |
| `API_EMAIL_BUDGET_PER_HOUR` | `60` | every email the API asks Supabase to send in a rolling hour, app-wide |
| `API_EMAIL_BUDGET_RECOVERY_PER_HOUR` | `60` | app-wide ceiling for forgot-password emails, subject to the total |
| `API_EMAIL_BUDGET_SIGNUP_PER_HOUR` | `60` | app-wide ceiling for signup and resend-confirmation emails, subject to the total |
| `API_EMAIL_BUDGET_PER_CLIENT_PER_HOUR` | `60` | each client's share of emails, across every flow; the app-wide total still applies |
| `API_RATE_LIMIT_MAX_CLIENTS` | `10000` | buckets kept per kind; the least recently used is evicted, and an evicted client starts again full |
| `API_TRUSTED_PROXIES` | empty | comma-separated IPs or CIDRs of **every** proxy hop in front of the API |
| `API_TRUST_ALL_PROXIES` | unset | `1` trusts every peer's `X-Forwarded-For` |

- **Client keys:** the peer address, after the proxy handling below. IPv4 is keyed by address, an IPv4-mapped IPv6 address by its IPv4 address, other IPv6 by its /64. A port or brackets from a proxy are stripped. A request with no peer shares one `unknown` bucket, and a non-IP host is keyed by its first 64 characters. Clients behind one NAT share a bucket.
- **Proxies:** `X-Forwarded-For` is honoured only from a listed peer, and the key is its rightmost untrusted entry, so entries a client prepends are ignored. List every hop: with a hop missing, every client is keyed by that hop's address. `*` is refused. With `API_TRUST_ALL_PROXIES=1` the key is the **first** entry, which the client controls, so use it only behind a proxy that overwrites `X-Forwarded-For` with the real peer. The proxy must append the real peer to `X-Forwarded-For`; RFC 7239 `Forwarded` isn't read.
- **Run commands:** the app adds its own proxy handling (`read.install`), so turn uvicorn's off: `uvicorn --no-proxy-headers ...` (`proxy_headers=False` when calling `uvicorn.run`).
- **Workers:** state is in memory per app instance in each worker process. With N workers the effective limit is up to N times higher, and a restart resets it. The edge or host limit, required before any public deployment, is the global one.
- **Logs:** a client's first rejection writes one `rate_limited` line; its further rejections are counted until its `Retry-After` has passed and carried on its next line. At most 60 such lines a minute in all, then one `rate_limited_suppressed` line with the number held back. No line holds an address, path or header value.

### Account routes (#22)

Each `/v1/auth` and `/v1/me` route has exactly one limit, checked before the bearer token, the body's fields, the database or Supabase. A body that isn't JSON at all is a `422` from FastAPI's parser before any of that runs.

| bucket | routes |
|---|---|
| `auth` | `POST /v1/auth/signup`, `POST /v1/auth/forgot-password` (both answer whether an email is registered) |
| `credential` | `POST /v1/auth/login`, `/verify-otp`, `/resend-otp`, `/resend-confirmation`, `/confirm-email`, `/accept-recovery-link`, `/reset-password`; `PUT /v1/me/password` |
| `session` | `POST /v1/auth/logout` and every other `/v1/me` route |
| `refresh` | `POST /v1/auth/refresh` |

`GET /api/watchlist` uses the `read` bucket. Signup and forgot-password share the `auth` bucket; a shared address (NAT) shares every bucket.

- **The email budget.** Supabase's own email limit is project-wide, so the API counts every email it asks Supabase to send in the last hour, in the database (so every worker shares it), under one advisory lock. Login and resend-otp may use whatever the total has left; recovery and signup each have a lower ceiling; and each client has a share across all flows, charged only when an email is about to be sent and given back if that first send fails.
- **When the budget refuses, or Supabase answers `429`:** login, resend-otp, signup and resend-confirmation answer `429` with `{"detail": "We can't send a code right now. Please try again in a few minutes."}` and `Retry-After: 60`. forgot-password always answers its uniform `200`.
- **forgot-password** gives the same `200` and body for a registered and an unknown email in every case, including a Supabase outage, an open login for that email (no recovery email is sent over it) and the per-email recovery cap of 5 an hour.
- **`PUT /v1/me/password`:** when Supabase asks for a fresh sign-in (secure password change), `403` with `{"detail": "Sign in again to change your password.", "code": "reauthentication_needed"}`.
- **`PUT /v1/me/password` with a wrong current password:** `400` with `{"detail": "Invalid current password.", "code": "invalid_current_password", "field_errors": {"old_password": "Invalid current password."}}` (S3-07). It is never `401`, which the browser treats as an expired session. Nothing changes and the session stays signed in.
- **Reset sessions** last 15 minutes from the accepted link: after that, reset-password and refresh answer `401` "This reset session has expired. Request a new reset link."
- **Challenges** live at most 60 minutes, however often a code is resent; past that a resend answers `400` "Verification expired or invalid. Please start again."

## Database access

- **Role:** the API connects as a login that inherits only `perennial_api`, provisioned by `development/database/ops/provision_roles.py`. That role can SELECT `publications`, `current_publication`, `securities`, `security_identifiers` and `current_scores`, plus these columns (`provision_roles.API_COLUMNS`):
  - `company_profiles(id, sector, industry, summary, summary_status, summary_source_name, summary_source_url, summary_as_of)`
  - `publication_events(id, publication_id, kind, checks, created_at)`
  - `company_scores`' 30 served columns, never `watchlist_publication_id`
  - `score_explanations(id, batch_id, security_id, company_score_id, status, reason, template_version, claims)`, never `input_digest`
  - `fundamentals(id, batch_id, security_id, fiscal_year_end, line_item, value, unit, form, filed)` (S2-04, decision 113), never `concept` or `row_number`
  - `ticker_sentiment(id, batch_id, security_id, tallied_on, value)` and `ticker_sentiment_items(id, ticker_sentiment_id, kind, news_article_id, label, weight, item_at)` and `news_articles(id, headline, outlet, url, published_at)` (S3-02 Sentiment Pulse)
  - `daily_prices(id, batch_id, security_id, trading_date, close, previous_close, high_52w, high_52w_date, low_52w, low_52w_date, currency, provider)` (S3-01, decision 118), never `row_number` or `quoted_at`
  - every `fair_values` column (fair value, decision 123): the range, method, status, reason, inputs and model version

  That means no operator `actor`/`reason`, no runs, no other raw source table, and no writes. The login is Bryan's to create: `LOGIN INHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS IN ROLE perennial_api`, a member of nothing else, with a `CONNECTION LIMIT` sized to the `api` pool.
- **Startup check:** `create_app()` (or `check_startup` in #22's app) refuses to serve unless the login:
  - has no unsafe attributes
  - is a member of exactly `perennial_api`
  - can't write any `perennial` table, and the schema isn't empty
  - owns nothing and has no CREATE on the schema or database

  Every refusal is the same fixed error, `api_login_refused`.
- **Transactions:** each request runs in one read-only transaction (`BEGIN … READ ONLY`), never a session-level `SET`, so pooled backends aren't affected.
- **Supabase:** `perennial` must never be in Supabase's exposed schemas. Provisioning refuses if `anon`, `authenticated` or `service_role` can reach `perennial`.

## Mounting in #22's app

`router` already carries the `/v1` prefix and the read limit: `app.include_router(read.router)`, then `read.install(app, read.RateLimitConfig.from_environ(os.environ))`, the only place the proxy middleware is added. Without `install`, a limited route answers `503 rate_limiter_missing` (it fails closed). Attach `Depends(read.auth_rate_limit)` to signup and forgot-password, ahead of any other dependency. The app must set `app.state.engine` (an engine for the `api` workload) and call `read.check_startup(engine, "perennial_api")` before serving. It also needs the error handlers `create_app()` installs, so that errors keep the `{"detail", "code"}` shape.

Serve with uvicorn's access log off (`log_config=None` or `access_log=False`): it prints raw request lines, query strings included, and bypasses the JSON log redaction.
