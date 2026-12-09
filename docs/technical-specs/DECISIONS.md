# Technical Decisions

Running record of backend decisions and the reasoning behind them. Add new
entries at the top. Anything here is reversible — the point is that a future
reader can see *why*, not that the decision is final.

> Note on numbering: `.env.example` references ADR-005, but the ADR set lives
> on the `bryan-working` branch and has not landed yet. Reconcile the numbering
> in this file with those ADRs when that branch is ported.

---

## Event exposure: the mean of a company's Insights averages (exposure-v1)

**Status:** Proposed (2026-12-09, Company page Score Breakdown)
**Date:** 2026-12-09 (decision 127)
**Code:** `development/backend/src/services/events/exposure.py` (`side`, `exposures`), `development/backend/src/services/scores/job.py` (`read_event_exposure`, `score_record`), `development/backend/src/services/scores/scoring.py` (`normalize_exposure`)

### Decision

The Confidence Score's third component, event exposure (15%, always missing until now), is filled from the Insights events (decisions 122 and 124):

- **Which events count:** only the ones the Insights page shows (the top 5 of the newest successful `news_events` batch) and only where the company is **listed**, as hurt (average -0.2 or below) or as benefiting (0.2 or above) with at least 3 scored articles. The listing rule lives in `exposure.py` and the API's Insights route uses the same function, so the page and the score can't disagree.
- **The value:** the plain mean of those per-event averages, each event counting once, to 0.0001. On 0-100 it is `(value + 1) x 50`, to 0.1, as sentiment (rule 1). -0.2 is 40.0 and +0.2 is 60.0.
- **Missing, never neutral (rule 4):** a company no shown event lists, everyone when there is no `news_events` run, and everyone once the events were built more than 7 days before the scores run (the Insights expiry). The weight is redistributed as before.
- **Lineage:** the scores run names the `news_events` batch in `run_dependencies` and its envelope (`news_events_batch_id`, `event_exposure_version`, `event_exposure_status` ok/empty/expired/no_run, `event_exposure_count`). The component cites no single record (it averages several events): `input_as_of` is the events' `built_at` UTC date, `input_version` `exposure-v1`, `record_id` NULL.
- **Display (frontend):** the bar's fill is the strength `|value|` (a 5% floor), coloured by direction: red at -0.2 or below, yellow in between, green at 0.2 or above. A strongly negative company shows a long red bar, not an empty one.

### Why

- **It is what users already see.** Counting only listed events means every number in the average is one on the Insights page.
- **Each event counts once.** An average of averages keeps one heavily covered story from drowning out the others; the 3-article minimum already keeps single-article noise out.
- **No migration or new grants.** `company_scores` has carried `event_exposure_*` columns since 0018, and the importer reads every table.
- **Rule 2 still holds:** with event exposure present, sentiment's effective weight drops to 0.25.

### Open

- **The scores job runs in the daily chain** (`--job daily`, since 2026-12-09), right after the sentiment and events step, so exposure is as fresh as that day's events. A `--job sentiment` run by hand doesn't refresh it.
- **A company in a single listed event can't be yellow**; yellow only comes from mixed events.
- **FinBERT averages rarely pass ±0.6**, so most bars stay under two-thirds full. Stretching the fill (`|value| / 0.6`) is a display change if staging bars look short.

---

## Company About summary: Wikipedia's opening sentence, the 10-K as fallback

**Status:** Proposed (2026-12-08, Company page About card)
**Date:** 2026-12-08 (decision 126)
**Code:** `development/backend/src/ingestion/wikipedia_descriptions.py`, `development/backend/src/ingestion/company_summaries.py` (`select_excerpt`, `FallbackDescriptions`, `SELECTOR_VERSION` `s1-12-v4`), `development/backend/src/ingestion/cli.py` (`summaries`)

### Decision

The About card shows one sentence. The `summaries` job asks English Wikipedia first: the company's Wikidata item is found by its SEC CIK (property P5531, never by ticker), and the article's opening sentence is stored, with parenthesized asides (pronunciations, tickers, former names) removed, as "Source: Wikipedia" linked to the article. When there is no single matching item, no English article, or no useful sentence, the 10-K's Item 1 is the fallback, as before.

Selection changes for both sources: instead of the first 2–4 sentences, the excerpt is the first sentence that ends in `.`, `!` or `?`, is at most 400 characters and is not filing boilerplate (the fiscal year, "as used in this report", forward-looking statements, references to other Items, trademarks, websites). A first sentence under 60 characters takes the next useful sentence with it. A single useful sentence is now enough (before, one sentence was "Summary not available").

ED-9 (decision 93 E1 (b)) still clears rows from any other source at the start of a run; "Wikipedia" and "SEC EDGAR" rows are both the run's own, so they sit side by side.

### Why

- **The 10-K's second sentence is often housekeeping.** Apple's stored summary was "The Company designs, manufactures and markets smartphones, ... services. The Company's fiscal year is the 52- or 53-week period that ends on the last Saturday of September. ..." The first sentence is good; the rest isn't About text.
- **Figma shows one plain line** ("NVIDIA Corporation is an American technology company based in Santa Clara, California, ..."), which is the shape of a Wikipedia opening sentence.
- **Still no model** (decision 72, ADR 0005): the text is a source's own sentence; only asides in parentheses are removed.
- **CIK only.** A ticker can match the wrong company; a wrong company is worse than the 10-K fallback.

### Open

- Wikipedia text is CC BY-SA 4.0. The card's "Source: Wikipedia" link to the article is the attribution; check the wording before a public launch.
- A Wikidata item without P5531 uses the 10-K fallback. Coverage is printed by the run (`with_summary`).
- Wikipedia can change at any time; the stored sentence is from the last run (`summary_as_of`).

---

## Insights shows each article's own summary as its description

**Status:** Proposed (2026-12-06, S4-01 Insights design)
**Date:** 2026-12-06 (decision 125)
**Code:** `development/backend/src/api/insights.py` (`description` and `articles[].summary` on `GET /v1/insights/events`), `development/database/ops/provision_roles.py`

### Decision

The Insights page shows a short description under each event title and under each article headline, as in the Figma Insights frame. The description is the article's `summary` as Finnhub stores it in `news_articles`, word for word; an event's description is its title article's summary. `perennial_api` is granted `news_articles.summary` in addition to the five columns of decision 118's S3-02 grant.

### Why

- **No generated text.** S4-01 rules out an LLM, and the title is already a headline word for word (AC 3). The summary is the outlet's own text, so the description follows the same rule.
- **It is already stored.** Finnhub returns a summary with each article (cut to 2,000 characters, decision 114); nothing new is fetched.

### Open

- The S3-02 grant refused `summary` only because AC3 did not need it. It is still refused `finnhub_id`, `match_rule` and `content_hash`.
- Some summaries are empty or repeat the headline; the page then shows none rather than filler.
- Showing an outlet's summary next to a link to the original is how Finnhub presents it; check the Finnhub terms before a public launch.

---

## Companies an event is likely to hurt or benefit (company-sentiment-v1)

**Status:** Proposed (2026-12-06, S4-03 and S4-02)
**Date:** 2026-12-06 (decision 124)
**Code:** `development/backend/src/services/events/job.py` (`company_sentiment`), migration 0031 (`news_events.company_sentiment`), `development/backend/src/api/insights.py` (`companies` on each event of `GET /v1/insights/events`)

### Decision

With S4-01's news events (decision 122), S4-02 and S4-03 no longer use GDELT themes and the sector map. For each company an event names, the events job stores the mean of the `article_sentiment` scores (FinBERT, per article and company) over the event's articles. The read API lists a company as **likely to be hurt** when that mean is -0.2 or below, and as **likely to benefit** at 0.2 or above, when at least 3 of the event's articles are scored for it.

- **A story counts once per company.** Same-outlet copies of one story are averaged first.
- **The newest score per article row is used**, so a new scorer version is picked up as it catches up.
- **No scored article means no score**, never a zero. That company is on neither list.
- **The means are stored; the thresholds and the 3-article minimum are applied when serving.** Changing one needs no rerun.
- **A company needs 3 scored articles** (added 2026-12-07). On the first staging batches, a company with 1 or 2 scored articles was usually one named in a market roundup inside a larger story: SanDisk was listed as hurt by the Tesla–SpaceX merger on 2 of its 50 articles. 3 is also the fewest articles an event can have.

### Why

- **It uses data we already store.** Per-company scoring (`+text3`, `+text4`) already reads "AMD takes share from Intel" differently for each company.
- **AC 3 (no company on both lists) holds by construction:** a company has one mean per event.
- **Stored with the event, not computed by the API:** the API role still never reads `article_sentiment`, `finnhub_id` or which company an article row belongs to. The stored value also keeps matching the event's batch.

### Open

- **Only companies the articles name can be listed.** Effects on other companies (airlines in an oil story) would need the sector map, which moves to the backlog.
- **"Likely" is about how the coverage reads, not a forecast.** The page wording must not say more.
- **Thresholds (±0.2) and a minimum article count (1 today)** should be checked on staging events before the demo.
- If S4-01 falls back to GDELT (no-go by 2026-12-08), these stories fall back to the sector map; a draft of that route exists.

---

## Fair value: a range per share from SEC filings, and the API reads it

**Status:** Proposed (Hong, 2026-12-01; v2 agreed with Aalind on #127, 2026-12-02), for Bryan's review
**Date:** 2026-12-02 (decision 123, Company page Price Breakdown)
**Code:** `development/backend/src/services/fair_value/` (`model.py`, `job.py`), `development/backend/src/api/fair_value.py`, `development/backend/src/services/fundamentals/edgar.py`, migration `0032`, `development/database/ops/provision_roles.py` (`API_COLUMNS["fair_values"]`)

### Decision

The Price Breakdown's "fair value range" is **fair-value-v2**, our own model over SEC EDGAR filings. No provider is used: analyst targets need a paid plan, and FMP's DCF and Morningstar's fair values have no display licence (decision 95). v1 was never stored outside test databases; v2 replaces it.

- **Most companies: a discounted cash flow (`method: dcf`)**, for the latest fiscal year with operating cash flow.
  - **Free cash flow** = the average free cash flow *margin* of the last 3 years × the latest revenue. A year's free cash flow is operating cash flow - capex - capitalized software - **stock-based compensation**. Stock pay is a real cost that operating cash flow adds back. Averaging the margin, not the amount, smooths a heavy-capex year (AMZN) or a cyclical peak (MU) without pulling a fast grower (NVDA) back to its smaller past.
  - **Growth:** the fundamentals score's 3-year revenue growth, capped to [0, 20%]. It fades in a straight line to 2.5% over 10 years, then a terminal value at 2.5%.
  - **Three scenarios** give the range: low (half the growth, 11% discount), base (the growth, 9.5%) and high (1.5x the growth, capped, 8%).
  - **Per share** = (present value + cash and short-term investments - debt) / shares.
  - **Debt** is long-term plus current debt, never counted twice: `LongTermDebt` already includes current maturities, so only short-term borrowings are added to it; otherwise `DebtCurrent` is added, or else current maturities plus short-term borrowings.
  - **Shares** are the latest 10-K's cover-page count when it is dated within about a year after the fiscal year end and within 0.5-1.5x of the diluted count. Otherwise they're the year's diluted count, which catches multi-class companies whose cover lists one class. `share_basis` says which.
- **Banks: book value (`method: book_value`).** Cash flow doesn't measure a bank. Per share = book value per share × (ROE - 2.5%) / (discount rate - 2.5%), with the same three rates. ROE is the 3-year average of net income to common shareholders over average common equity (equity - preferred). A bank whose ROE is no more than 2.5% is `low_return_on_equity`.
- **New SEC line items** (migration 0032 widens `fundamentals.line_item`):
  - `capex`: under five concept names, the first reported in a year wins;
  - `cash`, `short_term_investments`, `capitalized_software`, `stock_based_compensation`;
  - `debt_current`, `long_term_debt_current`, `short_term_borrowings`;
  - `preferred_equity`, `net_income_common`;
  - `shares_outstanding`: dei's cover-page count, dated by the cover date.

  Missing cash, debt or stock pay counts as 0 and is listed in `assumed_zero`.
- **Never a guessed number:** a company is `unavailable` with one reason when the model doesn't fit:
  - `foreign_filer`: a 20-F/40-F filer. Its US listing is often an ADR, whose share ratio SEC data doesn't give.
  - `non_usd_reporting`.
  - A missing input: `no_operating_cash_flow`, `no_capex`, `no_shares`, `insufficient_history`.
  - `negative_free_cash_flow`, including after stock pay.
  - `negative_equity_value`.
  - `low_return_on_equity`.
- **Stored, not computed per request:** a derived run (`--job fair_values`, after fundamentals) writes an immutable `fair_values` batch, one row per security, with every input, the method and the model version. Unchanged filings reuse the batch.
- **The grant:** `perennial_api` gets column-level SELECT on every `fair_values` column (the range, status, reason and inputs; there is no `row_number`). Like decisions 113 and 118, it's an exception to "published data only".
- **Served:** `GET /v1/securities/{symbol}/fair-value` adds `position` (below, in or above the range) from the latest licensed close (decision 118's rule), so the licence check stays in one place.
- **Wording ships with the range** (same frontend release):
  - "Estimated fair value (DCF, as of FY …)", with the assumptions one tap away.
  - Badges: "Price below estimate", "Within estimate", "Price above estimate".
  - Never "buy", "undervalued" or "overvalued".
  - When unavailable, the plain reason.
  - The Terms page (frontend #35) already states that Perennial isn't financial advice.

### Why, and what to check

**Coverage.** The committed code over the 169 watchlist companies (2026-12-02, read-only, SEC companyfacts) values 94: 90 by DCF and 4 banks by book value. The rest:

| Reason | Companies |
|---|---|
| Negative free cash flow after stock pay | 31 (mostly pre-profit biotech and space companies) |
| Foreign filers | 11 |
| No SEC data | 10 |
| Insufficient history | 10 |
| No capex | 8 |
| No shares | 2 |
| Negative equity value | 2 |
| Low return on equity | 1 (SOFI) |

**What changed from v1, on the same companies.** Each change was tested alone first (#127):
- The capex names and the bank method add LLY, VZ, ADP, GLW, HOOD, O, JPM, GS, AXP and C.
- Stock pay lowers tech companies the most (META, GOOGL, TTD).
- Short-term investments, current debt and the current share count each move values by a few percent.

**Price vs range.** On the companies with a licensed price, the median price is about 2x the base value, and most price above the high end. It's what a model on past cash flow says about a large-cap list: the market prices in growth that filings don't show yet (LLY is the extreme case). The assumptions were not tuned to make prices look fair. That's why the wording above has to ship with the range.

**Open:**
1. A peer-multiples fallback for companies with negative free cash flow, once sectors are settled.
2. ADR ratios and exchange rates for foreign filers.

---

## Top company news events (events-v1)

**Status:** Proposed (2026-12-05, S4-01; threshold checked 2026-12-05)
**Date:** 2026-12-05 (decision 122)
**Code:** `development/backend/src/services/events/` (`grouping.py`, `embedder.py`, `job.py`), migration 0030 (`news_events`, `news_event_articles`), `development/backend/src/api/insights.py` (`GET /v1/insights/events`)
**Check:** `development/backend/scripts/check_event_threshold.py`, labelled set `development/backend/tests/fixtures/events/same_story_pairs_v1.json`

### Decision

The Insights page shows the week's top company news events instead of GDELT theme spikes (S4-01 rewritten 2026-12-04). The GDELT tables stay in the backend; showing them is out of scope.

A nightly derived run groups the last 7 days of stored Finnhub company news (`news_articles`) into events with a free local embedding model, `sentence-transformers/all-MiniLM-L6-v2` at a pinned revision. There is no paid API and no LLM. The run names the news batch it read in `run_dependencies`. Rule `events-v1`:

1. **Stories.** Rows with the same Finnhub id are one story tagged to all their tickers. Same-outlet copies with the same headline fold into the earliest copy.
2. **Roundups.** Stories tagged to more than 4 companies are left out.
3. **Links.** Two stories may join only if they **share a ticker** and their cosine similarity (headline + summary) is at least the threshold.
4. **Events.** Average linkage over linkable pairs. No event spans more than **2 days**, so a developing story becomes separate events (S4-01 Q2).
5. **Title.** The member headline closest to the group's centre, ties going to the earliest (Q3). It is always a real headline.
6. **Listing.** At least 3 stories from 2 outlets. Events rank by distinct outlets (as Finnhub names them), then stories, then the newest story (Q5). There's no filler.

The page shows the newest batch: with a notice once it is over 48 hours old, and the empty state once it is over 7 days old (Q4).

### Why

- **Sharing a ticker:** MiniLM reads "Apple beats estimates" and "Microsoft beats estimates" as near-identical. Requiring a shared ticker keeps them apart. A story tagged to both companies can still join them.
- **Two days:** an event's title must fit every article under it. "Ousts CEO" on Monday and "reinstates CEO" on Thursday are two stories.
- **Embeddings, not an LLM:** they are free, deterministic and run on the sentiment worker's CPU next to FinBERT. Titles are real headlines, so nothing on the page is generated text.
- **The read API sees `source_batches(id, source, record_count, imported_at)`:** a run that lists no event stores an empty batch. The API needs that batch's id and time to show the empty state rather than the week before. It still never sees `payload`, `content_hash`, `ingestion_runs` or `run_dependencies`.
- **Outlets as Finnhub names them:** recovering the real publisher behind aggregators (Yahoo) needs per-site parsing that is fragile. Ties are broken by article count.

### Open

- **Check result (run locally by CeeKay, 2026-12-05):** MiniLM @`1110a243fdf4706b3f48f1d95db1a4f5529b4d41`, best threshold 0.61, 46 of 48 pairs right (95.8%, bar 85%), PASS. Same-story cosines go as low as 0.61 (median 0.75); different-story cosines have a median of 0.36. The two misses are covered by other rule steps: "ousts" vs "reinstates" (0.84) by the 2-day window, and Microsoft vs Alphabet beating estimates (0.71) by the shared-ticker rule.
- Go/no-go on staging data by 2026-12-08. On a no-go, S4-01 falls back to its GDELT version.

---

## Fundamentals for short histories (fundamentals-v2)

**Status:** Proposed (2026-12-02)
**Date:** 2026-12-02
**Code:** `development/backend/src/services/fundamentals/scoring.py`, migration 0029 (`fundamental_scores.growth_years`)

### Decision

Young companies get a fundamentals score, and therefore a Confidence Score. Three rule changes, versioned `fundamentals-v2`:

1. **Growth window.** Revenue growth is measured over the longest window the filings allow, 3 years down to 1. `growth_years` stores the window.
2. **History factor.** The fundamentals score is the weighted points × `0.5 + 0.5 × growth_years / 3`: ×0.67 with 1 year of growth, ×0.83 with 2, ×1 with 3. A company with 3 years scores exactly as under v1.
3. **Deep losses cap growth instead of dropping it.** Below −100% operating margin, growth counts but earns at most 50 points.

The Confidence Score blend (score-v1) is unchanged: fundamentals stay mandatory, and the ±15 sentiment cap still holds by construction.

### Why

- **The gap:** v1 needed 3-year growth or a margin trend, and dropped growth whenever losses exceeded revenue. Recent listings such as Kodiak AI (KDK, SPAC merger in 2025, three annual reports) had only one measure left, so their Confidence Score showed "unavailable". In the 2026-10-21 prototype run, 8 of the 20 unscored companies were `not_enough_data`: 7 with a short history (ACHR, FIG, JOBY, KDK, PRME, QSI, WRD) and BMNR, which had growth but too few other measures. Many are in the Affordable & Growing bucket the product is built for.
- **More history earns more of the points:** a score built on 1 year of growth is less certain than one built on 3. The factor scales toward 0 rather than toward a neutral 50, so a short record never lifts a weak company. Strong growth still shows: 50% growth at a 20% margin scores 56, 70 and 84 with 1, 2 and 3 years.
- **Honest, not flattering:** a scored young company can score low. KDK (revenue $16.9M → $14.9M → $3.8M, losses many times revenue) scores 0 on fundamentals, so its Confidence Score comes from sentiment alone (about 15).
- **Recomputable:** the stored measures, `growth_years` and the rule in the batch envelope reproduce every score (`adjusted_score(breakdown(row), row["growth_years"])`).

### Results on real filings (SEC companyfacts, 2026-12-02)

| Ticker | v1 | v2 | Why |
|---|---|---|---|
| KDK | none | 0.0 | Revenue −52.7%/yr over 2 years, margin −2,966% |
| ACHR | none | none | No revenue before 2025: growth can't be measured yet |
| JOBY | none | 26.0 | +620%/yr over 2 years, growth capped (deep losses) |
| WRD | none | 0.0 | Revenue shrinking, deep losses |
| PRME | none | 20.8 | +55% over 1 year, growth capped |
| QSI | none | 26.0 | +50%/yr over 2 years, growth capped |
| FIG | none | 26.0 | +44.6%/yr, growth capped at −122% margin |
| BMNR | none | 31.2 | Had 3-year growth; v1 dropped it for deep losses |
| CRCL / CRWV / BLSH | 19.8 / 22.9 / 42.9 | 47.4 / 51.2 / 59.5 | 2-year growth now counts |
| GH / TSLA / NVDA / JPM | 57.2 / 28.6 / 88.0 / 67.3 | unchanged | Full history: factor 1 |

### Known limit: deep-loss companies all look alike

Every deep-loss company bottoms out at the same floor: margins below −20% earn 0 points, the margin trend is dropped beyond ±100%, and growth is capped. Replaying first public years shows the cost. Rocket Lab in 2021 ($62M revenue, −164% margin) and Virgin Orbit in 2021 ($7M, −2,320%, later bankrupt) both score 20.8. Palantir in 2020 ($1.1B, −107% margin from IPO stock compensation) scores 26.0, as Figma does today.

At listing, the later winners differed on signals v2 doesn't use: revenue scale, losses of about 1–2× revenue rather than 20–300×, losses shrinking fast, and positive gross margin. A follow-up early-stage model (alongside the general and bank models) should score those on log scales. It should be validated on the whole 2020–2022 SPAC/IPO class, not fitted to the two winners. v2 is still a step forward: these companies are visible, and none scores higher than its filings support.

### Open questions

- Is a floor of 0.5 right? It is a starting point; the Piotroski rank check proposed under "Confidence Score composition" can test it.
- Should any revenue decline still earn 0 growth points? A −5% year and a −75% year score the same; moving the 0-point limit to about −30% would separate them.

---

## Shared sentences never count the same for two companies

**Status:** Accepted (CeeKay, 2026-12-01)
**Date:** 2026-12-01 (decision 121, S4-01 prerequisite)
**Code:** `development/backend/src/services/credibility/article_scorer.py` (`article_parts`, `combine`, `target_model`), `development/backend/src/settings.py` (`shared_sentence_model`)
**Check:** `development/backend/scripts/check_target_model.py`, labelled set `development/backend/tests/fixtures/sentiment/shared_sentences_v1.json`

### Decision

A sentence that names a company and another company the same story is stored for ("AMD gains share from Intel") is a **shared sentence**. Under `+text3` it stayed in both companies' text, so it counted the same for both. From `+text4` it never does:

- **`SHARED_SENTENCE_MODEL=drop`** (default, model version `…+text4`): shared sentences are left out of both companies' text. A company left with no text of its own gets no score for that story (counted in the batch envelope as `articles_without_own_text`).
- **`SHARED_SENTENCE_MODEL=absa`** (model version `…+text4a`): each shared sentence is scored once per company by a target-aware (aspect-based) model, `yangheng/deberta-v3-base-absa-v1.1` at a pinned revision. The company's score is the weighted average of FinBERT's distribution over its own text (weight: its sentence count) and the target model's distribution for each shared sentence (weight 1). A story with no shared sentence scores exactly as before. If the target model fails on a chunk, the chunk fails and is retried; shared sentences are never counted for both as a fallback.

**Check results (2026-12-02, run by CeeKay):** the base model `yangheng/deberta-v3-base-absa-v1.1@10c9dff` got 78.75% (FinBERT 56.25%), with 3 sign flips on "X lost to Y" sentences; the large model `yangheng/deberta-v3-large-absa-v1.1@45cff78` got 55%, answering neutral on every miss. Neither passed, so the team stays on `drop` and `TARGET_MODEL_REVISION` stays unpinned. Another model can be tried later with `check_target_model.py --model <name>`; the labelled set is not relabelled after seeing results. Running `absa` also needs `sentencepiece` and `protobuf` (DeBERTa-v3's tokenizer), which the scorer extra doesn't include yet.

`absa` is switched on only after the target model passes `check_target_model.py`: at least 80% of the 80 per-company labels in the 40-sentence labelled set correct, and at least 10 points better than FinBERT (which can only give both companies the same label). Until its revision is pinned (`TARGET_MODEL_REVISION`), `absa` fails closed.

### Why

- **The bug:** good news for one company is often bad news for the other in the same sentence. Counting it for both pushed their scores the same way.
- **Weighted, not replaced:** only stories with a shared sentence change, so existing single-company scores and the Sentiment Pulse stay stable, and the change is easy to test and explain.
- **Drop first:** the target model isn't trained on finance news, so it ships off by default. Dropping is never wrong in the AMD/Intel way; it only loses that sentence's signal until the model is checked.
- **Version bump:** each mode is its own text recipe, so it stores its own model version (both fit `article_sentiment.model`'s 64 characters; the target model's name and revision go in the batch envelope). The bump re-scores the window once.

---

## Sentiment Pulse headline: the stored value and its label, never the weights version

**Status:** Accepted (team, 2026-11-29)
**Date:** 2026-11-29 (decision 120, S3-02 AC1 and AC4)
**Code:** `development/backend/src/api/sentiment.py` (`served`), `GET /v1/securities/{symbol}/sentiment`
**Spec:** `docs/technical-specs/SENTIMENT_PULSE.md` §15

### Decision

`/v1/securities/{symbol}/sentiment` adds the current reading's headline: `value`, the stored `ticker_sentiment.value` (-1 to +1, to 4 places), and `label`, that value under the same cutoffs every item uses (`labels.label_for`: <= -0.2 negative, >= 0.2 positive, else neutral). A reading with items always has a value (`ck_ticker_sentiment_scored_or_empty`: a row that counted nothing has no items, so it is `no_breakdown`), so every `ok` body carries both. The card shows them above the News / Social tabs.

AC4 is met by serving the value as stored, never recomputing it from the items or the weights. `ticker_sentiment.weights_version` is **not** served or shown, and the API login gets no grant for it.

### Why

- **One labelling rule:** the headline and every bar's item use the same two cutoffs, so "Positive" means the same thing everywhere on the card.
- **Stored, not derived:** the page shows exactly the number the tally saved, the same one the 30-day trend's last bar shows (decision 116). That's the transparency AC4 asks for.
- **No weights version:** the team decided users don't need it. It's an internal audit field, and showing it would add noise without helping anyone read the card. It stays in the database for audits, and `test_nothing_the_api_may_not_read_is_served` keeps it out of the response. No grant change is needed: `value` was already granted for the trend.

---

## The dashboard may show the same licensed daily close

**Status:** Accepted (Bryan, 2026-11-27), for the MVP review audience only
**Date:** 2026-11-25 (decision 119, extends decision 118, S3-01)
**Code:** `development/backend/src/api/price.py` (`latest_closes`), `development/backend/src/api/dashboard.py` (`company_from_record`), `development/backend/src/api/app.py` (`dashboard_watchlist`)

### Decision

Decision 118 lets the read API read `daily_prices` "for the S3-01 Price Breakdown endpoint". This extends that use to `GET /api/watchlist`: each dashboard row's `price` and `change_percent` are the Price Breakdown's `close` and `change_percent` for that security, with its source, trading day and stale flag.

Nothing else changes:
- **No new grant:** the same twelve columns and the same `perennial_api` login.
- **The same licence rule:** only providers listed in `licensed_price_providers.json` (today Finnhub, approved for its free plan's quote) are shown, and rows from any other provider are left out first.
- **Decision 95 still holds:** a price, change or ARK share price carried in a publication's record is never served.

The approval covers the team and the course's MVP review, not the public. A public launch needs its own decision first: whether Finnhub's free-plan terms cover a public dashboard listing many companies' quotes has not been checked. That check belongs with the provider terms review still open in the rig's decision register (D8).

## The read API may read daily price snapshots from licensed providers

**Status:** Accepted
**Date:** 2026-11-21 (decision 118, S3-01)
**Code:** `development/database/ops/provision_roles.py` (`API_COLUMNS["daily_prices"]`), `development/backend/src/api/licensed_price_providers.json`

### Decision

`perennial_api` gets column-level SELECT on twelve columns of `perennial.daily_prices`, for the S3-01 Price Breakdown endpoint:
- `id`, `batch_id` and `security_id`;
- `trading_date`, `close` and `previous_close`;
- `high_52w`, `high_52w_date`, `low_52w` and `low_52w_date`;
- `currency` and `provider`.

It never gets `row_number` (the batch's internal order) or `quoted_at` (the provider's exact quote time; the API serves the trading day). There's no table-level grant and no write.

Reading a price isn't the same as displaying it. The route serves only rows whose `provider` is listed in `licensed_price_providers.json`, with a link to its terms and who approved it. Decision 95 found no source licensed for display; Finnhub is the first listed, approved by Bryan on 2026-11-16 for its free plan's quote and 52-week range. Any other provider, such as FMP, is left out before the route computes anything, the same way decision 112 drops market caps.

Like decision 113's `fundamentals` and S3-02's Sentiment Pulse columns (decisions 115 to 117), it's an exception to "published data only". A new column on `daily_prices` isn't granted by default, so it needs its own decision.

---

## Sentiment Pulse top articles: the API reads five news_articles columns

**Status:** Accepted
**Date:** 2026-11-21 (decision 117, S3-02 AC3)
**Code:** `development/backend/src/api/sentiment.py` (`top_articles`), `GET /v1/securities/{symbol}/sentiment/articles`,
`development/database/ops/provision_roles.py`
**Spec:** `docs/technical-specs/SENTIMENT_PULSE.md` §14

### Decision

AC3 lists the top 5 contributing articles of the current reading with headline, source,
credibility weight and label, each linking to the original. The route ranks the reading's
stored news items by the final weight the tally used and joins their articles.
`perennial_api` is granted `news_articles(id, headline, outlet, url, published_at)` and
`ticker_sentiment_items.news_article_id`. It is still refused `summary`, `finnhub_id`,
`match_rule` and `content_hash`, and every score.

### Why

Until now the read API never read source tables beyond fundamentals (decision 113). AC3
needs exactly the headline, publisher, date and link, which are public facts about a
published article, so the grant is limited to those columns. The weight is shown as a
share of the reading's total weight, because the raw product (tier x decay x relevance) has
no meaning on its own. Social posts are not listed: they have no headline or link.

---

## Sentiment Pulse 30-day trend: one stored value per day

**Status:** Accepted
**Date:** 2026-11-19 (decision 116, S3-02 AC2)
**Code:** `development/backend/src/api/sentiment.py` (`trend`), `GET /v1/securities/{symbol}/sentiment/trend`
**Spec:** `docs/technical-specs/SENTIMENT_PULSE.md` §13

### Decision

The trend serves the last 30 UTC days ending today, one point per day: the stored
`ticker_sentiment.value` of the row tallied that day (`tallied_on`), the newest batch
when a day was tallied twice. A day with no row, or a row that counted nothing
(`value` NULL), is `null`, and the page draws no bar. `perennial_api` is granted
`ticker_sentiment.value` for this.

### Why

AC2 asks for "that day's stored reading" with gaps, never zero, so the API serves
the stored value as is (no recomputation) and keeps "nothing scored" distinct from a
real 0. The value is the company's combined reading, so the chart is the same on the
News and Social tabs. It is a separate route so the breakdown's `unavailable` states
don't hide a month of history.

---

## Sentiment Pulse breakdown: stored items and social labels

**Status:** Accepted
**Date:** 2026-11-18 (decision 115, S3-02 piece 1)
**Code:** `development/database/migrations/versions/20261118_0026_sentiment_breakdown.py`,
`development/backend/src/services/credibility/labels.py`, `.../credibility/job.py`,
`.../credibility/social.py`, `development/backend/src/ingestion/importer.py` (`CHILD_TABLES`),
`development/backend/src/api/sentiment.py`
**Spec:** `docs/technical-specs/SENTIMENT_PULSE.md`

### Decision

The Company page's Sentiment Pulse shows, per channel, the share of positive,
neutral and negative items behind the current `ticker_sentiment` reading. To
build that from exactly what the tally counted:

1. The weighting run stores every counted article and post as a
   `ticker_sentiment_items` row with its row: the score, label and **final
   weight** (tier x age decay x relevance) it used. The importer writes them in
   the batch's transaction, and they are part of the record, so of the batch's
   content hash.
2. News bars are **weighted** shares (sum of a label's weights / sum of weights);
   social bars are **plain** shares (count / count). A channel with fewer than 3
   items says "Not enough coverage".
3. Social posts get a stored `label`, written by the pipeline (`run_social`) with
   the **article cutoffs** (<= -0.2 negative, >= 0.2 positive), now shared in
   `labels.py`. Existing rows are backfilled by 0026, and a CHECK keeps each label
   equal to its score's.
4. "Current" is the newest `ticker_sentiment` batch, not the one `current_scores`
   cites, so the pulse shows the freshest tally.
5. The read API may read `ticker_sentiment(id, batch_id, security_id, tallied_on)`
   and `ticker_sentiment_items(id, ticker_sentiment_id, kind, label, weight,
   item_at)`, nothing else of the sentiment sources.

### Why

- Recomputing weights at read time would duplicate the job's weighting and drift
  from the stored value when `source_weights.json` changes; stored items can't.
- The same items will serve S3-02's later "top 5 contributing articles" (AC 3).
- One label rule for both channels makes the two tabs mean the same thing.

### Consequences

- Readings tallied before 0026 have no items: the API reports `no_breakdown`
  until the pipeline runs once after deploy.
- Each `ticker_sentiment` batch payload also carries its items (they are part of
  the records), so payloads grow with the counted items.
- Downgrading 0026 is refused while any item exists.

---

## The read API may read fundamentals' line items

**Status:** Accepted
**Date:** 2026-11-02 (decision 113)
**Code:** `development/database/ops/provision_roles.py` (`API_COLUMNS["fundamentals"]`)

### Decision

`perennial_api` gets column-level SELECT on nine columns of `perennial.fundamentals`, for the S2-04 Financials endpoint:
- `id`, `batch_id` and `security_id`;
- `fiscal_year_end`, `line_item`, `value` and `unit`;
- `form` and `filed`.

It never gets `concept` (the XBRL tag a value came from) or `row_number` (the batch's internal order). There's no table-level grant and no write.

This is the one exception to "published data only". `fundamentals` is a raw source table, read here for its reported line items. Every other source table, and every run table, stays out of the API's reach. A new column on `fundamentals` isn't granted by default (the spec pins exactly eleven columns), so it needs its own decision.

---

## Explanation template explain-v2

**Status:** Accepted
**Date:** 2026-10-31
**Code:** `src/services/scores/explain.py` (`TEMPLATE_VERSION = "explain-v2"`)

### Decision

An explanation ("why Perennial recommends this company") lists only
**supporting** signals, at most three, each citing the stored record and value
it came from (decision 103 (c)):

- A fundamentals measure is a claim only if it is worth **at least 50 points**
  (the midpoint of its 0–100 range). Supporting measures go by points,
  highest first.
- Sentiment is a claim only if it **leans positive** (value above 0). When it
  does, it always keeps the **last** of the three places, so a company with
  three strong fundamentals measures still shows its news.
- A component the score lists as missing produces no claim.
- Claims are generated only for a recommended score. A recommended score with
  no supporting signal is `unavailable` with reason
  `insufficient_supporting_data` (S2-03 AC5).

The sentiment sentence names what was counted: "News coverage…",
"Social posts…" or "News and social posts… (a articles, b posts)", over the
batch's `window_days` (see the ticker_sentiment entry below).

### Why the version moved

Explain-v1 allowed any measure, including weak ones, so "Revenue shrank…" could
appear as a reason to recommend a company. Decision 103 (c) changed which
claims are made, but the template version first stayed `explain-v1` (#93).
A stored explanation is carried forward when its input digest **and** template
version are unchanged (S2-03 AC4), and the digest covers inputs only, so
explanations stored under the old rule would have been served unchanged.
Bumping to `explain-v2` (#97) makes every v1 explanation regenerate, while
v2 explanations still carry forward. A change to which claims are made, or to
their wording, needs a new template version.

---

## The ticker_sentiment contract

**Status:** Accepted
**Date:** 2026-10-30 (weights-v2 and weights-v3: 2026-11-01, with #85)
**Code:** migration 0018 (`perennial.ticker_sentiment`), written by
`src/services/credibility/job.py` (S1-05, #85) and read by
`src/services/scores/job.py`

### Decision

`ticker_sentiment` is the one table between the sentiment pipeline and the
Confidence Score. It is #85's table plus `model_version` (decision 108 (b)):
one row per security in the current production watchlist publication, per
derived run.

| Column | Meaning |
|---|---|
| `value` | The credibility-weighted sentiment, −1 to +1. **NULL when nothing was counted** in the window |
| `plain_average` | The unweighted mean of the same items, for comparison (S1-05 AC 1) |
| `article_count` | `news_count + social_count` |
| `news_count`, `social_count` | News articles and social posts counted |
| `first_at`, `last_at` | The oldest and newest counted item. NULL together with `value` |
| `weights_version` | The `source_weights.json` version the value was computed with |
| `model_version` | The news model. NULL exactly when `news_count` is 0 |

Rules for every reader:

- **No coverage** is a row with a NULL `value`, or no row at all. Both mean
  sentiment is missing; neither is treated as neutral (Confidence Score rule 4).
  Social posts alone do count as coverage.
- **As-of** is `last_at`'s UTC date, whatever the database session's time zone.
- **Version** is `weights_version`.
- **Window:** the batch envelope carries `window_days` (7 today). It must be an
  int of at least 1. A reader that needs the window and finds anything else
  fails `invalid_upstream` and writes nothing.

### Weight versions

Changing anything in `source_weights.json` changes its version, which every
row stores.

- **weights-v1:** each item weighted by its source's tier: wire and major
  outlets 1.0, financial media 0.7, aggregators, press releases and blogs 0.4,
  social platforms 0.2. An unlisted source gets the lowest weight.
- **weights-v2:** only on-topic articles count (`headline-match-v1`: the
  headline must name the company), and each item's weight halves every 3 days
  of age (`half_life_days`).
- **weights-v3:** the weighted average starts with a neutral 0 of
  weight 1 (`prior_weight`), so a value built on little data stays near zero.
  One fresh Reuters article at +0.8 gives +0.4; ten give +0.73.
- **weights-v4** (current): graded relevance (`headline-match-v2`): an article
  whose headline names the company counts in full, one that names it only in
  its summary counts at half weight. A story stored more than once for the same
  company (same headline and summary under several Finnhub ids, as syndicated
  copies are) counts once, as its earliest copy. The envelope adds
  `news_duplicates` and `news_summary_only`.

### Why

Two branches defined the same table independently (our 0018 contract and #85).
Decision 108 (b) kept #85's shape, which stores a row for every security, so
coverage is visible, and added `model_version` so a score's breakdown can name
the model behind it. The as-of, version and window rules exist so the score and
its explanation say exactly which data they used.

---

## Confidence Score composition

**Status:** Accepted, as built in score-v1 (proposed 2026-09-02; the original
proposal is kept below, followed by what was built)
**Date:** 2026-11-01
**Owners:** `@haohnguyen94-droid` `@Zura16` (evaluation), `@CohenK` (sentiment)

### Decision

The Confidence Score is a **single 0–100 number** blended from three
components, rather than several separate scores shown side by side.

| Component | Source | Weight | Native range |
|---|---|---|---|
| Fundamentals | Pattern evaluation — revenue, growth, margins | 60% | 0–100 |
| Sentiment | FinBERT over article text, credibility-weighted | 25% | −1 to +1 |
| Event exposure | GDELT | 15% | 0–100 |

### Why one number rather than three

A single score is the product's core promise: a beginner should not have to
reconcile three competing numbers to answer "is this company doing well?"
Splitting the score pushes interpretation work back onto exactly the user we
built this for.

The tradeoff is that a blended number can become opaque. The mitigation is the
M4 Score Break Down screen: the score is one number to the user and a
transparent weighted sum underneath, with each component, its weight, and its
value visible on tap.

### Why fundamentals dominate

Fundamentals move on quarters. Headlines move on hours. A sentiment-heavy
weighting produces a score that visibly jumps day to day, and users stop
trusting a number that changes without a reason they can see.

### Rules that keep the score stable

1. **Normalize before weighting.** FinBERT returns −1..+1. Map to 0..100 via
   `(s + 1) * 50` before it enters the blend. Mixing scales is the most common
   way a composite score quietly goes wrong.
2. **Cap sentiment swing.** Sentiment moves the final number by at most ±15
   points, so a single bad news cycle cannot sink a fundamentally strong
   company.
3. **Smooth over time.** Score sentiment over a 7-day rolling window with decay
   on older articles, rather than off whatever published today.
4. **Renormalize when a component is missing.** Small caps often have zero
   GDELT coverage. Treating absence as neutral (50) silently penalizes quiet
   companies — and quiet small caps are much of the Affordable & Growing
   bucket. Drop the missing component and redistribute its weight across the
   remaining ones.
5. **Store components, never just the total.** Every score row carries the
   three sub-scores, the weights applied, and a timestamp. This powers the
   breakdown screen and is the only way to debug a score after the fact.
6. **Version the weights.** A `score_version` column keeps today's 78
   interpretable after the weights are retuned.

### As built: score-v1

Code: `src/services/scores/scoring.py` (the blend) and
`src/services/scores/job.py` (the run).

- **Weights:** fundamentals 0.60, sentiment 0.25, event exposure 0.15,
  stored with every scores batch as `score_version` `score-v1`.
- **Event exposure was always missing in v1** until decision 127 (exposure-v1)
  filled it from the Insights events. When missing, its weight is redistributed
  over the present components (rule 4), never filled with a neutral 50.
- **Sufficiency:** a score needs fundamentals plus at least one other
  component. Without fundamentals it is `unavailable` (`no_fundamentals`);
  with fundamentals alone, `unavailable` (`only_fundamentals`).
- **Normalization (rule 1):** sentiment becomes `(value + 1) × 50`, rounded
  to 0.1.
- **Rounding:** half-even at each step: the effective weight
  (nominal / sum of present nominals) to 0.0001, each contribution
  (value × effective weight) to 0.01, and the score, the sum of the rounded
  contributions, to 0.1. So the contributions shown add up to the score
  within its 0.1 rounding: 55.06 + 19.26 = 74.32, shown as 74.3 (S2-02 AC2
  allows ±0.5).
- **The ±15 sentiment cap (rule 2) holds by construction.** Fundamentals are
  mandatory, so sentiment's largest effective weight is 0.25 / 0.85 = 0.2941,
  a swing of at most 14.7 points from neutral. There is no cap code. Revisit
  when event exposure arrives.
- **Smoothing (rule 3)** happens in the sentiment input, not in the blend:
  a 7-day window with each item's weight halving every 3 days (see the
  ticker_sentiment entry).
- **Stored components (rule 5):** every `company_scores` row stores each
  component's value, nominal weight, effective weight and contribution, plus
  the as-of and version of the record it used. The API recomputes the
  breakdown from the values and refuses a row that doesn't match.
- **Recommended:** status `ok`, score of at least 60, and the company is listed
  in the current production watchlist publication in **any** bucket,
  `unresolved` included (plan §8). Every row stores the publication it was
  judged against. With no production publication, nothing is recommended.
- **Serving:** the API reads scores only through the `current_scores` pointer
  table (one row per channel, like `current_publication`). This is an interim
  choice instead of the roadmap's `publications.kind`; it can be folded in
  later. Unchanged inputs reuse the stored batch, so the pointer and its
  `promoted_at` don't move (S2-01 AC2).
- **Related decisions:** D1 (a new scores batch regenerates its
  explanations), 103 (c) (see explain-v2 above), 108 (the ticker_sentiment
  contract above), plan §8 (recommended in any bucket).

### Open questions for the team

- Are 60 / 25 / 15 the right weights? They are a starting point, not a result.
- How is event exposure converted to 0–100? Answered by decision 127
  (exposure-v1): the mean of the company's Insights averages, `(s + 1) * 50`.
- What validates the score? Rank correlation against the Piotroski F-Score
  across the candidate list is the cheapest option: it is computable from data
  the fetchers already pull, it is publishable in the M5 writeup, and the
  divergences are more interesting than the agreements.

---

## GDELT as an event source, not a score validator

**Status:** Accepted
**Date:** 2026-09-02

### Decision

GDELT supplies global events and news coverage at the **front** of the
analysis, feeding both the event-exposure component and the article text that
FinBERT reads. It is not used to check or validate the fundamentals score.

### Why

An earlier design had GDELT cross-referencing the fundamentals score to
"increase accuracy." That does not work: GDELT reads text and has no concept of
revenue, so disagreement between the two says nothing about whether the
fundamentals score is correct. It only says news mood diverges from financial
performance — which is normal, and is itself information worth showing rather
than a signal to correct against.

Placed at the front instead, GDELT does the job it was built for and feeds the
Event Impact Flow directly.

### Implementation notes

- **DOC 2.0 API is free and needs no key:**
  `https://api.gdeltproject.org/api/v2/doc/doc?query=...&mode=artlist&format=json`
- **Entity resolution is the hard part.** GDELT returns organization names
  (`"Apple Inc"`), not tickers. A name→ticker lookup built from FMP's company
  list and cached in Supabase is required. Budget real time for this step.
- **Filter aggressively.** Restrict to candidate-list tickers and to a domain
  allowlist of reputable outlets. GDELT is very large.
- **The domain field feeds the credibility weighting** — the outlet arrives
  with every article, which is what makes source weighting possible at all.

---

## FinBERT for sentiment scoring

**Status:** Accepted
**Date:** 2026-09-02

### Decision

`ProsusAI/finbert` scores the sentiment of article text retrieved via GDELT.
Its output feeds the sentiment component of the Confidence Score.

### Implementation notes

- ~440MB, runs on CPU through `transformers`. Adequate for batches of headlines.
- **512-token limit.** Feed headline plus lead paragraph, not full articles.
- Trained on Financial PhraseBank, which is analyst-style prose. It handles
  wire copy well and **social media slang poorly** — worth measuring before
  pointing it at Reddit or X.
- Output is per-sentence, three-class softmax. Collapse to a continuous value
  with `P(positive) − P(negative)`, then aggregate per ticker using the source
  credibility weights.
- **Per-company text (`+text3`).** Finnhub ties one story to several
  companies, and each (story, company) pair is its own `news_articles` row. The
  model reads, per company, the headline and summary less the sentences that
  name another company the same story is stored for but not this one (match-v1,
  sentence by sentence), so "AMD gains share from Intel. Intel shares fell."
  no longer scores the same for both. A story stored for one company reads as
  before (`+text2`). The version bump re-scores the window once.
- **Shared sentences (`+text4`, decision 121).** A sentence naming both
  companies ("AMD gains share from Intel") is left out of both texts by
  default, or scored per company by a pinned aspect-based model (`+text4a`)
  once it passes its check.

### What FinBERT's confidence is not

A 0.91 positive score means "91% sure this sentence is positively worded." It
does not mean "91% chance this company performs well." The distinction matters
when labeling anything in the UI.
