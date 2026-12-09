"""
Table definitions for the `perennial` application schema.

These mirror development/database/migrations; a test asserts that the
migrated database and this metadata do not drift apart.

Batches are immutable snapshots of one source's fetcher output. Source rows
belong to exactly one batch. Operational queries can read the latest successful ingestion run per source.
Production readers use current_publication and its pinned source batches.
Neither read path aggregates rows across snapshots.
"""

from typing import Any, Iterable

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    Date,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    MetaData,
    Numeric,
    SmallInteger,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB

SCHEMA = "perennial"

# The watchlist publication pins exactly these sources; nothing else can block it.
WATCHLIST_SOURCES = (
    "congress_trades",
    "ark_holdings",
    "insider_trades",
    "short_interest",
)
# Sources whose rows are not about one security: no ticker, no securities FK.
SUBJECTLESS_SOURCES: tuple[str, ...] = (
    "gdelt_theme_volume",
    "gdelt_theme_articles",
    "gdelt_spike_results",  # derived from gdelt_theme_volume (collection_mode derived)
)
# Sources a publication pins row by row (publication_market_cap_rows), not by
# one batch in publication_sources. Not watchlist sources (M4 MC-A).
PINNED_ROW_SOURCES: tuple[str, ...] = ("market_caps",)
# Pattern evaluation (src/services/fundamentals): SEC EDGAR annual figures and the
# derived fundamentals score. Per security, never part of the watchlist publication.
FUNDAMENTALS_SOURCES: tuple[str, ...] = ("fundamentals", "fundamental_scores")
# S1-03 news ingestion (src/services/news): articles per security from Finnhub.
NEWS_SOURCES: tuple[str, ...] = ("news_articles",)
# Sprint 2 scores (src/services/scores): the ticker sentiment contract (#76), the
# derived score-v1 blend and its explanations. Per security, never in the watchlist.
SCORE_SOURCES: tuple[str, ...] = (
    "ticker_sentiment",
    "company_scores",
    "score_explanations",
)
# S1-05 sentiment (src/services/credibility): social post scores and article
# scores (written by S1-04). The weighted result is ticker_sentiment above.
SENTIMENT_SOURCES: tuple[str, ...] = (
    "social_posts",
    "article_sentiment",
)
# S3-01 prices (src/services/prices): a daily snapshot per security.
PRICE_SOURCES: tuple[str, ...] = ("daily_prices",)
# S4-01 top company news events (src/services/events): derived from news_articles.
# Each event names several companies, so its rows have no securities FK, but it
# isn't a GDELT source (SUBJECTLESS_SOURCES drive GDELT's staleness advisory).
EVENT_SOURCES: tuple[str, ...] = ("news_events",)
# Fair value (src/services/fair_value): a range derived from fundamentals.
FAIR_VALUE_SOURCES: tuple[str, ...] = ("fair_values",)
# The closed source vocabulary (CHECKs, CLI, locks). Append only; lifecycle lock
# keys are explicit per source (SOURCE_LOCK_KEYS).
SOURCES = (
    WATCHLIST_SOURCES
    + SUBJECTLESS_SOURCES
    + PINNED_ROW_SOURCES
    + FUNDAMENTALS_SOURCES
    + NEWS_SOURCES
    + SCORE_SOURCES
    + SENTIMENT_SOURCES
    + PRICE_SOURCES
    + EVENT_SOURCES
    + FAIR_VALUE_SOURCES
)
RUN_STATUSES = ("running", "succeeded", "failed", "abandoned")
COLLECTION_MODES = ("fixture", "file", "live", "derived")
PUBLICATION_EVENT_KINDS = ("quality_passed", "quality_override", "degraded", "rollback")
SECURITY_TYPES = ("common", "adr", "etf")
IDENTIFIER_SCHEMES = ("ticker", "figi", "cusip", "cik")

ERROR_SUMMARY_MAX = 1000
DIAGNOSTICS_MAX_BYTES = 16384

metadata = MetaData(
    schema=SCHEMA,
    naming_convention={
        "ix": "ix_%(table_name)s_%(column_0_N_name)s",
        "uq": "uq_%(table_name)s_%(column_0_N_name)s",
        "ck": "ck_%(table_name)s_%(constraint_name)s",
        "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
        "pk": "pk_%(table_name)s",
    },
)


def _in(column: str, values: Iterable[str]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def _id() -> Column[Any]:
    return Column("id", BigInteger, Identity(always=True), primary_key=True)


# One row per issuer (M4). Share classes such as GOOG and GOOGL stay distinct
# securities that point at one profile. sector/industry are expanded here from
# market_cap_observations; GDELT reads switch over in a later change.
company_profiles = Table(
    "company_profiles",
    metadata,
    _id(),
    Column("legal_name", Text),
    Column("sector", String(64)),
    Column("industry", String(128)),
    Column("alias_names", ARRAY(Text), nullable=False, server_default=text("'{}'")),
    # Issuer-level: one CIK can cover several share classes.
    Column("cik", String(10)),
    # The share class whose provider listing carries the issuer's insider filings.
    Column(
        "insider_reporting_security_id",
        BigInteger,
        ForeignKey(
            f"{SCHEMA}.securities.id",
            use_alter=True,
            name="fk_company_profiles_insider_reporting_security_id_securities",
        ),
    ),
    # S1-12: the stored excerpt, its source, and the SHA-256 of the description it
    # came from. The description itself is never stored (migration 0012).
    Column("summary", Text),
    Column("summary_grade", Numeric(5, 2)),
    Column("summary_status", String(16)),
    Column("summary_source_name", String(128)),
    Column("summary_source_url", Text),
    Column("summary_as_of", DateTime(timezone=True)),
    Column("description_digest", String(64)),
    UniqueConstraint("cik"),
    CheckConstraint("cik IS NULL OR cik ~ '^[0-9]{10}$'", name="cik_format"),
    CheckConstraint(
        "legal_name IS NULL OR btrim(legal_name) <> ''", name="legal_name_not_blank"
    ),
    CheckConstraint(
        "summary IS NULL OR (btrim(summary) <> '' AND char_length(summary) <= 4000)",
        name="summary_not_blank",
    ),
    CheckConstraint(
        "summary_status IS NULL OR summary_status IN ('ok', 'unavailable')",
        name="summary_status",
    ),
    CheckConstraint(
        "summary_source_name IS NULL OR btrim(summary_source_name) <> ''",
        name="summary_source_name_not_blank",
    ),
    # https with a host only: the API never serves another scheme (CS-5).
    CheckConstraint(
        "summary_source_url IS NULL OR (char_length(summary_source_url) <= 2048"
        " AND summary_source_url"
        " ~ '^https://[A-Za-z0-9.-]+(:[0-9]{1,5})?([/?#][^[:space:]]*)?$')",
        name="summary_source_url_https",
    ),
    CheckConstraint(
        "description_digest IS NULL OR description_digest ~ '^[0-9a-f]{64}$'",
        name="description_digest_sha256",
    ),
    # An ok summary is served, so every part of it must be stored (0013).
    CheckConstraint(
        "summary_status IS DISTINCT FROM 'ok' OR (summary IS NOT NULL"
        " AND summary_grade IS NOT NULL AND summary_source_name IS NOT NULL"
        " AND summary_source_url IS NOT NULL AND summary_as_of IS NOT NULL"
        " AND description_digest IS NOT NULL)",
        name="summary_ok_complete",
    ),
)

securities = Table(
    "securities",
    metadata,
    _id(),
    Column("symbol", String(20), nullable=False),
    Column("exchange", String(20)),
    Column("currency", String(3)),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    ),
    Column("name", Text),
    Column("security_type", String(16)),
    Column("country", String(2)),
    Column("figi", String(12)),
    Column("is_active", Boolean, nullable=False, server_default=text("true")),
    Column(
        "company_profile_id", BigInteger, ForeignKey(f"{SCHEMA}.company_profiles.id")
    ),
    UniqueConstraint("symbol"),
    UniqueConstraint("figi"),
    CheckConstraint(
        f"security_type IS NULL OR {_in('security_type', SECURITY_TYPES)}",
        name="security_type",
    ),
    CheckConstraint("country IS NULL OR country ~ '^[A-Z]{2}$'", name="country_format"),
    CheckConstraint("figi IS NULL OR figi ~ '^[A-Z0-9]{12}$'", name="figi_format"),
    CheckConstraint(
        "symbol = upper(symbol) AND symbol ~ '^[A-Z0-9][A-Z0-9./-]*$'",
        name="symbol_format",
    ),
    CheckConstraint(
        "exchange IS NULL OR exchange = upper(exchange)", name="exchange_upper"
    ),
    CheckConstraint(
        "currency IS NULL OR currency ~ '^[A-Z]{3}$'", name="currency_format"
    ),
)

Index("ix_securities_company_profile_id", securities.c.company_profile_id)
Index(
    "ix_securities_symbol_prefix",
    func.lower(securities.c.symbol).label("symbol_prefix"),
    postgresql_ops={"symbol_prefix": "text_pattern_ops"},
)
Index(
    "ix_securities_name_prefix",
    func.lower(securities.c.name).label("name_prefix"),
    postgresql_ops={"name_prefix": "text_pattern_ops"},
)

# Lookup-only aliases (M4). Provider spellings are encoded in value with a fixed
# provider prefix ("FINNHUB:BRK-B"); a bare value is the canonical ticker.
security_identifiers = Table(
    "security_identifiers",
    metadata,
    Column("scheme", String(16), primary_key=True),
    Column("value", String(64), primary_key=True),
    Column(
        "security_id", BigInteger, ForeignKey(f"{SCHEMA}.securities.id"), nullable=False
    ),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    ),
    CheckConstraint(_in("scheme", IDENTIFIER_SCHEMES), name="scheme"),
    CheckConstraint(
        "value = btrim(value) AND value <> '' AND value = upper(value)",
        name="value_format",
    ),
)
Index("ix_security_identifiers_security_id", security_identifiers.c.security_id)
Index(
    "ix_security_identifiers_ticker_prefix",
    func.lower(security_identifiers.c.value).label("ticker_prefix"),
    postgresql_ops={"ticker_prefix": "text_pattern_ops"},
    postgresql_where=security_identifiers.c.scheme == "ticker",
)

source_batches = Table(
    "source_batches",
    metadata,
    _id(),
    Column("source", String(32), nullable=False),
    Column("content_hash", String(64), nullable=False),
    Column("hash_version", String(16), nullable=False),
    Column(
        "imported_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    ),
    Column("source_as_of", Date),
    Column("record_count", Integer, nullable=False),
    Column("payload", JSONB, nullable=False),
    UniqueConstraint("source", "content_hash"),
    UniqueConstraint("id", "source"),  # target of the run -> batch composite FK
    CheckConstraint(_in("source", SOURCES), name="source"),
    CheckConstraint("content_hash ~ '^[0-9a-f]{64}$'", name="content_hash_format"),
    CheckConstraint("record_count >= 0", name="record_count"),
)

ingestion_runs = Table(
    "ingestion_runs",
    metadata,
    _id(),
    Column("source", String(32), nullable=False),
    Column("status", String(16), nullable=False),
    Column("collection_mode", String(16), nullable=False),
    Column("started_at", DateTime(timezone=True), nullable=False),
    Column("finished_at", DateTime(timezone=True)),
    Column("heartbeat_at", DateTime(timezone=True)),
    Column("collected_at", DateTime(timezone=True)),
    Column("coverage", JSONB),
    Column("input_count", Integer),
    Column("accepted_count", Integer),
    Column("batch_id", BigInteger),
    Column("reused_batch", Boolean),
    Column("hash_version", String(16)),
    Column("error_code", String(64)),
    Column("error_summary", Text),
    Column("diagnostics", JSONB),
    # A run can only reference a batch of its own source.
    ForeignKeyConstraint(
        ["batch_id", "source"],
        [f"{SCHEMA}.source_batches.id", f"{SCHEMA}.source_batches.source"],
        name="fk_ingestion_runs_batch_source",
    ),
    CheckConstraint(_in("source", SOURCES), name="source"),
    CheckConstraint(_in("status", RUN_STATUSES), name="status"),
    CheckConstraint(_in("collection_mode", COLLECTION_MODES), name="collection_mode"),
    CheckConstraint(
        "(status = 'succeeded' AND batch_id IS NOT NULL AND reused_batch IS NOT NULL "
        "AND error_code IS NULL AND finished_at IS NOT NULL) OR "
        "(status IN ('failed', 'abandoned') AND batch_id IS NULL AND error_code IS NOT NULL "
        "AND finished_at IS NOT NULL) OR "
        "(status = 'running' AND batch_id IS NULL AND error_code IS NULL AND finished_at IS NULL)",
        name="status_consistency",
    ),
    CheckConstraint(
        f"char_length(error_summary) <= {ERROR_SUMMARY_MAX}",
        name="error_summary_length",
    ),
    CheckConstraint(
        f"octet_length(diagnostics::text) <= {DIAGNOSTICS_MAX_BYTES}",
        name="diagnostics_size",
    ),
    CheckConstraint("finished_at >= started_at", name="finished_after_started"),
    UniqueConstraint("id", "batch_id", "source"),
)
Index(
    "ix_ingestion_runs_latest_success",
    ingestion_runs.c.source,
    ingestion_runs.c.finished_at.desc(),
    ingestion_runs.c.id.desc(),
    postgresql_where=text("status = 'succeeded'"),
)
Index("ix_ingestion_runs_batch_id", ingestion_runs.c.batch_id)


def _batch_fk() -> Column[Any]:
    return Column(
        "batch_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.source_batches.id", ondelete="CASCADE"),
        nullable=False,
    )


def _security_fk() -> Column[Any]:
    return Column(
        "security_id", BigInteger, ForeignKey(f"{SCHEMA}.securities.id"), nullable=False
    )


congress_trades = Table(
    "congress_trades",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("politician_name", String(200), nullable=False),
    Column("chamber", String(16)),
    Column("trade_type", String(100), nullable=False),
    Column("transaction_date", Date, nullable=False),
    Column("disclosure_date", Date),
    Column("amount_label", String(100)),
    Column("asset_description", String(500)),
    Column("asset_type", String(100)),
    Column("district", String(20)),
    Column("source_link", String(2048)),
    Column("data_source", String(32)),
    UniqueConstraint("batch_id", "row_number"),
    CheckConstraint("row_number >= 1", name="row_number"),
)
Index("ix_congress_trades_security_id", congress_trades.c.security_id)

ark_holdings = Table(
    "ark_holdings",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("company", String(300)),
    Column("funds", ARRAY(String(10)), nullable=False),
    Column("fund_count", Integer, nullable=False),
    # Sum of the ticker's weight across ARK funds; not a single 0-100 allocation.
    Column("total_weight", Numeric(20, 8), nullable=False),
    Column("share_price", Numeric(20, 6)),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint(
        "fund_count >= 1 AND fund_count = cardinality(funds)", name="fund_count"
    ),
    CheckConstraint("total_weight >= 0", name="total_weight"),
    CheckConstraint("share_price IS NULL OR share_price > 0", name="share_price"),
)
Index("ix_ark_holdings_security_id", ark_holdings.c.security_id)

insider_trades = Table(
    "insider_trades",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("insider_name", String(200), nullable=False),
    Column("transaction_type", String(50), nullable=False),
    Column("transaction_date", Date, nullable=False),
    Column("shares", Numeric(24, 6)),
    Column("value", Numeric(20, 2)),
    Column("bucket", String(32)),
    Column("data_source", String(32)),
    UniqueConstraint("batch_id", "row_number"),
    CheckConstraint("row_number >= 1", name="row_number"),
)
Index("ix_insider_trades_security_id", insider_trades.c.security_id)

short_interest = Table(
    "short_interest",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("settlement_date", Date, nullable=False),
    Column("short_interest_shares", BigInteger),
    Column("average_daily_volume", BigInteger),
    Column("days_to_cover", Numeric(12, 4)),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint(
        "short_interest_shares IS NULL OR short_interest_shares >= 0", name="shares"
    ),
    CheckConstraint(
        "average_daily_volume IS NULL OR average_daily_volume >= 0", name="volume"
    ),
    CheckConstraint(
        "days_to_cover IS NULL OR days_to_cover >= 0", name="days_to_cover"
    ),
)
Index("ix_short_interest_security_id", short_interest.c.security_id)

_THEME_FORMAT = "theme ~ '^[A-Z0-9_]{1,64}$'"

# GDELT through the ingestion contract: immutable batches with run lineage.
gdelt_theme_volume = Table(
    "gdelt_theme_volume",
    metadata,
    _id(),
    _batch_fk(),
    Column("row_number", Integer, nullable=False),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("article_count", Integer, nullable=False),
    Column("total_articles", BigInteger),
    Column("avg_tone", Numeric(8, 4)),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "theme", "day"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(_THEME_FORMAT, name="theme_format"),
    CheckConstraint("article_count >= 0", name="article_count"),
    CheckConstraint(
        "total_articles IS NULL OR total_articles >= 0", name="total_articles"
    ),
)

gdelt_theme_articles = Table(
    "gdelt_theme_articles",
    metadata,
    _id(),
    _batch_fk(),
    Column("row_number", Integer, nullable=False),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("url", String(2048), nullable=False),
    Column("title", String(500)),
    Column("domain", String(255)),
    Column("seen_at", DateTime(timezone=True)),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "theme", "url"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(_THEME_FORMAT, name="theme_format"),
    CheckConstraint("url ~ '^https?://'", name="url_scheme"),
)

gdelt_spike_results = Table(
    "gdelt_spike_results",
    metadata,
    _id(),
    _batch_fk(),
    Column("row_number", Integer, nullable=False),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("article_count", Integer, nullable=False),
    Column("baseline_median", Numeric(12, 2)),
    Column("observed_baseline_days", SmallInteger, nullable=False),
    Column("ratio", Numeric(10, 2)),
    Column("is_spike", Boolean),
    Column("rule_version", String(16), nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "theme", "day"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(_THEME_FORMAT, name="theme_format"),
    CheckConstraint("article_count >= 0", name="article_count"),
    CheckConstraint("observed_baseline_days >= 0", name="observed_baseline_days"),
)

# M4 market caps through the ingestion contract (MC-A): one row per security
# per batch, from one provider adapter. retrieved_at is the run's collected_at.
market_caps = Table(
    "market_caps",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("value", Numeric(24, 2)),  # NULL: the provider returned no value
    Column("currency", String(3), nullable=False),
    # In the row, not only the envelope: the envelope is not part of batch identity.
    Column("provider", String(32), nullable=False),
    Column("issuer_level", Boolean, nullable=False),  # never summed across classes
    Column("observed_at", DateTime(timezone=True)),
    Column("sector", String(64)),
    Column("industry", String(128)),
    UniqueConstraint("batch_id", "security_id"),
    UniqueConstraint("id", "batch_id", "security_id"),  # target of the pin FK
    CheckConstraint("value IS NULL OR value > 0", name="positive_value"),
    CheckConstraint("currency ~ '^[A-Z]{3}$'", name="currency"),
    CheckConstraint("provider ~ '^[a-z0-9_]{1,32}$'", name="provider"),
)
Index("ix_market_caps_security_id", market_caps.c.security_id)

SOURCE_TABLES = {
    "congress_trades": congress_trades,
    "ark_holdings": ark_holdings,
    "insider_trades": insider_trades,
    "short_interest": short_interest,
    "gdelt_theme_volume": gdelt_theme_volume,
    "gdelt_theme_articles": gdelt_theme_articles,
    "gdelt_spike_results": gdelt_spike_results,
    "market_caps": market_caps,
}

# These tables make collection lineage and publication explicit. Historical
# imports never change the single current-publication pointer by themselves.
run_dependencies = Table(
    "run_dependencies",
    metadata,
    Column(
        "run_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.ingestion_runs.id"),
        primary_key=True,
    ),
    Column("source", String(32), primary_key=True),
    Column("batch_id", BigInteger, nullable=False),
    # For a downstream run's Congress dependency: the accumulated history it
    # was planned from (congress_trade_history ids <= this). Publication pins it.
    Column("history_through_id", BigInteger),
    ForeignKeyConstraint(
        ["batch_id", "source"],
        [f"{SCHEMA}.source_batches.id", f"{SCHEMA}.source_batches.source"],
    ),
    CheckConstraint(
        "history_through_id IS NULL "
        "OR (source = 'congress_trades' AND history_through_id >= 0)",
        name="history_through_id",
    ),
)

publications = Table(
    "publications",
    metadata,
    _id(),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("ranking_version", String(32), nullable=False),
    Column("ranking_config", JSONB, nullable=False),
    Column("output", JSONB, nullable=False),
)

# Append-only audit beside publications. ranking_config is a replay input, so
# quality verdicts, degraded markers and rollbacks are recorded here instead.
publication_events = Table(
    "publication_events",
    metadata,
    _id(),
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        nullable=False,
    ),
    Column("kind", String(32), nullable=False),
    Column("actor", String(200)),
    Column("reason", String(500)),
    Column("checks", JSONB, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    CheckConstraint(_in("kind", PUBLICATION_EVENT_KINDS), name="kind"),
    CheckConstraint("actor IS NULL OR btrim(actor) <> ''", name="actor_not_blank"),
    CheckConstraint("reason IS NULL OR btrim(reason) <> ''", name="reason_not_blank"),
    CheckConstraint(
        "kind NOT IN ('quality_override', 'rollback') "
        "OR (actor IS NOT NULL AND reason IS NOT NULL)",
        name="decision_attributed",
    ),
    CheckConstraint("jsonb_typeof(checks) = 'object'", name="checks_object"),
)
Index("ix_publication_events_publication_id", publication_events.c.publication_id)
Index(
    "uq_publication_events_quality",
    publication_events.c.publication_id,
    unique=True,
    postgresql_where=text("kind IN ('quality_passed', 'quality_override')"),
)
Index(
    "uq_publication_events_degraded",
    publication_events.c.publication_id,
    unique=True,
    postgresql_where=text("kind = 'degraded'"),
)

publication_sources = Table(
    "publication_sources",
    metadata,
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        primary_key=True,
    ),
    Column("source", String(32), primary_key=True),
    Column("run_id", BigInteger, nullable=False),
    Column("batch_id", BigInteger, nullable=False),
    ForeignKeyConstraint(
        ["run_id", "batch_id", "source"],
        [
            f"{SCHEMA}.ingestion_runs.id",
            f"{SCHEMA}.ingestion_runs.batch_id",
            f"{SCHEMA}.ingestion_runs.source",
        ],
    ),
)

market_cap_observations = Table(
    "market_cap_observations",
    metadata,
    _id(),
    _security_fk(),
    Column("value", Numeric(24, 2)),
    Column("currency", String(3), nullable=False),
    Column("provider", String(32), nullable=False),
    Column("observed_at", DateTime(timezone=True)),
    Column("retrieved_at", DateTime(timezone=True), nullable=False),
    # Classification from the same profile response, so publications replay it too.
    Column("sector", String(64)),
    Column("industry", String(128)),
    CheckConstraint("value IS NULL OR value > 0", name="positive_value"),
    CheckConstraint("currency ~ '^[A-Z]{3}$'", name="currency"),
    UniqueConstraint("id", "security_id"),
)
Index(
    "ix_market_cap_observations_security_time",
    market_cap_observations.c.security_id,
    market_cap_observations.c.retrieved_at.desc(),
)

publication_market_caps = Table(
    "publication_market_caps",
    metadata,
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        primary_key=True,
    ),
    Column("security_id", BigInteger, primary_key=True),
    Column("observation_id", BigInteger, nullable=False),
    ForeignKeyConstraint(
        ["observation_id", "security_id"],
        [
            f"{SCHEMA}.market_cap_observations.id",
            f"{SCHEMA}.market_cap_observations.security_id",
        ],
    ),
)

# The exact market_caps row a publication used for each candidate (M4 MC-A).
# Every candidate gets a pin; all-NULL lineage means it was unavailable. The
# run records which retrieval made the row eligible: a reused batch can belong
# to several runs.
publication_market_cap_rows = Table(
    "publication_market_cap_rows",
    metadata,
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        primary_key=True,
    ),
    Column(
        "security_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.securities.id"),
        primary_key=True,
    ),
    Column("source", String(32), nullable=False),
    Column("run_id", BigInteger),
    Column("batch_id", BigInteger),
    Column("market_cap_id", BigInteger),
    ForeignKeyConstraint(
        ["run_id", "batch_id", "source"],
        [
            f"{SCHEMA}.ingestion_runs.id",
            f"{SCHEMA}.ingestion_runs.batch_id",
            f"{SCHEMA}.ingestion_runs.source",
        ],
    ),
    ForeignKeyConstraint(
        ["market_cap_id", "batch_id", "security_id"],
        [
            f"{SCHEMA}.market_caps.id",
            f"{SCHEMA}.market_caps.batch_id",
            f"{SCHEMA}.market_caps.security_id",
        ],
    ),
    CheckConstraint("source = 'market_caps'", name="source"),
    # The composite FKs only apply when every column is set.
    CheckConstraint(
        "(run_id IS NULL AND batch_id IS NULL AND market_cap_id IS NULL) OR "
        "(run_id IS NOT NULL AND batch_id IS NOT NULL AND market_cap_id IS NOT NULL)",
        name="lineage_all_or_none",
    ),
)
Index(
    "ix_publication_market_cap_rows_run_batch_source",
    publication_market_cap_rows.c.run_id,
    publication_market_cap_rows.c.batch_id,
    publication_market_cap_rows.c.source,
)
Index(
    "ix_publication_market_cap_rows_market_cap_batch_security",
    publication_market_cap_rows.c.market_cap_id,
    publication_market_cap_rows.c.batch_id,
    publication_market_cap_rows.c.security_id,
)

current_publication = Table(
    "current_publication",
    metadata,
    Column("channel", String(32), primary_key=True),
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        nullable=False,
    ),
    Column("promoted_at", DateTime(timezone=True), nullable=False),
)

# Supporting indexes for referencing FKs and per-source health lookups.
Index(
    "ix_publication_sources_run_batch_source",
    publication_sources.c.run_id,
    publication_sources.c.batch_id,
    publication_sources.c.source,
)
Index(
    "ix_run_dependencies_batch_source",
    run_dependencies.c.batch_id,
    run_dependencies.c.source,
)
Index(
    "ix_publication_market_caps_observation_security",
    publication_market_caps.c.observation_id,
    publication_market_caps.c.security_id,
)
Index(
    "ix_ingestion_runs_source_started",
    ingestion_runs.c.source,
    ingestion_runs.c.started_at.desc(),
    ingestion_runs.c.id.desc(),
)

# GDELT macro events (src/services/gdelt). Independent of SOURCES and publications.
gdelt_theme_days = Table(
    "gdelt_theme_days",
    metadata,
    _id(),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("article_count", Integer, nullable=False),
    Column("total_articles", BigInteger),
    Column("avg_tone", Numeric(8, 4)),
    Column("retrieved_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("theme", "day"),
    CheckConstraint("article_count >= 0", name="article_count"),
)

gdelt_articles = Table(
    "gdelt_articles",
    metadata,
    _id(),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("url", Text, nullable=False),
    Column("title", Text),
    Column("domain", String(255)),
    Column("seen_at", DateTime(timezone=True)),
    UniqueConstraint("theme", "day", "url"),
)

gdelt_spike_checks = Table(
    "gdelt_spike_checks",
    metadata,
    _id(),
    Column("theme", String(64), nullable=False),
    Column("day", Date, nullable=False),
    Column("article_count", Integer, nullable=False),
    Column("baseline_median", Numeric(12, 2), nullable=False),
    Column("ratio", Numeric(10, 2)),
    Column("is_spike", Boolean, nullable=False),
    Column("checked_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("theme", "day"),
)

# Accumulated Congress history (src/pipeline/congress_history.py). Append-only:
# each row is one distinct trade first seen in a live Congress batch.
congress_trade_history = Table(
    "congress_trade_history",
    metadata,
    Column("history_id", BigInteger, Identity(always=True), primary_key=True),
    Column("trade_key", String(64), nullable=False),
    Column("occurrence", Integer, nullable=False),
    _security_fk(),
    Column("politician_name", String(200), nullable=False),
    Column("chamber", String(16)),
    Column("trade_type", String(100), nullable=False),
    Column("transaction_date", Date, nullable=False),
    Column("disclosure_date", Date),
    Column("amount_label", String(100)),
    Column("asset_description", String(500)),
    Column("asset_type", String(100)),
    Column("district", String(20)),
    Column("source_link", String(2048)),
    Column("data_source", String(32)),
    Column(
        "first_seen_batch_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.source_batches.id"),
        nullable=False,
    ),
    UniqueConstraint("trade_key", "occurrence"),
    CheckConstraint("trade_key ~ '^[0-9a-f]{64}$'", name="trade_key_format"),
    CheckConstraint("occurrence >= 1", name="occurrence"),
)
Index("ix_congress_trade_history_security_id", congress_trade_history.c.security_id)
Index(
    "ix_congress_trade_history_chamber_disclosure",
    congress_trade_history.c.chamber,
    congress_trade_history.c.disclosure_date,
)
Index(
    "ix_congress_trade_history_first_seen_batch_id",
    congress_trade_history.c.first_seen_batch_id,
)

# A full free page that shared no row with stored history: trades may be missing.
congress_history_gaps = Table(
    "congress_history_gaps",
    metadata,
    _id(),
    Column("chamber", String(16), nullable=False),
    Column("newest_stored_date", Date, nullable=False),
    Column("oldest_seen_date", Date, nullable=False),
    Column("gap_days", Integer, nullable=False),
    Column(
        "detected_batch_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.source_batches.id"),
        nullable=False,
    ),
    Column(
        "detected_run_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.ingestion_runs.id"),
        nullable=False,
    ),
    Column(
        "created_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    ),
    UniqueConstraint("detected_batch_id", "chamber"),
    CheckConstraint("gap_days >= 0", name="gap_days"),
)
Index(
    "ix_congress_history_gaps_detected_run_id", congress_history_gaps.c.detected_run_id
)

# The history a publication ranked: every row with history_id <= through.
publication_history_watermarks = Table(
    "publication_history_watermarks",
    metadata,
    Column(
        "publication_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.publications.id"),
        primary_key=True,
    ),
    Column("source", String(32), primary_key=True),
    Column("through_history_id", BigInteger, nullable=False),
    CheckConstraint("source = 'congress_trades'", name="source"),
    CheckConstraint("through_history_id >= 0", name="through_history_id"),
)

# Pattern evaluation (docs/work-items/pattern-evaluation-design.md): SEC EDGAR
# annual line items per security, and the derived fundamentals score.
FUNDAMENTAL_LINE_ITEMS = (
    "revenue",
    "revenue_net_of_interest",
    "gross_profit",
    "cost_of_revenue",
    "operating_income",
    "pretax_income",
    "net_income",
    "operating_cash_flow",
    "assets",
    "current_assets",
    "current_liabilities",
    "liabilities",
    "long_term_debt",
    "equity",
    "diluted_shares",
    "noninterest_expense",
    # fair value (migration 0032)
    "capex",
    "cash",
    "capitalized_software",
    "stock_based_compensation",
    "short_term_investments",
    "debt_current",
    "long_term_debt_current",
    "short_term_borrowings",
    "preferred_equity",
    "net_income_common",
    "shares_outstanding",
)
FUNDAMENTAL_SCORE_MODELS = ("general", "bank")
FUNDAMENTAL_MISSING_CODES = (
    "no_revenue",
    "not_enough_data",
    "insufficient_history",
)

fundamentals = Table(
    "fundamentals",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("fiscal_year_end", Date, nullable=False),
    Column("line_item", String(32), nullable=False),
    Column("value", Numeric(24, 2), nullable=False),  # signed: losses are negative
    Column("unit", String(8), nullable=False),  # ISO currency, or "shares"
    Column("concept", String(160), nullable=False),  # the XBRL concept it came from
    Column("form", String(8), nullable=False),
    Column("filed", Date, nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "security_id", "fiscal_year_end", "line_item"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(_in("line_item", FUNDAMENTAL_LINE_ITEMS), name="line_item"),
    CheckConstraint("unit ~ '^([A-Z]{3}|shares)$'", name="unit"),
)
Index("ix_fundamentals_security_id", fundamentals.c.security_id)

fundamental_scores = Table(
    "fundamental_scores",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("fiscal_year_end", Date),
    Column("model", String(8)),
    Column("score", Numeric(4, 1)),  # NULL: not scored; see missing
    Column("missing", ARRAY(String(32)), nullable=False),
    Column("revenue_growth_3y", Numeric(16, 6)),
    Column("operating_margin", Numeric(16, 6)),
    Column("operating_margin_trend", Numeric(16, 6)),
    Column("return_on_equity", Numeric(16, 6)),
    Column("efficiency_ratio", Numeric(16, 6)),
    Column("profit_source", String(24)),
    Column("gross_margin", Numeric(16, 6)),
    Column("piotroski_score", SmallInteger),
    Column("piotroski_signals", SmallInteger, nullable=False),
    Column("score_version", String(32), nullable=False),
    # 0029, fundamentals-v2: the years revenue_growth_3y spans; NULL under v1.
    Column("growth_years", SmallInteger),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint(
        f"model IS NULL OR {_in('model', FUNDAMENTAL_SCORE_MODELS)}", name="model"
    ),
    CheckConstraint(
        "growth_years IS NULL OR growth_years BETWEEN 1 AND 3", name="growth_years"
    ),
    CheckConstraint("score IS NULL OR (score >= 0 AND score <= 100)", name="score"),
    CheckConstraint(
        "missing <@ ARRAY["
        + ", ".join(f"'{c}'" for c in FUNDAMENTAL_MISSING_CODES)
        + "]::varchar[]",
        name="missing_codes",
    ),
    CheckConstraint(
        "piotroski_signals BETWEEN 0 AND 9 AND (piotroski_score IS NULL OR "
        "piotroski_score BETWEEN 0 AND piotroski_signals)",
        name="piotroski",
    ),
)
Index("ix_fundamental_scores_security_id", fundamental_scores.c.security_id)

SOURCE_TABLES.update(fundamentals=fundamentals, fundamental_scores=fundamental_scores)

# S1-03 news ingestion (docs/work-items/news-ingestion-design-note.md). A batch holds
# only the (security, article) pairs first seen in that run, so the unique
# (security_id, finnhub_id) constraint makes a duplicate impossible across runs.
NEWS_CONTENT_RETRIEVED = ("headline_and_summary", "headline_only")
NEWS_MATCH_RULES = ("ticker", "name")
NEWS_COVERAGE_STATUSES = ("covered", "no_coverage", "error")

news_articles = Table(
    "news_articles",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("finnhub_id", BigInteger, nullable=False),
    Column("url", String(2048), nullable=False),
    Column("headline", String(500), nullable=False),
    Column("summary", String(2000)),  # Finnhub's, cut to fit (0020, decision 114)
    Column("outlet", String(100), nullable=False),
    Column("published_at", DateTime(timezone=True), nullable=False),
    Column("content_retrieved", String(24), nullable=False),
    Column("match_rule", String(8), nullable=False),
    Column("content_hash", String(64), nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("security_id", "finnhub_id"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint("finnhub_id > 0", name="finnhub_id"),
    CheckConstraint("url ~ '^https?://'", name="url_scheme"),
    CheckConstraint(
        _in("content_retrieved", NEWS_CONTENT_RETRIEVED), name="content_retrieved"
    ),
    CheckConstraint(_in("match_rule", NEWS_MATCH_RULES), name="match_rule"),
    CheckConstraint("content_hash ~ '^[0-9a-f]{64}$'", name="content_hash"),
)
Index("ix_news_articles_published_at", news_articles.c.published_at)

# One row per (run, security): the article counts, or why there were none.
news_coverage = Table(
    "news_coverage",
    metadata,
    _id(),
    Column(
        "run_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.ingestion_runs.id", ondelete="CASCADE"),
        nullable=False,
    ),
    _security_fk(),
    Column("status", String(16), nullable=False),
    Column("articles_found", Integer, nullable=False),
    Column("articles_new", Integer, nullable=False),
    Column("error_code", String(64)),
    UniqueConstraint("run_id", "security_id"),
    CheckConstraint(_in("status", NEWS_COVERAGE_STATUSES), name="status"),
    CheckConstraint(
        "articles_found >= 0 AND articles_new >= 0 AND articles_new <= articles_found",
        name="counts",
    ),
    CheckConstraint("(status = 'error') = (error_code IS NOT NULL)", name="error_code"),
    CheckConstraint(
        "status <> 'no_coverage' OR articles_found = 0", name="no_coverage_empty"
    ),
)
Index("ix_news_coverage_security_id", news_coverage.c.security_id)

SOURCE_TABLES.update(news_articles=news_articles)

# Sprint 2 scores (output/sprint-2/s2-stories-plan.md §3.1, §4). The API reads a
# batch only through current_scores, like current_publication.
SCORE_COMPONENTS = ("fundamentals", "sentiment", "event_exposure")  # fixed order
SCORE_STATUSES = ("ok", "unavailable")
SCORE_UNAVAILABLE_REASONS = ("no_fundamentals", "only_fundamentals")
EXPLANATION_STATUSES = ("ok", "not_recommended", "unavailable")
EXPLANATION_REASONS = ("insufficient_supporting_data", "score_unavailable")
EXPLANATION_MAX_CLAIMS = 3

# S1-05 source credibility weighting (docs/work-items/source-credibility-design-note.md).
SOCIAL_PLATFORMS = ("reddit", "bluesky", "mastodon", "youtube")

# The three sentiment labels and the score cutoffs between them, as in
# src/services/credibility/labels.py (0022 for articles, 0026 for social posts).
SENTIMENT_LABELS = ("negative", "neutral", "positive")
LABEL_OF_SCORE = (
    "CASE WHEN score <= -0.2 THEN 'negative' "
    "WHEN score >= 0.2 THEN 'positive' ELSE 'neutral' END"
)

# One row per (platform post, security), written by the social sentiment pipeline.
# Scores are FinTwitBERT's bullish minus bearish probability, in [-1, 1].
social_posts = Table(
    "social_posts",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("platform", String(16), nullable=False),
    Column("post_id", String(500), nullable=False),
    Column("score", Numeric(5, 4), nullable=False),
    # 0026: the label its score falls in, with the article scorer's cutoffs
    Column("label", String(8), nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "security_id", "platform", "post_id"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(_in("platform", SOCIAL_PLATFORMS), name="platform"),
    CheckConstraint("score >= -1 AND score <= 1", name="score"),
    CheckConstraint(_in("label", SENTIMENT_LABELS), name="label"),
    CheckConstraint(f"label = {LABEL_OF_SCORE}", name="label_of_score"),
)
Index("ix_social_posts_security_id", social_posts.c.security_id)

ARTICLE_SENTIMENT_LABELS = SENTIMENT_LABELS

# S1-04's output, the agreed handoff: one score in [-1, 1] per news article and
# model. A batch holds only newly scored articles; readers take each article's
# score from its latest batch.
article_sentiment = Table(
    "article_sentiment",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column(
        "news_article_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.news_articles.id"),
        nullable=False,
    ),
    Column("score", Numeric(5, 4), nullable=False),
    Column("model", String(64), nullable=False),
    # JOB-7 AC 1 (0022): the label the score falls in, and the model's probability
    # for that label's class. NULL only on rows scored before 0022.
    Column("label", String(8)),
    Column("confidence", Numeric(5, 4)),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("news_article_id", "model"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint("score >= -1 AND score <= 1", name="score"),
    CheckConstraint(
        f"label IS NULL OR {_in('label', ARTICLE_SENTIMENT_LABELS)}", name="label"
    ),
    CheckConstraint("confidence >= 0 AND confidence <= 1", name="confidence"),
    CheckConstraint("(label IS NULL) = (confidence IS NULL)", name="label_confidence"),
)
Index("ix_article_sentiment_security_id", article_sentiment.c.security_id)

# The publisher behind each Finnhub link (its redirect target's host). Written
# only on a successful lookup, so a failed one is retried by the next run.
news_publishers = Table(
    "news_publishers",
    metadata,
    Column("finnhub_id", BigInteger, primary_key=True),
    Column("domain", String(253), nullable=False),
    Column("resolved_at", DateTime(timezone=True), nullable=False),
    CheckConstraint("finnhub_id > 0", name="finnhub_id"),
    CheckConstraint("domain ~ '^[a-z0-9.-]+$'", name="domain"),
)

SOURCE_TABLES.update(social_posts=social_posts, article_sentiment=article_sentiment)

# JOB-7 / AC 4: failed article-scoring attempts, per article and model version. The
# scorer writes it: a row exists only while an article is unscored after at least one
# failed attempt, attempts and last_error are bumped on each failure, and the row is
# deleted once the article is scored. At ARTICLE_SCORING_MAX_ATTEMPTS the article is
# no longer read. A new model version has no rows, so its retries start fresh.
ARTICLE_SCORING_ERRORS = ("failed", "timeout", "import_failed")
ARTICLE_SCORING_MAX_ATTEMPTS = 3

article_scoring_attempts = Table(
    "article_scoring_attempts",
    metadata,
    Column(
        "news_article_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.news_articles.id", ondelete="CASCADE"),
        primary_key=True,
    ),
    Column("model", String(64), primary_key=True),
    Column("attempts", SmallInteger, nullable=False),
    Column("last_error", String(16), nullable=False),
    Column(
        "updated_at",
        DateTime(timezone=True),
        nullable=False,
        server_default=text("now()"),
    ),
    CheckConstraint("attempts >= 1", name="attempts"),
    CheckConstraint(_in("last_error", ARTICLE_SCORING_ERRORS), name="last_error"),
)

# The credibility-weighted sentiment per security over the window (derived): PR #85's
# table plus model_version (decision 108). One row per (batch, security).
ticker_sentiment = Table(
    "ticker_sentiment",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("value", Numeric(5, 4)),  # NULL: nothing scored in the window
    Column("plain_average", Numeric(5, 4)),
    Column("article_count", Integer, nullable=False),
    Column("news_count", Integer, nullable=False),
    Column("social_count", Integer, nullable=False),
    Column("first_at", DateTime(timezone=True)),
    Column("last_at", DateTime(timezone=True)),
    Column("weights_version", String(32), nullable=False),
    Column("model_version", String(64)),  # the news model; NULL when no news counted
    # 0023: social posts only; NULL when none counted
    Column("social_sentiment", Numeric(5, 4)),
    # 0025: the UTC date the run tallied these scores (first_at/last_at are the
    # scored items' window, not the run)
    Column("tallied_on", Date, nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(
        "news_count >= 0 AND social_count >= 0 "
        "AND article_count = news_count + social_count",
        name="counts",
    ),
    CheckConstraint(
        "(article_count = 0) = (value IS NULL) "
        "AND (value IS NULL) = (plain_average IS NULL) "
        "AND (value IS NULL) = (first_at IS NULL) "
        "AND (first_at IS NULL) = (last_at IS NULL)",
        name="scored_or_empty",
    ),
    CheckConstraint(
        "value IS NULL OR (value BETWEEN -1 AND 1 AND plain_average BETWEEN -1 AND 1 "
        "AND first_at <= last_at)",
        name="value_range",
    ),
    CheckConstraint("(news_count = 0) = (model_version IS NULL)", name="model_version"),
    CheckConstraint(
        "social_sentiment IS NULL OR social_sentiment BETWEEN -1 AND 1",
        name="social_sentiment_range",
    ),
    CheckConstraint(
        "social_sentiment IS NULL OR social_count > 0 OR social_sentiment = 0",
        name="social_sentiment_counted",
    ),
)
Index("ix_ticker_sentiment_security_id", ticker_sentiment.c.security_id)

# 0026 (S3-02): every article or post a ticker_sentiment row counted, with the
# score, label and final weight (tier x age decay x relevance) the weighting used.
# Written by the importer with its ticker_sentiment row; the read API sums them
# into the Sentiment Pulse breakdown. Rows written before 0026 have none.
SENTIMENT_ITEM_KINDS = ("news", "social")

ticker_sentiment_items = Table(
    "ticker_sentiment_items",
    metadata,
    _id(),
    Column(
        "ticker_sentiment_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.ticker_sentiment.id"),
        nullable=False,
    ),
    Column("kind", String(8), nullable=False),
    Column("news_article_id", BigInteger, ForeignKey(f"{SCHEMA}.news_articles.id")),
    Column("social_post_id", BigInteger, ForeignKey(f"{SCHEMA}.social_posts.id")),
    Column("score", Numeric(5, 4), nullable=False),
    Column("label", String(8), nullable=False),
    Column("weight", Numeric(12, 10), nullable=False),
    Column("item_at", DateTime(timezone=True), nullable=False),
    UniqueConstraint("ticker_sentiment_id", "news_article_id"),
    UniqueConstraint("ticker_sentiment_id", "social_post_id"),
    CheckConstraint(_in("kind", SENTIMENT_ITEM_KINDS), name="kind"),
    CheckConstraint(
        "(kind = 'news') = (news_article_id IS NOT NULL) "
        "AND (kind = 'social') = (social_post_id IS NOT NULL)",
        name="kind_source",
    ),
    CheckConstraint("score >= -1 AND score <= 1", name="score"),
    CheckConstraint(_in("label", SENTIMENT_LABELS), name="label"),
    CheckConstraint("weight >= 0", name="weight"),
)


def _score_component(name: str) -> list[Any]:
    """One component's breakdown; record_id has no FK (its table follows from the component)."""
    return [
        Column(f"{name}_value", Numeric(4, 1)),
        Column(f"{name}_nominal_weight", Numeric(5, 4), nullable=False),
        Column(f"{name}_weight", Numeric(5, 4)),  # effective, after redistribution
        Column(f"{name}_contribution", Numeric(5, 2)),
        Column(f"{name}_input_as_of", Date),
        Column(f"{name}_input_version", String(32)),
        Column(f"{name}_record_id", BigInteger),
        CheckConstraint(
            f"({name}_value IS NULL OR {name}_value BETWEEN 0 AND 100)"
            f" AND {name}_nominal_weight BETWEEN 0 AND 1"
            f" AND ({name}_weight IS NULL OR {name}_weight BETWEEN 0 AND 1)"
            f" AND ({name}_contribution IS NULL OR {name}_contribution BETWEEN 0 AND 100)",
            name=name,
        ),
        # A component is listed as missing exactly when it has no value.
        CheckConstraint(
            f"({name}_value IS NULL) = ('{name}' = ANY (missing))",
            name=f"{name}_missing",
        ),
    ]


company_scores = Table(
    "company_scores",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("status", String(16), nullable=False),
    Column("unavailable_reason", String(32)),
    Column("score", Numeric(4, 1)),  # NULL: unavailable; see unavailable_reason
    Column("score_version", String(32), nullable=False),
    Column("missing", ARRAY(String(32)), nullable=False),
    Column("recommended", Boolean, nullable=False),
    # The watchlist publication `recommended` was judged against.
    Column(
        "watchlist_publication_id", BigInteger, ForeignKey(f"{SCHEMA}.publications.id")
    ),
    *(part for name in SCORE_COMPONENTS for part in _score_component(name)),
    UniqueConstraint("batch_id", "security_id"),
    UniqueConstraint("id", "security_id"),  # score_explanations' composite FK target
    CheckConstraint(_in("status", SCORE_STATUSES), name="status"),
    CheckConstraint("score IS NULL OR score BETWEEN 0 AND 100", name="score"),
    CheckConstraint("(status = 'ok') = (score IS NOT NULL)", name="status_score"),
    CheckConstraint(
        "(status = 'unavailable') = (unavailable_reason IS NOT NULL)",
        name="status_reason",
    ),
    CheckConstraint(
        "unavailable_reason IS NULL OR "
        + _in("unavailable_reason", SCORE_UNAVAILABLE_REASONS),
        name="unavailable_reason",
    ),
    CheckConstraint(
        "missing <@ ARRAY["
        + ", ".join(f"'{c}'" for c in SCORE_COMPONENTS)
        + "]::varchar[]",
        name="missing_components",
    ),
    CheckConstraint(
        "NOT recommended OR (status = 'ok' AND score >= 60"
        " AND watchlist_publication_id IS NOT NULL)",
        name="recommended",
    ),
)
Index("ix_company_scores_security_id", company_scores.c.security_id)

score_explanations = Table(
    "score_explanations",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("company_score_id", BigInteger, nullable=False),
    # Composite (checker F1): an explanation can only name a score of its own security.
    ForeignKeyConstraint(
        ["company_score_id", "security_id"],
        [f"{SCHEMA}.company_scores.id", f"{SCHEMA}.company_scores.security_id"],
    ),
    Column("status", String(16), nullable=False),
    Column("reason", String(32)),
    Column("template_version", String(32), nullable=False),
    Column("claims", JSONB, nullable=False),
    Column("input_digest", String(64), nullable=False),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint(_in("status", EXPLANATION_STATUSES), name="status"),
    CheckConstraint(
        "(status = 'unavailable') = (reason IS NOT NULL)", name="status_reason"
    ),
    CheckConstraint(
        "reason IS NULL OR " + _in("reason", EXPLANATION_REASONS), name="reason"
    ),
    # CASE, not AND: jsonb_array_length raises on a non-array instead of failing the check.
    CheckConstraint(
        "CASE WHEN jsonb_typeof(claims) = 'array' THEN jsonb_array_length(claims) <= "
        f"{EXPLANATION_MAX_CLAIMS} ELSE false END",
        name="claims",
    ),
    CheckConstraint("(status = 'ok') = (claims <> '[]'::jsonb)", name="status_claims"),
    CheckConstraint("input_digest ~ '^[0-9a-f]{64}$'", name="input_digest"),
)
Index("ix_score_explanations_security_id", score_explanations.c.security_id)
Index("ix_score_explanations_company_score_id", score_explanations.c.company_score_id)

SOURCE_TABLES.update(
    ticker_sentiment=ticker_sentiment,
    company_scores=company_scores,
    score_explanations=score_explanations,
)

# The scores batch each channel serves; the API reads company_scores only through it.
current_scores = Table(
    "current_scores",
    metadata,
    Column("channel", String(32), primary_key=True),
    Column(
        "batch_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.source_batches.id"),
        nullable=False,
    ),
    Column("promoted_at", DateTime(timezone=True), nullable=False),
)

# S3-01: one price snapshot per security, taken after the US close. The API serves
# a security's newest row, and only from a licensed provider (src/api/price.py).
daily_prices = Table(
    "daily_prices",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("row_number", Integer, nullable=False),
    Column("trading_date", Date, nullable=False),
    Column("quoted_at", DateTime(timezone=True), nullable=False),
    Column("close", Numeric(20, 6), nullable=False),
    Column("previous_close", Numeric(20, 6)),
    Column("high_52w", Numeric(20, 6)),
    Column("high_52w_date", Date),
    Column("low_52w", Numeric(20, 6)),
    Column("low_52w_date", Date),
    Column("currency", String(3), nullable=False),
    Column("provider", String(32), nullable=False),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint(
        "close > 0 AND (previous_close IS NULL OR previous_close > 0)", name="close"
    ),
    CheckConstraint(
        "(high_52w IS NULL) = (low_52w IS NULL)"
        " AND (low_52w IS NULL OR (low_52w > 0 AND low_52w <= high_52w))",
        name="range",
    ),
    CheckConstraint(
        "(high_52w IS NOT NULL OR high_52w_date IS NULL)"
        " AND (low_52w IS NOT NULL OR low_52w_date IS NULL)",
        name="range_dates",
    ),
    CheckConstraint("currency ~ '^[A-Z]{3}$'", name="currency"),
    CheckConstraint("provider ~ '^[a-z0-9_]{1,32}$'", name="provider"),
)
Index("ix_daily_prices_security_id", daily_prices.c.security_id)

SOURCE_TABLES.update(daily_prices=daily_prices)

# S4-01 (0030): this week's company news grouped into events by rule events-v1
# (src/services/events/grouping.py). built_at, the run's as-of time, is the same
# on every row. rank is the event's place (1 = top); row_number is only the
# importer's canonical order. symbols are the tickers its articles are stored for. A run's news_articles dependency
# (run_dependencies) is the newest news batch it read.
news_events = Table(
    "news_events",
    metadata,
    _id(),
    _batch_fk(),
    Column("row_number", Integer, nullable=False),
    Column("rank", Integer, nullable=False),
    Column("title", String(500), nullable=False),
    Column("title_url", String(2048), nullable=False),
    Column("symbols", ARRAY(String(16)), nullable=False),
    Column("article_count", Integer, nullable=False),
    Column("outlet_count", Integer, nullable=False),
    Column("first_published_at", DateTime(timezone=True), nullable=False),
    Column("last_published_at", DateTime(timezone=True), nullable=False),
    Column("rule_version", String(16), nullable=False),
    Column("built_at", DateTime(timezone=True), nullable=False),
    # S4-02/S4-03 (0031): each named company's average article_sentiment over the
    # event's stories, [{symbol, articles, score}]. NULL on batches from before 0031.
    Column("company_sentiment", JSONB),
    UniqueConstraint("batch_id", "row_number"),
    UniqueConstraint("batch_id", "rank"),
    CheckConstraint("row_number >= 1", name="row_number"),
    CheckConstraint("rank >= 1", name="rank"),
    CheckConstraint("title_url ~ '^https?://'", name="title_url_scheme"),
    CheckConstraint("cardinality(symbols) >= 1", name="symbols"),
    CheckConstraint(
        "article_count >= 1 AND outlet_count >= 1 AND outlet_count <= article_count",
        name="counts",
    ),
    CheckConstraint("first_published_at <= last_published_at", name="published"),
    CheckConstraint(
        "company_sentiment IS NULL OR jsonb_typeof(company_sentiment) = 'array'",
        name="company_sentiment",
    ),
)

# One row per story an event holds, in published order (position 1 = oldest): the
# news_articles row whose headline, outlet, link and date the page shows.
news_event_articles = Table(
    "news_event_articles",
    metadata,
    _id(),
    Column(
        "news_event_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.news_events.id", ondelete="CASCADE"),
        nullable=False,
    ),
    Column(
        "news_article_id",
        BigInteger,
        ForeignKey(f"{SCHEMA}.news_articles.id"),
        nullable=False,
    ),
    Column("position", Integer, nullable=False),
    UniqueConstraint("news_event_id", "position"),
    UniqueConstraint("news_event_id", "news_article_id"),
    CheckConstraint("position >= 1", name="position"),
)
Index("ix_news_event_articles_news_article_id", news_event_articles.c.news_article_id)

SOURCE_TABLES.update(news_events=news_events)
# fair value (src/services/fair_value): one row per security in a fundamentals
# batch. "ok" rows carry the low/base/high per-share range and the inputs behind it
# (a DCF, or book value for banks); "unavailable" rows carry one reason and no range.
FAIR_VALUE_METHODS = ("dcf", "book_value")
FAIR_VALUE_REASONS = (
    "foreign_filer",
    "non_usd_reporting",
    "no_operating_cash_flow",
    "no_capex",
    "no_shares",
    "insufficient_history",
    "negative_free_cash_flow",
    "negative_equity_value",
    "low_return_on_equity",
)
FAIR_VALUE_ASSUMED_ZERO = ("cash", "debt", "stock_based_compensation")
FAIR_VALUE_SHARE_BASES = ("current", "diluted")

fair_values = Table(
    "fair_values",
    metadata,
    _id(),
    _batch_fk(),
    _security_fk(),
    Column("fiscal_year_end", Date),
    Column("status", String(16), nullable=False),
    Column("unavailable_reason", String(32)),
    Column("method", String(16)),
    Column("low", Numeric(20, 6)),
    Column("base", Numeric(20, 6)),
    Column("high", Numeric(20, 6)),
    Column("currency", String(3)),
    # dcf inputs: free cash flow = the average margin x revenue, after stock pay
    Column("revenue", Numeric(24, 2)),
    Column("fcf_margin", Numeric(16, 6)),
    Column("free_cash_flow", Numeric(24, 2)),
    Column("stock_based_compensation", Numeric(24, 2)),
    Column("growth_rate", Numeric(16, 6)),
    Column("cash", Numeric(24, 2)),
    Column("debt", Numeric(24, 2)),
    # book_value inputs (banks)
    Column("book_value_per_share", Numeric(20, 6)),
    Column("return_on_equity", Numeric(16, 6)),
    # both
    Column("shares", Numeric(24, 2)),
    Column("share_basis", String(8)),
    Column("assumed_zero", ARRAY(String(32)), nullable=False),
    Column("model_version", String(32), nullable=False),
    UniqueConstraint("batch_id", "security_id"),
    CheckConstraint("status IN ('ok', 'unavailable')", name="status"),
    CheckConstraint(
        "unavailable_reason IS NULL OR "
        + _in("unavailable_reason", FAIR_VALUE_REASONS),
        name="unavailable_reason",
    ),
    # ok: a positive, ordered range in USD and no reason; unavailable: a reason, no range.
    CheckConstraint(
        "share_basis IS NULL OR " + _in("share_basis", FAIR_VALUE_SHARE_BASES),
        name="share_basis",
    ),
    CheckConstraint(
        "(status = 'ok' AND unavailable_reason IS NULL"
        " AND " + _in("method", FAIR_VALUE_METHODS) + " AND currency = 'USD'"
        " AND low > 0 AND low <= base AND base <= high)"
        " OR (status = 'unavailable' AND unavailable_reason IS NOT NULL"
        " AND method IS NULL AND low IS NULL AND base IS NULL AND high IS NULL"
        " AND currency IS NULL)",
        name="range",
    ),
    CheckConstraint(
        "assumed_zero <@ ARRAY["
        + ", ".join(f"'{c}'" for c in FAIR_VALUE_ASSUMED_ZERO)
        + "]::varchar[]",
        name="assumed_zero",
    ),
)
Index("ix_fair_values_security_id", fair_values.c.security_id)

SOURCE_TABLES.update(fair_values=fair_values)
