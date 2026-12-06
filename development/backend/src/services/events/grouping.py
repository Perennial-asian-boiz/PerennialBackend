"""S4-01 grouping rule events-v1: this week's company news, grouped into events.

Pure functions over article rows and their embeddings; the job (job.py) reads
news_articles, embeds the texts (embedder.py) and stores the result. Nothing
here touches the database or a model, so the rule is tested with fake vectors.

The rule, in order:

1. Stories. news_articles stores an article once per company it names (one row
   per security and Finnhub id), so rows with the same Finnhub id are one story
   tagged to each of their tickers. Copies of a story under several Finnhub ids
   from the same outlet with the same headline are one story too (the earliest
   copy, with the tickers of all copies). Copies from different outlets stay
   separate stories: each is one more outlet carrying the event.
2. Roundups. A story tagged to more than ROUNDUP_MAX_COMPANIES companies ("10
   stocks to watch") is left out (AC 2).
3. Links. Two stories may join the same event only if they share a ticker, and
   their embeddings' cosine similarity is at least the threshold (tuned with
   scripts/check_event_threshold.py). Sharing a ticker keeps look-alike stories
   about different companies apart ("Apple beats estimates" and "Microsoft beats
   estimates" read almost the same to the model).
4. Events. Stories are merged by average linkage: the two groups with the
   highest average similarity (over their pairs that may link; a story tagged
   to AMD and Intel joins an AMD story and an Intel story into one event) merge while that average is at least the threshold and the merged group
   spans at most LINK_WINDOW, so a developing story becomes separate events
   ("ousts CEO" on Monday, "reinstates CEO" on Wednesday; S4-01 Q2).
5. Title. The member headline closest to the group's centroid (highest average
   similarity to the other members), ties to the earliest (AC 3, Q3). Never
   generated text.
6. Listing. An event counts only with at least MIN_ARTICLES stories from at
   least MIN_OUTLETS outlets (AC 5). Events rank by distinct outlets as Finnhub
   names them, then stories, then the most recent story (AC 1, Q5).
"""

from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

import numpy as np

RULE_VERSION = "events-v1"
WINDOW = timedelta(days=7)
ROUNDUP_MAX_COMPANIES = 4
LINK_WINDOW = timedelta(days=2)
MIN_ARTICLES = 3
MIN_OUTLETS = 2
# Picked by scripts/check_event_threshold.py on the 48 hand-labelled pairs
# (2026-12-05, MiniLM @1110a243): 0.61 gets 46 of 48 right (95.8%). Its two
# misses are what steps 3 and 4 handle: "ousts" vs "reinstates" a week apart
# (the 2-day window) and Microsoft vs Alphabet beating estimates (no shared ticker).
SIMILARITY_THRESHOLD = 0.61

# texts -> one vector per text
Embedder = Callable[[Sequence[str]], Sequence[Sequence[float]]]


@dataclass(frozen=True)
class ArticleRow:
    """One news_articles row: a story as stored for one company."""

    id: int
    symbol: str
    finnhub_id: int
    url: str
    headline: str
    summary: str | None
    outlet: str
    published_at: datetime


@dataclass(frozen=True)
class Story:
    """One article, with every ticker it is stored for. article_id is the
    news_articles row shown for it (its earliest copy's first row); article_ids
    are all the rows behind it."""

    article_id: int
    finnhub_id: int
    url: str
    headline: str
    summary: str | None
    outlet: str
    published_at: datetime
    symbols: tuple[str, ...]
    article_ids: tuple[int, ...]

    @property
    def text(self) -> str:
        """What the embedder reads: the headline, then the summary."""
        summary = (self.summary or "").strip()
        return f"{self.headline.strip()}. {summary}" if summary else self.headline


@dataclass(frozen=True)
class Event:
    title: str
    title_url: str
    symbols: tuple[str, ...]
    stories: tuple[Story, ...]  # oldest first
    outlet_count: int
    first_published_at: datetime
    last_published_at: datetime

    @property
    def article_count(self) -> int:
        return len(self.stories)


def _normalize(headline: str) -> str:
    return " ".join(headline.lower().split())


def stories(rows: Iterable[ArticleRow]) -> list[Story]:
    """Rows collapsed into stories (rule step 1), oldest first."""
    by_id: dict[int, list[ArticleRow]] = {}
    for row in rows:
        by_id.setdefault(row.finnhub_id, []).append(row)
    # Earliest copy first, so a same-outlet duplicate folds into it.
    groups = sorted(
        by_id.values(),
        key=lambda g: (min(r.published_at for r in g), g[0].finnhub_id),
    )
    merged: dict[tuple[str, str], list[list[ArticleRow]]] = {}
    order: list[tuple[str, str]] = []
    for group in groups:
        first = min(group, key=lambda r: r.id)
        key = (first.outlet.strip().lower(), _normalize(first.headline))
        if key not in merged:
            merged[key] = []
            order.append(key)
        merged[key].append(group)
    out = []
    for key in order:
        copies = merged[key]
        head = min(copies[0], key=lambda r: r.id)
        every = [r for copy in copies for r in copy]
        out.append(
            Story(
                article_id=head.id,
                finnhub_id=head.finnhub_id,
                url=head.url,
                headline=head.headline,
                summary=head.summary,
                outlet=head.outlet,
                published_at=min(r.published_at for r in copies[0]),
                symbols=tuple(sorted({r.symbol for r in every})),
                article_ids=tuple(sorted(r.id for r in every)),
            )
        )
    return out


def without_roundups(items: Iterable[Story]) -> list[Story]:
    """Rule step 2."""
    return [s for s in items if len(s.symbols) <= ROUNDUP_MAX_COMPANIES]


def linkable(items: Sequence[Story]) -> np.ndarray:
    """Which pairs may link (rule step 3): they share a ticker. The diagonal is
    False."""
    tickers = sorted({t for s in items for t in s.symbols})
    index = {t: i for i, t in enumerate(tickers)}
    has = np.zeros((len(items), len(tickers)), dtype=int)
    for row, story in enumerate(items):
        for t in story.symbols:
            has[row, index[t]] = 1
    shares = (has @ has.T) > 0
    np.fill_diagonal(shares, False)
    return shares


def similarities(items: Sequence[Story], vectors: np.ndarray) -> np.ndarray:
    """Cosine similarity of every pair that may link (rule step 3), else 0. The
    diagonal is 0."""
    if len(items) != len(vectors):
        raise ValueError("one vector per story")
    if not items:
        return np.zeros((0, 0))
    v = np.asarray(vectors, dtype=float)
    norms = np.linalg.norm(v, axis=1, keepdims=True)
    v = v / np.where(norms == 0, 1.0, norms)
    return np.where(linkable(items), v @ v.T, 0.0)


def _components(sim: np.ndarray, threshold: float) -> list[list[int]]:
    """Groups of stories connected by links at or above the threshold. Average
    linkage never merges across them, so each is clustered on its own."""
    n = len(sim)
    parent = list(range(n))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    for i, j in zip(*np.nonzero(np.triu(sim >= threshold, k=1))):
        a, b = find(int(i)), find(int(j))
        if a != b:
            parent[max(a, b)] = min(a, b)
    groups: dict[int, list[int]] = {}
    for i in range(n):
        groups.setdefault(find(i), []).append(i)
    return list(groups.values())


def _cluster(
    members: list[int],
    sim: np.ndarray,
    links: np.ndarray,
    times: Sequence[datetime],
    threshold: float,
) -> list[list[int]]:
    """Average-linkage merging inside one component (rule step 4). Keeps the
    sum and number of linkable pairs between every two groups, so each merge is
    one matrix step rather than a pass over all pairs."""
    clusters = [[i] for i in members]
    total = sim[np.ix_(members, members)].astype(float)
    pairs = links[np.ix_(members, members)].astype(float)
    seconds = np.array([times[i].timestamp() for i in members])
    first, last = seconds.copy(), seconds.copy()
    alive = np.ones(len(members), dtype=bool)
    limit = LINK_WINDOW.total_seconds()
    while alive.sum() > 1:
        avg = np.divide(total, pairs, out=np.zeros_like(total), where=pairs > 0)
        span = np.maximum.outer(last, last) - np.minimum.outer(first, first)
        ok = np.triu(np.outer(alive, alive), k=1) & (span <= limit)
        ok &= (pairs > 0) & (avg >= threshold - 1e-12)
        if not ok.any():
            break
        # Highest average first; ties to the earliest-listed pair.
        flat = np.unravel_index(np.argmax(np.where(ok, avg, -np.inf)), avg.shape)
        a, b = int(flat[0]), int(flat[1])
        clusters[a] = sorted(clusters[a] + clusters[b])
        total[a, :] += total[b, :]
        total[:, a] += total[:, b]
        total[a, a] = 0.0
        pairs[a, :] += pairs[b, :]
        pairs[:, a] += pairs[:, b]
        pairs[a, a] = 0.0
        first[a], last[a] = min(first[a], first[b]), max(last[a], last[b])
        alive[b] = False
        total[b, :] = 0.0
        total[:, b] = 0.0
        pairs[b, :] = 0.0
        pairs[:, b] = 0.0
    return [clusters[i] for i in range(len(members)) if alive[i]]


def _title(members: list[int], sim: np.ndarray, items: Sequence[Story]) -> Story:
    """Rule step 5."""
    if len(members) == 1:
        return items[members[0]]
    closeness = {
        i: float(sum(sim[i, j] for j in members if j != i)) / (len(members) - 1)
        for i in members
    }  # pairs that can't link count as 0: a story naming every ticker is central
    best = min(
        members,
        key=lambda i: (-round(closeness[i], 9), items[i].published_at, i),
    )
    return items[best]


def group(
    items: Sequence[Story],
    vectors: np.ndarray,
    threshold: float = SIMILARITY_THRESHOLD,
) -> list[Event]:
    """Every group of stories (rule steps 3-5), listed or not, in rank order.
    items should already be without roundups; vectors are their embeddings."""
    sim = similarities(items, vectors)
    links = linkable(items)
    times = [s.published_at for s in items]
    events = []
    for component in _components(sim, threshold):
        for members in _cluster(sorted(component), sim, links, times, threshold):
            ordered = sorted(members, key=lambda i: (times[i], i))
            title = _title(members, sim, items)
            chosen = tuple(items[i] for i in ordered)
            events.append(
                Event(
                    title=title.headline,
                    title_url=title.url,
                    symbols=tuple(sorted({t for s in chosen for t in s.symbols})),
                    stories=chosen,
                    outlet_count=len({s.outlet.strip().lower() for s in chosen}),
                    first_published_at=chosen[0].published_at,
                    last_published_at=max(s.published_at for s in chosen),
                )
            )
    return ranked(events)


def listed(event: Event) -> bool:
    """Rule step 6: enough stories from enough outlets to be shown."""
    return event.article_count >= MIN_ARTICLES and event.outlet_count >= MIN_OUTLETS


def ranked(events: Iterable[Event]) -> list[Event]:
    """Outlets, then stories, then the latest story; the title breaks the rest
    of the ties so the order is stable."""
    return sorted(
        events,
        key=lambda e: (
            -e.outlet_count,
            -e.article_count,
            -e.last_published_at.timestamp(),
            e.title,
        ),
    )


def in_window(rows: Iterable[ArticleRow], now: datetime) -> list[ArticleRow]:
    """The rows published in the WINDOW before now."""
    start = now - WINDOW
    return [r for r in rows if start <= r.published_at <= now]


def build(
    rows: Iterable[ArticleRow],
    embed: Embedder,
    now: datetime,
    threshold: float = SIMILARITY_THRESHOLD,
) -> list[Event]:
    """The listed events for the week before now, in rank order."""
    items = without_roundups(stories(in_window(rows, now)))
    vectors = as_matrix(embed([s.text for s in items]) if items else [])
    return [e for e in group(items, vectors, threshold) if listed(e)]


def as_matrix(vectors: Sequence[Sequence[float]]) -> np.ndarray:
    """The embedder's output as one row per text (an empty one for none)."""
    return np.asarray(vectors, dtype=float) if len(vectors) else np.zeros((0, 1))
