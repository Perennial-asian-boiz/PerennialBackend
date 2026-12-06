"""
S4-01: pick the similarity threshold for the events-v1 grouping rule.

Embeds both sides of the hand-labelled article pairs in
tests/fixtures/events/same_story_pairs_v1.json with the embedding model
(src/services/events/embedder.py), then tries every threshold from 0.30 to 0.90
in steps of 0.01. Two articles count as the same story when their cosine
similarity is at least the threshold. The best threshold is the one that gets
the most pairs right; among equally good ones, the highest (fewer wrong merges).

It passes when the best threshold gets at least PASS_ACCURACY of the pairs right.
On a pass, set grouping.SIMILARITY_THRESHOLD to the printed threshold and
embedder.MODEL_REVISION to the printed revision. Needs the scorer extra (torch,
transformers) and access to huggingface.co. Writes nothing.

USAGE (from development/backend):
    python scripts/check_event_threshold.py [--revision <40-hex sha>]
Exit code: 0 pass, 1 fail.
"""

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # development/backend

from src.services.events.embedder import MODEL_NAME  # noqa: E402
from src.services.events.grouping import (  # noqa: E402
    SIMILARITY_THRESHOLD,
    Embedder,
)

FIXTURE = (
    Path(__file__).resolve().parents[1]
    / "tests"
    / "fixtures"
    / "events"
    / "same_story_pairs_v1.json"
)
PASS_ACCURACY = 0.85
THRESHOLDS = [round(0.30 + i / 100, 2) for i in range(61)]


def load(path: Path = FIXTURE) -> list[dict[str, Any]]:
    return list(json.loads(path.read_text())["pairs"])


def cosines(rows: Sequence[Mapping[str, Any]], embed: Embedder) -> list[float]:
    """Cosine similarity of each pair's two texts."""
    a = np.asarray(embed([r["a"] for r in rows]), dtype=float)
    b = np.asarray(embed([r["b"] for r in rows]), dtype=float)
    a /= np.linalg.norm(a, axis=1, keepdims=True)
    b /= np.linalg.norm(b, axis=1, keepdims=True)
    return [round(float(x), 4) for x in (a * b).sum(axis=1)]


def accuracy(
    rows: Sequence[Mapping[str, Any]], sims: Sequence[float], t: float
) -> float:
    return sum((s >= t) == bool(r["same"]) for r, s in zip(rows, sims)) / len(rows)


def evaluate(rows: Sequence[Mapping[str, Any]], embed: Embedder) -> dict[str, Any]:
    """The best threshold, its accuracy, the current threshold's accuracy, the
    pairs the best threshold gets wrong, and the pass verdict."""
    sims = cosines(rows, embed)
    scored = [(accuracy(rows, sims, t), t) for t in THRESHOLDS]
    best_acc, best_t = max(scored)  # ties go to the higher threshold
    same = [s for r, s in zip(rows, sims) if r["same"]]
    different = [s for r, s in zip(rows, sims) if not r["same"]]
    misses = [
        {"same": r["same"], "cosine": s, "a": r["a"][:80], "b": r["b"][:80]}
        for r, s in zip(rows, sims)
        if (s >= best_t) != bool(r["same"])
    ]
    return {
        "pairs": len(rows),
        "best_threshold": best_t,
        "best_accuracy": round(best_acc, 4),
        "current_threshold": SIMILARITY_THRESHOLD,
        "current_accuracy": round(accuracy(rows, sims, SIMILARITY_THRESHOLD), 4),
        "same_story_cosine_min_median": [min(same), float(np.median(same))]
        if same
        else None,
        "different_story_cosine_median_max": [
            float(np.median(different)),
            max(different),
        ]
        if different
        else None,
        "passed": best_acc >= PASS_ACCURACY,
        "misses_at_best": misses,
    }


def _resolve(name: str, revision: str | None) -> str:
    if revision:
        return revision
    from huggingface_hub import HfApi  # installed with transformers

    return str(HfApi().model_info(name).sha)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--revision", help="model commit; default: latest")
    args = parser.parse_args(argv)
    from src.services.events.embedder import minilm

    revision = _resolve(MODEL_NAME, args.revision)
    report = evaluate(load(), minilm(revision))
    print(json.dumps({"model": f"{MODEL_NAME}@{revision}", **report}, indent=2))
    print("PASS" if report["passed"] else "FAIL")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
