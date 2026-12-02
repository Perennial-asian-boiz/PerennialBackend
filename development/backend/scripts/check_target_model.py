"""
S4-01: check the target-aware model before the scorer adopts it for shared
sentences (a sentence naming two companies, like "AMD gains share from Intel").

Runs FinBERT and the target model over the hand-labelled two-company sentences
in tests/fixtures/sentiment/shared_sentences_v1.json and prints each model's
accuracy on the per-company labels. FinBERT reads a sentence once, so it gives
both companies the same label: that is the bug this check measures against.
The target model is asked once per (sentence, company).

It passes when the target model gets at least PASS_ACCURACY of the company
labels right and beats FinBERT by at least PASS_MARGIN. On a pass, pin the
printed revision as article_scorer.TARGET_MODEL_REVISION and set
SHARED_SENTENCE_MODEL=absa. Needs the scorer extra (torch, transformers) and
access to huggingface.co. Writes nothing.

USAGE (from development/backend):
    python scripts/check_target_model.py [--model <hub name>] [--revision <40-hex sha>]
Exit code: 0 pass, 1 fail.
"""

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))  # development/backend

from src.services.credibility.article_scorer import (  # noqa: E402
    TARGET_MODEL_NAME,
    Scorer,
    TargetScorer,
    label_for,
    polarity,
)

FIXTURE = (
    Path(__file__).resolve().parents[1]
    / "tests"
    / "fixtures"
    / "sentiment"
    / "shared_sentences_v1.json"
)
PASS_ACCURACY = 0.80
PASS_MARGIN = 0.10


def load(path: Path = FIXTURE) -> list[dict[str, Any]]:
    return list(json.loads(path.read_text())["sentences"])


def _label(probabilities: Mapping[str, float]) -> str:
    return label_for(polarity(probabilities))


def evaluate(
    rows: Sequence[Mapping[str, Any]], finbert: Scorer, target: TargetScorer
) -> dict[str, Any]:
    """Each model's per-company accuracy, how often it tells apart two companies
    whose labels differ, and the pass verdict."""
    sentences = [r["sentence"] for r in rows]
    shared = dict(zip(sentences, (_label(p) for p in finbert(sentences))))
    pairs = [(r["sentence"], c) for r in rows for c in r["labels"]]
    targeted = dict(zip(pairs, (_label(p) for p in target(pairs))))
    gold = {(r["sentence"], c): l for r in rows for c, l in r["labels"].items()}
    base = sum(shared[s] == gold[(s, c)] for s, c in pairs) / len(pairs)
    new = sum(targeted[p] == gold[p] for p in pairs) / len(pairs)
    differing = [r for r in rows if len(set(r["labels"].values())) > 1]
    told_apart = sum(
        len({targeted[(r["sentence"], c)] for c in r["labels"]}) > 1 for r in differing
    )
    misses = [
        {"sentence": s, "company": c, "expected": gold[(s, c)], "got": targeted[(s, c)]}
        for s, c in pairs
        if targeted[(s, c)] != gold[(s, c)]
    ]
    return {
        "company_labels": len(pairs),
        "finbert_accuracy": round(base, 4),
        "target_accuracy": round(new, 4),
        "differing_sentences": len(differing),
        "target_told_apart": told_apart,
        "passed": new >= PASS_ACCURACY and new - base >= PASS_MARGIN,
        "target_misses": misses,
    }


def _resolve(name: str, revision: str | None) -> str:
    if revision:
        return revision
    from huggingface_hub import HfApi  # installed with transformers

    return str(HfApi().model_info(name).sha)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--model", default=TARGET_MODEL_NAME, help="target model on the Hugging Face hub"
    )
    parser.add_argument("--revision", help="target model commit; default: latest")
    args = parser.parse_args(argv)
    from src.services.credibility.article_scorer import finbert, target_model

    revision = _resolve(args.model, args.revision)
    report = evaluate(load(), finbert(), target_model(args.model, revision))
    print(json.dumps({"target_model": f"{args.model}@{revision}", **report}, indent=2))
    print("PASS" if report["passed"] else "FAIL")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
