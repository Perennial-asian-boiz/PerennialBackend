"""S4-01 sentence embeddings for events-v1: sentence-transformers/all-MiniLM-L6-v2
at a pinned revision, run with transformers (the scorer extra) rather than the
sentence-transformers package. The model card's recipe is mean pooling over the
tokens, then L2 normalization; that is what the package does for this model,
so the vectors match it.

The model is free, runs on a CPU (about 90 MB) and needs huggingface.co only to
download the weights once. No paid API and no LLM (S4-01).
"""

from collections.abc import Sequence

from src.services.events.grouping import Embedder

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
# None until scripts/check_event_threshold.py has been run on the labelled pairs;
# paste the revision it prints here. The job refuses to run unpinned.
MODEL_REVISION: str | None = None
MAX_TOKENS = 256  # what the model was trained on; longer text is cut
BATCH_SIZE = 64


def minilm(revision: str | None = None, name: str = MODEL_NAME) -> Embedder:
    """The embedding model at its pinned revision. Raises if it isn't pinned, or
    if torch, transformers or the weights are unavailable."""
    revision = revision or MODEL_REVISION
    if not revision:
        raise RuntimeError("the embedding model has no pinned revision")
    import torch
    from transformers import AutoModel, AutoTokenizer

    tokenizer = AutoTokenizer.from_pretrained(name, revision=revision)
    model = AutoModel.from_pretrained(name, revision=revision)
    model.eval()

    def embed(texts: Sequence[str]) -> list[list[float]]:
        out: list[list[float]] = []
        for start in range(0, len(texts), BATCH_SIZE):
            chunk = list(texts[start : start + BATCH_SIZE])
            inputs = tokenizer(
                chunk,
                padding=True,
                truncation=True,
                max_length=MAX_TOKENS,
                return_tensors="pt",
            )
            with torch.no_grad():
                tokens = model(**inputs).last_hidden_state
            mask = inputs["attention_mask"].unsqueeze(-1).to(tokens.dtype)
            pooled = (tokens * mask).sum(dim=1) / mask.sum(dim=1).clamp(min=1e-9)
            out.extend(torch.nn.functional.normalize(pooled, p=2, dim=1).tolist())
        return out

    return embed
