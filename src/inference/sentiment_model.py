"""AI enrichment: 3-class Hugging Face sentiment model (FR-2.1 – FR-2.5).

Batch failures are isolated: if a batch raises (OOM, bad input, timeout), each record
is retried on its own so one bad review never halts the batch (FR-2.5). A record that
still fails is returned as a failure; it is NEVER given a label (DQ rule 5).
"""
import logging
from dataclasses import dataclass
from typing import Callable, Sequence

log = logging.getLogger(__name__)

LABELS = ("POSITIVE", "NEUTRAL", "NEGATIVE")
_NAMED = {
    "positive": "POSITIVE", "pos": "POSITIVE",
    "neutral": "NEUTRAL", "neu": "NEUTRAL",
    "negative": "NEGATIVE", "neg": "NEGATIVE",
}
# Generic ids used by some 3-class checkpoints (e.g. older cardiffnlp models)
_INDEXED = {"label_0": "NEGATIVE", "label_1": "NEUTRAL", "label_2": "POSITIVE"}


class UnsupportedModelError(Exception):
    pass


def normalize_label(raw: str) -> str:
    key = str(raw).strip().lower()
    if key in _NAMED:
        return _NAMED[key]
    if key in _INDEXED:
        return _INDEXED[key]
    raise ValueError(f"Unrecognized model label: {raw!r}")


@dataclass
class Prediction:
    source_review_id: str
    label: str
    score: float


@dataclass
class Failure:
    source_review_id: str
    reason: str


class SentimentModel:
    """Wraps a transformers pipeline. `classifier` can be injected (used by tests)."""

    def __init__(self, model_id: str, max_tokens: int = 512, batch_size: int = 16,
                 classifier: Callable | None = None):
        self.model_id = model_id
        self.max_tokens = max_tokens
        self.batch_size = batch_size
        self._clf = classifier

    def _load(self):
        if self._clf is not None:
            return self._clf
        import torch
        from transformers import pipeline

        device = 0 if torch.cuda.is_available() else -1
        log.info("Loading %s on %s", self.model_id, "GPU" if device == 0 else "CPU")
        clf = pipeline("sentiment-analysis", model=self.model_id, device=device,
                       truncation=True, max_length=self.max_tokens)
        labels = {normalize_label(l) for l in clf.model.config.id2label.values()}
        if labels != set(LABELS):
            raise UnsupportedModelError(
                f"{self.model_id} returns {sorted(labels)}; FR-2.1 requires "
                "POSITIVE / NEUTRAL / NEGATIVE (binary models have no Neutral class)")
        self._clf = clf
        return clf

    def _predict(self, texts: Sequence[str]) -> list[tuple[str, float]]:
        out = self._load()(list(texts), batch_size=self.batch_size)
        return [(normalize_label(p["label"]), float(p["score"])) for p in out]

    def classify(self, ids: Sequence[str], texts: Sequence[str]) -> tuple[list[Prediction], list[Failure]]:
        self._load()  # model-load errors must fail the task (visible in Airflow), not each row
        try:
            preds = self._predict(texts)
            return [Prediction(i, l, s) for i, (l, s) in zip(ids, preds)], []
        except Exception as batch_err:  # isolate the bad record(s)
            log.warning("Batch of %d failed (%s); retrying row by row", len(ids), batch_err)
        ok, failed = [], []
        for i, t in zip(ids, texts):
            try:
                (label, score), = self._predict([t])
                ok.append(Prediction(i, label, score))
            except Exception as e:
                failed.append(Failure(i, f"{type(e).__name__}: {e}"[:500]))
        return ok, failed
