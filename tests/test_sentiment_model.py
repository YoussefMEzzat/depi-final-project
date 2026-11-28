import pytest

from src.inference.sentiment_model import SentimentModel, normalize_label
from tests.conftest import fake_classifier


def test_normalize_label():
    assert normalize_label("positive") == "POSITIVE"
    assert normalize_label("LABEL_1") == "NEUTRAL"
    with pytest.raises(ValueError):
        normalize_label("5 stars")


def test_bad_record_is_isolated_not_labelled():
    m = SentimentModel("fake", classifier=fake_classifier)
    ok, failed = m.classify(["1", "2", "3"], ["great!", "BOOM", "awful"])
    assert [(p.source_review_id, p.label) for p in ok] == [("1", "POSITIVE"), ("3", "NEGATIVE")]
    assert [f.source_review_id for f in failed] == ["2"]
    assert "out of memory" in failed[0].reason


def test_binary_model_is_rejected(monkeypatch):
    """FR-2.1: a model without a NEUTRAL class must not be used."""
    import sys
    import types

    from src.inference.sentiment_model import UnsupportedModelError

    class FakePipe:
        class model:
            class config:
                id2label = {0: "NEGATIVE", 1: "POSITIVE"}

    monkeypatch.setitem(sys.modules, "torch", types.SimpleNamespace(
        cuda=types.SimpleNamespace(is_available=lambda: False)))
    monkeypatch.setitem(sys.modules, "transformers", types.SimpleNamespace(pipeline=lambda *a, **k: FakePipe()))
    with pytest.raises(UnsupportedModelError):
        SentimentModel("distilbert-sst2").classify(["1"], ["fine"])


def test_compute_metrics():
    from src.pipeline import compute_metrics
    m = compute_metrics({("POSITIVE", "POSITIVE"): 8, ("POSITIVE", "NEUTRAL"): 2,
                         ("NEGATIVE", "NEGATIVE"): 5, ("NEUTRAL", "NEGATIVE"): 5})
    assert m["n_reviews"] == 20 and m["accuracy"] == 0.65
    assert m["per_class"]["NEUTRAL"] == {"precision": 0.0, "recall": 0.0, "f1": 0.0, "support": 5}
    assert m["per_class"]["NEGATIVE"]["precision"] == 0.5
