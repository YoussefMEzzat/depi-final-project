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
