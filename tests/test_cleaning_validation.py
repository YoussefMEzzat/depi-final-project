import pandas as pd
import pytest

from src.ingestion.csv_reader import SchemaError, check_schema, validate_chunk
from src.preprocessing.text_cleaning import clean_text, parse_review_date


def test_clean_text_keeps_negation_and_punctuation():
    assert clean_text("  I did <b>NOT</b> like it!!!  ") == "I did NOT like it!!!"
    assert clean_text("Don&#39;t buy<br />it") == "Don't buy it"
    assert clean_text("see https://x.com/a now") == "see now"


def test_parse_review_date():
    assert str(parse_review_date("2014-01-30")) == "2014-01-30"
    assert parse_review_date("unknown") is None
    assert parse_review_date("") is None


def _df(rows):
    return pd.DataFrame(rows, columns=["id", "source", "item_id", "review", "rating", "date"]).astype(str)


def test_validation_rejects_and_dedups():
    df = _df([
        ["a1", "food", "X", "good", "5", "unknown"],
        ["a1", "food", "X", "good again", "5", "unknown"],    # duplicate id
        ["", "food", "X", "no id", "4", "unknown"],            # missing id
        ["a2", "food", "X", "   ", "4", "unknown"],            # empty text
        ["a3", "shop", "X", "text", "4", "unknown"],           # bad source
        ["a4", "product", "X", "text", "9", "2014-01-01"],     # rating out of range
        ["a5", "Product", "Y", "ok", "3.0", "2014-01-01"],     # valid, normalized
    ])
    seen = set()
    res = validate_chunk(df, seen)
    assert list(res.valid["id"]) == ["a1", "a5"]
    assert res.valid.loc[res.valid.id == "a5", "source"].item() == "product"
    assert res.duplicates_in_file == 1
    assert [r[1] for r in res.rejected] == [
        "missing source_review_id", "empty review text", "unknown source 'shop'", "rating out of range: 9"]
    # duplicates are detected across chunks too
    assert validate_chunk(_df([["a5", "food", "Z", "x", "1", ""]]), seen).duplicates_in_file == 1


def test_schema_check():
    with pytest.raises(SchemaError):
        check_schema(["id", "review"])
