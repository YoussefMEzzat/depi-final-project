"""Transform: text normalization (DQ rule 2).

The original text is never modified; this produces the separate `cleaned_text` field.
Negations ("not", "don't") and punctuation ("!!!", "?") carry sentiment, so they are kept.
"""
import html
import re
import unicodedata
from datetime import date

_TAGS = re.compile(r"<[^>]+>")
_URLS = re.compile(r"https?://\S+|www\.\S+")
_SPACES = re.compile(r"\s+")


def clean_text(text: str) -> str:
    text = html.unescape(str(text))
    text = unicodedata.normalize("NFKC", text)
    text = _TAGS.sub(" ", text)          # e.g. <br /> left in scraped reviews
    text = _URLS.sub(" ", text)
    text = _SPACES.sub(" ", text)
    return text.strip()


def parse_review_date(raw: str | None) -> date | None:
    """Returns a date for 'YYYY-MM-DD'; None for 'unknown' / empty / malformed values."""
    if not raw:
        return None
    try:
        return date.fromisoformat(str(raw).strip()[:10])
    except ValueError:
        return None
