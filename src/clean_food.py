import html
import re
from pathlib import Path
import pandas as pd


def normalize_text(text: str) -> str:
    if not isinstance(text, str):
        return ""
    text = re.sub(r"<br\s*/?>", " ", text, flags=re.IGNORECASE)
    text = html.unescape(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text


def clean_food(
    input_path: str = "data/raw/food_reviews.csv",
    output_path: str = "data/processed/cleaned_food.csv",
) -> pd.DataFrame:
    base_dir = Path(__file__).resolve().parent.parent
    in_file = base_dir / input_path
    out_file = base_dir / output_path

    df = pd.read_csv(in_file)
    initial_rows = len(df)

    df["item_id"] = df["item_id"].fillna("").astype(str).str.strip()
    df["review"] = df["review"].fillna("").astype(str).apply(normalize_text)
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")

    df = df[
        (df["item_id"].str.len() > 0)
        & (df["review"].str.len() > 0)
        & (df["rating"].between(1, 5, inclusive="both"))
    ].copy()

    df = df.drop_duplicates(subset=["item_id", "review"]).reset_index(drop=True)

    df["id"] = [f"food_{i}" for i in range(len(df))]
    df["source"] = "food"
    df["rating"] = df["rating"].astype(int)
    df["date"] = "unknown"

    result = df[["id", "source", "item_id", "review", "rating", "date"]]

    out_file.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(out_file, index=False, encoding="utf-8-sig")

    print(f"Food -> Initial: {initial_rows}, Cleaned: {len(result)}")
    print(f"Saved to: {out_file}")
    return result


if __name__ == "__main__":
    clean_food()