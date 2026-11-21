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


def clean_products(
    input_path: str = "data/raw/amazon_beauty_40k.csv",
    output_path: str = "data/processed/cleaned_products.csv",
) -> pd.DataFrame:
    base_dir = Path(__file__).resolve().parent.parent
    in_file = base_dir / input_path
    out_file = base_dir / output_path

    df = pd.read_csv(in_file)
    initial_rows = len(df)

    title = df.get("reviewTitle", pd.Series("", index=df.index)).fillna("").astype(str).apply(normalize_text)
    body = df.get("reviewText", pd.Series("", index=df.index)).fillna("").astype(str).apply(normalize_text)

    # دمج العنوان مع النص لو العنوان موجود ومش مكرر في بداية النص
    combined = []
    for t, b in zip(title, body):
        if t and b:
            if b.lower().startswith(t.lower()):
                combined.append(b)
            else:
                combined.append(f"{t}. {b}")
        else:
            combined.append(b or t)

    df["item_id"] = df["productID"].fillna("").astype(str).str.strip()
    df["review"] = combined
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")

    ts = pd.to_numeric(df.get("timestamp"), errors="coerce")
    df["date"] = pd.to_datetime(ts, unit="s", errors="coerce").dt.strftime("%Y-%m-%d").fillna("unknown")

    df = df[
        (df["item_id"].str.len() > 0)
        & (df["review"].str.len() > 0)
        & (df["rating"].between(1, 5, inclusive="both"))
    ].copy()

    df = df.drop_duplicates(subset=["item_id", "review"]).reset_index(drop=True)

    df["id"] = [f"prod_{i}" for i in range(len(df))]
    df["source"] = "product"
    df["rating"] = df["rating"].astype(int)

    result = df[["id", "source", "item_id", "review", "rating", "date"]]

    out_file.parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(out_file, index=False, encoding="utf-8-sig")

    print(f"Products -> Initial: {initial_rows}, Cleaned: {len(result)}")
    print(f"Saved to: {out_file}")
    return result


if __name__ == "__main__":
    clean_products()