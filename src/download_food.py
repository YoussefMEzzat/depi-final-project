import re
from pathlib import Path
import pandas as pd
from datasets import load_dataset


FOOD_KEYWORDS = [
    r"\bfood\b",
    r"\brestaurant\b",
    r"\bpizza\b",
    r"\bburger\b",
    r"\bsushi\b",
    r"\bcoffee\b",
    r"\bcafe\b",
    r"\bbreakfast\b",
    r"\blunch\b",
    r"\bdinner\b",
    r"\bmenu\b",
    r"\bwaiter\b",
    r"\bserver\b",
    r"\btaste\b",
    r"\btastes\b",
    r"\bdelicious\b",
    r"\bmeal\b",
]
FOOD_PATTERN = re.compile("|".join(FOOD_KEYWORDS), flags=re.IGNORECASE)


def download_food_reviews(
    output_path: str = "data/raw/food_reviews.csv",
    per_rating_limit: int = 10000,  # 10,000 لكل تقييم (1..5) = 50,000 صف
    seed: int = 42,
) -> pd.DataFrame:
    base_dir = Path(__file__).resolve().parent.parent
    out_file = base_dir / output_path

    ds = load_dataset("Yelp/yelp_review_full", split="train", streaming=True)
    shuffled = ds.shuffle(seed=seed, buffer_size=100_000)

    rows = []
    counts = {r: 0 for r in range(1, 6)}
    target_total = per_rating_limit * 5

    for idx, item in enumerate(shuffled):
        if len(rows) >= target_total:
            break

        text = item.get("text") or ""
        label = item.get("label")
        if label is None:
            continue

        rating = int(label) + 1
        if rating not in counts or counts[rating] >= per_rating_limit:
            continue

        if FOOD_PATTERN.search(text):
            rows.append(
                {
                    "review_id": f"food_raw_{idx}",
                    "item_id": f"food_item_{counts[rating]}_{rating}",
                    "review": text,
                    "rating": rating,
                }
            )
            counts[rating] += 1

            if len(rows) % 5000 == 0:
                print(f"Collected {len(rows)}/{target_total} rows...")

    df = pd.DataFrame(rows)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_file, index=False, encoding="utf-8-sig")

    print(f"Saved {len(df)} balanced food reviews to: {out_file}")
    print("Rating counts:", df["rating"].value_counts().sort_index().to_dict())
    return df


if __name__ == "__main__":
    download_food_reviews()