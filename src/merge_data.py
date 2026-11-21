from pathlib import Path
import pandas as pd


def merge_datasets(
    products_path: str = "data/processed/cleaned_products.csv",
    food_path: str = "data/processed/cleaned_food.csv",
    output_path: str = "data/processed/merged_reviews.csv",
) -> pd.DataFrame:
    base_dir = Path(__file__).resolve().parent.parent
    prod_file = base_dir / products_path
    food_file = base_dir / food_path
    out_file = base_dir / output_path

    cols = ["id", "source", "item_id", "review", "rating", "date"]

    prod_df = pd.read_csv(prod_file)[cols]
    food_df = pd.read_csv(food_file)[cols]

    merged = pd.concat([prod_df, food_df], ignore_index=True)
    merged = merged.drop_duplicates(subset=["source", "item_id", "review"]).reset_index(drop=True)

    out_file.parent.mkdir(parents=True, exist_ok=True)
    merged.to_csv(out_file, index=False, encoding="utf-8-sig")

    print(f"Merged total rows: {len(merged)}")
    print(merged["source"].value_counts().to_dict())
    print(f"Saved to: {out_file}")
    return merged


if __name__ == "__main__":
    merge_datasets()