import gzip
import json
from pathlib import Path
import urllib.request
import pandas as pd

LIMIT = 40000

# Dataset URL
url = "https://snap.stanford.edu/data/amazon/productGraph/categoryFiles/reviews_Beauty_5.json.gz"

# Resolve paths relative to project root
base_dir = Path(__file__).resolve().parent.parent
raw_dir = base_dir / "data" / "raw"
raw_dir.mkdir(parents=True, exist_ok=True)

gz_path = raw_dir / "reviews_Beauty_5.json.gz"
csv_path = raw_dir / "amazon_beauty_40k.csv"

# Download dataset
if not gz_path.exists():
    print("Downloading dataset...")
    urllib.request.urlretrieve(url, gz_path)
else:
    print("Dataset already downloaded.")

# Read up to 40,000 reviews
print("Reading reviews...")

reviews = []

with gzip.open(gz_path, "rt", encoding="utf-8") as file:
    for line in file:
        if len(reviews) >= LIMIT:
            break

        review = json.loads(line)

        reviews.append({
            "reviewerID": review.get("reviewerID"),
            "productID": review.get("asin"),
            "rating": review.get("overall"),
            "reviewTitle": review.get("summary"),
            "reviewText": review.get("reviewText"),
            "timestamp": review.get("unixReviewTime"),
        })

df = pd.DataFrame(reviews)
df.to_csv(csv_path, index=False, encoding="utf-8-sig")

print("Download and processing completed!")
print("Total reviews:", len(df))
print("Output file:", csv_path)
print(df.head())