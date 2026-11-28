# Manual labels (ground-truth evaluation sample)

The success criteria ask for a confusion matrix, accuracy and macro-F1 **on an agreed labeled sample**.
Star ratings are only a proxy for sentiment (a 3-star review is often a complaint), so this folder holds a
small human-labeled sample.

## Files

| File | What it is |
|---|---|
| `labeling_sample.csv` | 300 reviews to label: 150 food + 150 product, 30 per star rating (balanced so NEUTRAL has enough examples). The rating is hidden so it doesn't bias the labeler. Fixed random seed (42), so everyone gets the same sample. |
| `manual_labels.csv` | **You create this**: a copy of `labeling_sample.csv` with `manual_label` and `labeler` filled in. |

## How to label

1. Copy `labeling_sample.csv` to `manual_labels.csv` and open it in Excel / Google Sheets.
2. Split the rows between team members (e.g. 60 each); put your name in `labeler`.
3. Read **only the review text** and write one of: `POSITIVE`, `NEUTRAL`, `NEGATIVE`.
4. Save as CSV (UTF-8). Leave a row's `manual_label` empty if you are unsure; it is ignored.

## Labeling rules (agree on these as a team)

| Label | Use when |
|---|---|
| POSITIVE | Overall satisfied / recommends it, even with small complaints ("great, but shipping was slow"). |
| NEGATIVE | Overall dissatisfied: complains, regrets buying, returns it, warns others. |
| NEUTRAL | Mixed with no clear side, purely factual, or "it's OK / average". |

Judge the **whole review**, not single words. Sarcasm ("great, it broke in a day") is NEGATIVE.

## What the pipeline does with it

* `init_schema` loads `manual_labels.csv` into the `manual_labels` table (re-run safe; edits are picked up).
* `enrich_sentiment` processes labeled reviews **first**, so they get predictions in the next run.
* `evaluate_model` stores metrics with `reference = 'manual_labels'` next to the star-rating proxy,
  and the dashboard's *Model evaluation* tab shows both.
