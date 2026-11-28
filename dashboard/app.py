"""AI FOR FEEDBACK – analytics dashboard (FR-3.3). Reads the dw star-schema views.

    streamlit run dashboard/app.py          # or: docker compose up  -> http://localhost:8501
"""
import sys
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.storage.db import get_connection  # noqa: E402

st.set_page_config(page_title="AI FOR FEEDBACK", layout="wide")

# Diverging encoding for polarity: red <-> gray midpoint <-> blue (fixed, never cycled)
SENTIMENTS = ["NEGATIVE", "NEUTRAL", "POSITIVE"]
COLORS = ["#ec4647", "#8c8c8c", "#257de0"]
SENT_SCALE = alt.Scale(domain=SENTIMENTS, range=COLORS)


@st.cache_data(ttl=60)
def q(sql: str, params=None) -> pd.DataFrame:
    conn = get_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            cols = [c.name for c in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=cols)
    finally:
        conn.close()
    # NUMERIC columns arrive as Decimal; charts need floats
    for c in df.columns:
        if df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].astype(float)
    return df


def table_view(df: pd.DataFrame, label="Show data table"):
    with st.expander(label):
        st.dataframe(df, use_container_width=True, hide_index=True)


st.title("AI FOR FEEDBACK — Customer Sentiment Dashboard")

try:
    facts = q("SELECT COUNT(*) AS n FROM dw.fact_review_sentiment")
except Exception as e:  # DB down or schema not created yet
    st.error(f"Cannot read the warehouse yet. Run the Airflow DAG first.\n\n{e}")
    st.stop()
if facts.n[0] == 0:
    st.info("The warehouse is empty. Trigger the `ai_for_feedback_etl` DAG in Airflow (http://localhost:8080).")
    st.stop()

# ---- Filters (one row) -------------------------------------------------------
c1, c2 = st.columns([1, 3])
category = c1.selectbox("Category", ["All", "product", "food"])
cat_sql, cat_params = ("", None) if category == "All" else ("WHERE category = %s", (category,))

tab_overview, tab_products, tab_model, tab_ops = st.tabs(
    ["Overview", "Products", "Model evaluation", "Pipeline health"])

# ---- Overview ------------------------------------------------------------------
with tab_overview:
    dist = q(f"""SELECT sentiment, COUNT(*) AS reviews FROM dw.v_review_sentiment {cat_sql}
                 GROUP BY sentiment""", cat_params)
    total = int(dist.reviews.sum())
    share = {s: (dist.loc[dist.sentiment == s, "reviews"].sum() / total if total else 0) for s in SENTIMENTS}
    k = st.columns(5)
    k[0].metric("Reviews analysed", f"{total:,}")
    k[1].metric("Positive", f"{share['POSITIVE']:.1%}")
    k[2].metric("Neutral", f"{share['NEUTRAL']:.1%}")
    k[3].metric("Negative", f"{share['NEGATIVE']:.1%}")
    k[4].metric("Net sentiment", f"{share['POSITIVE'] - share['NEGATIVE']:+.2f}",
                help="share positive − share negative (−1 … +1)")

    left, right = st.columns(2)
    with left:
        st.subheader("Sentiment by category")
        bycat = q("SELECT category, sentiment, review_count, pct FROM dw.v_category_sentiment")
        if category != "All":
            bycat = bycat[bycat.category == category]
        chart = alt.Chart(bycat).mark_bar(stroke="white", strokeWidth=2).encode(
            y=alt.Y("category:N", title=None),
            x=alt.X("pct:Q", title="% of reviews", stack="zero", scale=alt.Scale(domain=[0, 100])),
            color=alt.Color("sentiment:N", scale=SENT_SCALE, sort=SENTIMENTS, legend=alt.Legend(orient="top", title=None)),
            order=alt.Order("sentiment_order:Q"),
            tooltip=["category", "sentiment", alt.Tooltip("review_count:Q", format=","), alt.Tooltip("pct:Q", title="%")],
        ).transform_calculate(
            sentiment_order="indexof(['NEGATIVE','NEUTRAL','POSITIVE'], datum.sentiment)")
        st.altair_chart(chart.properties(height=alt.Step(48)), use_container_width=True)
        table_view(bycat)

    with right:
        st.subheader("Average model score by sentiment")
        sc = q(f"""SELECT sentiment, ROUND(AVG(sentiment_score)::numeric, 3) AS avg_score
                   FROM dw.v_review_sentiment {cat_sql} GROUP BY sentiment""", cat_params)
        st.altair_chart(alt.Chart(sc).mark_bar(cornerRadiusEnd=4, size=28).encode(
            x=alt.X("sentiment:N", sort=SENTIMENTS, title=None, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("avg_score:Q", title="avg score", scale=alt.Scale(domain=[0, 1])),
            color=alt.Color("sentiment:N", scale=SENT_SCALE, legend=None),
            tooltip=["sentiment", "avg_score"]).properties(height=180), use_container_width=True)
        st.caption("Scores are the model's raw output, not calibrated probabilities (NFR-08).")

    st.subheader("Monthly sentiment trend")
    monthly = q(f"""SELECT year_month, sentiment, SUM(review_count) AS reviews
                    FROM dw.v_sentiment_by_month
                    WHERE year_month <> 'Unknown' {'AND category = %s' if category != 'All' else ''}
                    GROUP BY year_month, sentiment ORDER BY year_month""", cat_params)
    if monthly.empty:
        st.info("No dated reviews for this selection (food reviews have no date in the source).")
    else:
        monthly["month"] = pd.to_datetime(monthly.year_month + "-01")
        month_total = monthly.groupby("month").reviews.transform("sum")
        monthly = monthly[month_total >= 50]  # months with very few reviews make % meaningless
        monthly["pct"] = 100 * monthly.reviews / monthly.groupby("month").reviews.transform("sum")
        hover = alt.selection_point(fields=["month"], nearest=True, on="pointerover", empty=False)
        base = alt.Chart(monthly).encode(x=alt.X("month:T", title=None))
        lines = base.mark_line(strokeWidth=2).encode(
            y=alt.Y("pct:Q", title="% of month's reviews"),
            color=alt.Color("sentiment:N", scale=SENT_SCALE, sort=SENTIMENTS, legend=alt.Legend(orient="top", title=None)))
        rule = base.mark_rule(color="#666666").encode(
            opacity=alt.condition(hover, alt.value(0.6), alt.value(0)),
            tooltip=[alt.Tooltip("month:T", format="%b %Y")] + [
                alt.Tooltip(f"{s}:Q", format=".1f", title=f"% {s.lower()}") for s in SENTIMENTS]
        ).transform_pivot("sentiment", value="pct", groupby=["month"]).add_params(hover)
        st.altair_chart((lines + rule).properties(height=280), use_container_width=True)
        st.caption("Months with fewer than 50 reviews are hidden.")
        table_view(monthly[["year_month", "sentiment", "reviews", "pct"]])

# ---- Products ------------------------------------------------------------------
with tab_products:
    min_reviews = st.slider("Minimum reviews per product", 5, 200, 30)
    prod = q(f"""SELECT product_id, category, total_reviews, positive, neutral, negative,
                        pct_negative, net_sentiment, avg_rating
                 FROM dw.v_product_sentiment {cat_sql}""", cat_params)
    prod = prod[prod.total_reviews >= min_reviews]
    a, b = st.columns(2)
    a.subheader("Most negative products")
    a.dataframe(prod.sort_values("pct_negative", ascending=False).head(15), hide_index=True, use_container_width=True)
    b.subheader("Most positive products")
    b.dataframe(prod.sort_values("net_sentiment", ascending=False).head(15), hide_index=True, use_container_width=True)
    st.subheader("Net sentiment vs. average star rating")
    st.altair_chart(alt.Chart(prod).mark_circle(size=70, opacity=0.6, stroke="white", strokeWidth=2).encode(
        x=alt.X("avg_rating:Q", title="avg star rating", scale=alt.Scale(domain=[1, 5])),
        y=alt.Y("net_sentiment:Q", title="net sentiment (−1 … +1)", scale=alt.Scale(domain=[-1, 1])),
        color=alt.value("#257de0"),
        tooltip=["product_id", "category", "total_reviews", "avg_rating", "net_sentiment", "pct_negative"],
    ).properties(height=320), use_container_width=True)

# ---- Model evaluation ------------------------------------------------------------
def render_model_tab():
    REF_TITLES = {"manual_labels": "Human-labeled sample (ground truth)",
                  "rating_band_proxy": "Star-rating band (proxy, not ground truth – NFR-08)"}
    ev = q("""SELECT DISTINCT ON (model_id, reference) model_id, reference, n_reviews, accuracy,
                     macro_f1, per_class, evaluated_at
              FROM dw.model_evaluation ORDER BY model_id, reference, evaluated_at DESC""")
    if ev.empty:
        st.info("No evaluation yet — it runs as the `evaluate_model` task of the DAG.")
        return
    refs = [r for r in REF_TITLES if r in set(ev.reference)]
    if "manual_labels" not in refs:
        st.info("Only the star-rating proxy is available. Label `data/labels/labeling_sample.csv` "
                "(see data/labels/README.md) to get a ground-truth evaluation.")
    reference = st.radio("Reference", refs, format_func=REF_TITLES.get, horizontal=True)
    if reference == "rating_band_proxy":
        st.warning("Reference = star-rating band (1–2 negative, 3 neutral, 4–5 positive). "
                   "A 3-star review is often a complaint, so NEUTRAL scores here understate the model.")
    for _, r in ev[ev.reference == reference].iterrows():
        st.subheader(r.model_id)
        m = st.columns(3)
        m[0].metric("Reviews evaluated", f"{r.n_reviews:,}")
        m[1].metric("Accuracy", f"{float(r.accuracy):.3f}")
        m[2].metric("Macro-F1", f"{float(r.macro_f1):.3f}")
        pc = pd.DataFrame(r.per_class).T.reset_index(names="class")[["class", "precision", "recall", "f1", "support"]]
        st.dataframe(pc, hide_index=True)
    view = "dw.v_model_vs_manual" if reference == "manual_labels" else "dw.v_model_vs_rating"
    actual_col = "actual" if reference == "manual_labels" else "rating_band"
    cm = q(f"SELECT model_id, {actual_col} AS actual, predicted, review_count FROM {view}")
    if not cm.empty:
        st.subheader("Confusion matrix (rows = reference, columns = predicted)")
        cm["pct_of_actual"] = 100 * cm.review_count / cm.groupby(["model_id", "actual"]).review_count.transform("sum")
        heat = alt.Chart(cm).encode(
            x=alt.X("predicted:N", sort=SENTIMENTS, axis=alt.Axis(labelAngle=0)),
            y=alt.Y("actual:N", sort=SENTIMENTS))
        st.altair_chart((heat.mark_rect(stroke="white", strokeWidth=2).encode(
            color=alt.Color("pct_of_actual:Q", scale=alt.Scale(scheme="blues", domain=[0, 100]), title="% of row"),
            tooltip=["actual", "predicted", alt.Tooltip("review_count:Q", format=","),
                     alt.Tooltip("pct_of_actual:Q", format=".1f")])
            + heat.mark_text(fontSize=13).encode(
                text=alt.Text("review_count:Q", format=","),
                color=alt.condition("datum.pct_of_actual > 55", alt.value("white"), alt.value("#191919")))
        ).properties(height=260, width=420))


with tab_model:
    render_model_tab()

# ---- Pipeline health -------------------------------------------------------------
with tab_ops:
    rec = q("SELECT * FROM v_source_reconciliation")
    r = rec.iloc[0]
    m = st.columns(4)
    m[0].metric("Raw rows", f"{r.raw_rows:,}")
    m[1].metric("Enriched", f"{r.enriched:,}")
    m[2].metric("Pending", f"{r.pending:,}")
    m[3].metric("Failed (after retries)", f"{r.failed:,}")
    ok = r.raw_rows == r.enriched + r.failed + r.pending
    st.markdown(("✅ **Reconciled:** raw = enriched + failed + pending" if ok
                 else "⚠️ **Not reconciled:** raw ≠ enriched + failed + pending"))
    runs = q("SELECT * FROM dw.v_pipeline_runs")
    speed = runs.dropna(subset=["rows_per_sec"])
    if not speed.empty:
        s1, s2 = st.columns(2)
        s1.metric("Inference speed (latest run)", f"{speed.rows_per_sec.iloc[0]:.1f} reviews/s",
                  help="Performance baseline (NFR-03), measured on this machine")
        s2.metric("Estimated time for all pending",
                  f"{r.pending / speed.rows_per_sec.iloc[0] / 60:.0f} min" if speed.rows_per_sec.iloc[0] else "–")
    st.subheader("Pipeline runs")
    st.dataframe(runs, hide_index=True, use_container_width=True)
    st.subheader("Latest processing errors")
    st.dataframe(q("""SELECT created_at, run_id, stage, source_review_id, attempt, reason
                      FROM processing_errors ORDER BY created_at DESC LIMIT 200"""),
                 hide_index=True, use_container_width=True)
