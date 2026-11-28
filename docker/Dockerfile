# Airflow + project dependencies (CPU-only PyTorch keeps the image ~2 GB smaller)
FROM apache/airflow:3.1.8-python3.12

USER airflow
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
 && pip install --no-cache-dir "transformers>=4.40,<5" python-dotenv pandas psycopg2-binary
