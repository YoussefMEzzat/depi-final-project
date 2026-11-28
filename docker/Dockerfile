# Airflow + project dependencies (CPU-only PyTorch keeps the image ~2 GB smaller)
FROM apache/airflow:3.1.8-python3.12

# Model cache dir must belong to the airflow user, otherwise the named volume mounted
# here is root-owned and Hugging Face cannot create its download lock files.
USER root
RUN mkdir -p /opt/airflow/hf-cache && chown -R airflow:0 /opt/airflow/hf-cache

USER airflow
RUN pip install --no-cache-dir torch --index-url https://download.pytorch.org/whl/cpu \
 && pip install --no-cache-dir "transformers>=4.40,<5" python-dotenv pandas psycopg2-binary
