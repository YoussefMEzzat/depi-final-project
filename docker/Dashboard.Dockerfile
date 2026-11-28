FROM python:3.12-slim
RUN pip install --no-cache-dir "streamlit>=1.35" altair pandas psycopg2-binary python-dotenv
WORKDIR /app
