FROM apache/spark:python3

USER root

WORKDIR /app

COPY . /app

RUN pip install pandas

CMD ["spark-submit", "jobs/ingestion.py"]