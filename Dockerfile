FROM apache/spark:3.5.3-python3

# Official Spark image defaults to non-root user 'spark' and a Spark CLI entrypoint
USER root
ENTRYPOINT []

WORKDIR /app

COPY requirements.txt .
RUN python3 -m pip install --no-cache-dir -r requirements.txt

COPY src/ .

CMD ["python3", "main.py"]
