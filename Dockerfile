FROM apache/spark:3.5.3-python3

# Official Spark image defaults to non-root user 'spark' and a Spark CLI entrypoint
USER root
ENTRYPOINT []

WORKDIR /app
ADD https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar /opt/spark/jars/


COPY requirements.txt .
RUN python3 -m pip install --no-cache-dir -r requirements.txt

COPY src/ .

CMD ["/opt/spark/bin/spark-submit", "main.py"]
