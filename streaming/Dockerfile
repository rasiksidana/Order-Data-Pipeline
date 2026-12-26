FROM apache/spark:4.3.0-python3
USER root
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
# Fetched while building, so starting the job needs no internet.
COPY fetch_jars.py /tmp/fetch_jars.py
RUN python3 /tmp/fetch_jars.py /opt/spark/jars
RUN mkdir /checkpoints && chown spark /checkpoints
USER spark
WORKDIR /app
COPY *.py ./
ENV PYTHONUNBUFFERED=1
CMD ["/opt/spark/bin/spark-submit", "--master", "local[2]", "--driver-memory", "1g", \
     "--conf", "spark.sql.shuffle.partitions=4", "--conf", "spark.ui.showConsoleProgress=false", "stream_orders.py"]
