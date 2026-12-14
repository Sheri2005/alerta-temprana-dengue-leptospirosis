FROM apache/spark:3.5.3
USER root
RUN (command -v pip3 || (apt-get update && apt-get install -y --no-install-recommends python3-pip && rm -rf /var/lib/apt/lists/*)) \
 && pip3 install --no-cache-dir --upgrade pip && pip3 install --no-cache-dir pandas numpy requests pdfplumber==0.11.4 epiweeks \
    kafka-python==2.0.2 streamlit==1.40.1 plotly==5.24.1 pyarrow==17.0.0
ENV PYSPARK_PYTHON=python3 SPARK_HOME=/opt/spark PATH=/opt/spark/bin:$PATH \
    HDFS_URL=hdfs://namenode:9000 KAFKA=kafka:9092 HOME=/root
WORKDIR /app
