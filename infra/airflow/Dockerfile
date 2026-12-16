FROM paytanja-spark
COPY wheels /airflow-wheels
RUN pip install --no-cache-dir --no-index --find-links /airflow-wheels "apache-airflow==3.3.2" apache-airflow-providers-standard
