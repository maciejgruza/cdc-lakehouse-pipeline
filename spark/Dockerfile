FROM spark:3.5.1-python3

# The JARs are part of the image, so starting the job does not depend on Maven
# Central the way "spark-submit --packages" does.
COPY jars.txt /tmp/jars.txt
RUN set -e; cd "${SPARK_HOME}/jars"; \
    grep -v '^#' /tmp/jars.txt | while read -r sha path; do \
      file=$(basename "$path"); \
      curl -fsSL --retry 5 -o "$file" "https://repo1.maven.org/maven2/$path"; \
      echo "$sha  $file" | sha256sum -c -; \
    done

# Python API for Delta tables. --no-deps: PySpark is already in the image.
USER root
RUN pip3 install --no-cache-dir --no-deps delta-spark==3.2.0
USER spark

COPY spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf
WORKDIR /app
COPY *.py ./

ENV PATH="${SPARK_HOME}/bin:${PATH}" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
CMD ["spark-submit", "stream_to_delta.py"]
