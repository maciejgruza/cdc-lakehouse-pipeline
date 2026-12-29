FROM quay.io/debezium/connect:2.7.3.Final

# Debezium images ship without the Confluent AVRO converter (removed in 2.0).
ARG AVRO_CONVERTER_VERSION=7.7.0
ARG AVRO_CONVERTER_SHA256=a17b511ebc0f50bf77be1d4f70e80b35b4f1a8b5281ff4cea88636cd9e1cda65

RUN set -e; \
    name="confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}"; \
    curl -fsSL --retry 5 -o /tmp/avro.zip \
      "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/${name}.zip"; \
    echo "${AVRO_CONVERTER_SHA256}  /tmp/avro.zip" | sha256sum -c -; \
    python3 -m zipfile -e /tmp/avro.zip "${KAFKA_CONNECT_PLUGINS_DIR}"; \
    rm /tmp/avro.zip
