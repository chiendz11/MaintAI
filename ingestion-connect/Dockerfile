FROM docker.io/redpandadata/connect:4.50.0@sha256:f24cb03f4ec874387681754d572456b024c11a94da06b61a9b4b03bd763d220f

COPY --chown=10001:10001 ingestion-connect/connect.yaml /etc/connect/connect.yaml
COPY --chown=10001:10001 contracts/v1.3/schemas/features.schema.json /etc/connect/schemas/features.schema.json
COPY --chown=10001:10001 contracts/kafka/events/sensor-rejected.schema.json /etc/connect/schemas/sensor-rejected.schema.json

USER 10001:10001
EXPOSE 4195
CMD ["run", "/etc/connect/connect.yaml"]
