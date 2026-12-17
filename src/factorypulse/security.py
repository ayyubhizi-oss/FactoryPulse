"""Build Databricks Kafka client options without logging credential values."""


def kafka_options(
    protocol="SASL_SSL", mechanism="SCRAM-SHA-512", scope="", get_secret=None, *, private_ca=False
):
    if protocol == "PLAINTEXT":
        if scope or private_ca:
            raise ValueError("TLS credentials and certificates cannot be used with plaintext")
        return {"kafka.security.protocol": protocol}
    if protocol != "SASL_SSL" or mechanism not in ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"):
        raise ValueError("Unsupported Kafka security settings")
    if not scope.strip() or get_secret is None:
        raise ValueError("A Databricks secret scope is required")

    def quote(key):
        value = get_secret(scope, key)
        if not value or any(ord(c) < 32 for c in value):
            raise ValueError("Empty or invalid Kafka credential")
        return value.replace("\\", "\\\\").replace('"', '\\"')

    module = "plain.PlainLoginModule" if mechanism == "PLAIN" else "scram.ScramLoginModule"
    options = {
        "kafka.security.protocol": protocol,
        "kafka.ssl.endpoint.identification.algorithm": "https",
        "kafka.sasl.mechanism": mechanism,
        "kafka.sasl.jaas.config": (
            f"kafkashaded.org.apache.kafka.common.security.{module} required "
            f'username="{quote("kafka-username")}" password="{quote("kafka-password")}";'
        ),
    }
    if private_ca:
        ca = get_secret(scope, "kafka-ca")
        if "-----BEGIN CERTIFICATE-----" not in ca or "-----END CERTIFICATE-----" not in ca:
            raise ValueError("Invalid Kafka CA certificate")
        options["kafka.ssl.truststore.type"] = "PEM"
        options["kafka.ssl.truststore.certificates"] = ca
    return options
