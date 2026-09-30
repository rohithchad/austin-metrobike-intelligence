from pathlib import Path


def test_compose_defines_persistent_dual_listener_kafka() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()

    assert "INTERNAL://kafka:29092,EXTERNAL://localhost:9092" in compose
    assert "kafka-data:/var/lib/kafka/data" in compose
    assert 'profiles: ["streaming"]' in compose
    assert "KAFKA_AUTO_CREATE_TOPICS_ENABLE" in compose


def test_compose_defines_required_topics() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()

    assert "metrobike.station-observations" in compose
    assert "metrobike.invalid-events" in compose
    assert "--if-not-exists" in compose


def test_compose_keeps_spark_processing_and_persistence_running() -> None:
    compose = (Path(__file__).parents[1] / "docker-compose.yml").read_text()
    spark_section = compose.split("\n  spark:", 1)[1].split("\n  spark-persist:", 1)[0]
    persistence_section = compose.split("\n  spark-persist:", 1)[1].split("\n  migrate:", 1)[0]

    assert "restart: unless-stopped" in spark_section
    assert "restart: unless-stopped" in persistence_section
    assert "--available-now" not in spark_section
    assert "--available-now" not in persistence_section
    assert "spark:\n        condition: service_started" in persistence_section
