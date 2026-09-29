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
