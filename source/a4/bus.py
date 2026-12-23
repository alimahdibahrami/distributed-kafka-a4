import os

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType

from a4.model import canonical, key

TOPIC = os.getenv("A4_TOPIC", "financial.transactions.v1")
BOOTSTRAP = os.getenv("A4_BOOTSTRAP", "localhost:9092")
SERVICES = ("analytics", "fraud")


def group(service):
    return f"{os.getenv('A4_GROUP_PREFIX', 'a4')}-{service}"


def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def init_topic():
    client = admin()
    partitions = int(os.getenv("A4_PARTITIONS", "3"))
    replicas = int(os.getenv("A4_RF", "1"))
    minimum = int(os.getenv("A4_MIN_ISR", "1"))
    if partitions < 3 or not 1 <= minimum <= replicas:
        raise ValueError("require >=3 partitions and 1 <= min ISR <= replication factor")
    metadata = client.list_topics(timeout=10)
    if TOPIC not in metadata.topics:
        client.create_topics(
            [NewTopic(TOPIC, partitions, replicas, config={
                "min.insync.replicas": str(minimum), "cleanup.policy": "delete",
                "retention.ms": "604800000",
            })], operation_timeout=10, request_timeout=15
        )[TOPIC].result()
    topic = client.list_topics(TOPIC, timeout=10).topics[TOPIC]
    if topic.error or len(topic.partitions) != partitions or any(
        len(p.replicas) != replicas for p in topic.partitions.values()
    ):
        raise RuntimeError("topic topology mismatch")
    resource = ConfigResource(ResourceType.TOPIC, TOPIC)
    config = client.describe_configs([resource], request_timeout=10)[resource].result()
    for name, expected in {"min.insync.replicas": str(minimum), "cleanup.policy": "delete",
                           "retention.ms": "604800000"}.items():
        if config[name].value != expected:
            raise RuntimeError(f"topic {name} does not match the durability profile")
    return topic


class PublishUnknown(RuntimeError):
    pass


class Publisher:
    def __init__(self):
        self.client = Producer({
            "bootstrap.servers": BOOTSTRAP, "client.id": "a4-producer", "acks": "all",
            "enable.idempotence": True, "partitioner": "murmur2",
            "delivery.timeout.ms": 8000, "request.timeout.ms": 3000,
        })

    def raw(self, message_key, value, headers=None):
        result = []

        def delivery(error, message):
            result.append((error, message))

        self.client.produce(TOPIC, key=message_key, value=value, headers=headers,
                            on_delivery=delivery)
        if self.client.flush(10) or not result or result[0][0]:
            raise PublishUnknown("Kafka delivery unconfirmed; retry same event_id")
        _, message = result[0]
        return {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()}

    def event(self, data, headers=None):
        return {"event_id": data["event_id"], **self.raw(key(data), canonical(data), headers)}
