"""Topic handling from Python, so experiments do not depend on PowerShell scripts."""
import time

IN_TOPIC, OUT_TOPIC = "trips-in", "trips-out"


def reset_topics(bootstrap: str, partitions: int = 4, in_topic: str = IN_TOPIC, out_topic: str = OUT_TOPIC,
                 timeout_s: float = 90.0):
    """Delete the two topics if they exist and create them again, empty.
    The output topic stamps records with the broker's append time (used for latency)."""
    from confluent_kafka.admin import AdminClient, NewTopic
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=15).topics)
    doomed = [t for t in (in_topic, out_topic) if t in existing]
    if doomed:
        for f in admin.delete_topics(doomed, operation_timeout=30).values():
            f.result()
        deadline = time.time() + timeout_s
        while time.time() < deadline and set(doomed) & set(admin.list_topics(timeout=15).topics):
            time.sleep(1)       # deletion is asynchronous; creating too early fails with 'already exists'
    new = [NewTopic(in_topic, num_partitions=partitions, replication_factor=1),
           NewTopic(out_topic, num_partitions=partitions, replication_factor=1,
                    config={"message.timestamp.type": "LogAppendTime"})]
    for f in admin.create_topics(new).values():
        f.result()
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        topics = admin.list_topics(timeout=15).topics
        if all(t in topics and len(topics[t].partitions) == partitions for t in (in_topic, out_topic)):
            return
        time.sleep(1)
    raise TimeoutError("topics were not ready in time")
