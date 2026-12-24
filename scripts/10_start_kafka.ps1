# Start Kafka and (re)create the two topics. Run this before every experiment sweep for a clean state.
param([int]$Partitions = 4)
$ErrorActionPreference = "Stop"

docker compose up -d kafka

Write-Host "Waiting for Kafka to accept connections..."

for ($i = 0; $i -lt 30; $i++) {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list *> $null
    if ($LASTEXITCODE -eq 0) { break }
    Start-Sleep -Seconds 2
}

foreach ($t in "trips-in", "trips-out") {
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --if-exists --topic $t *> $null
}

Start-Sleep -Seconds 2

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic trips-in --partitions $Partitions --replication-factor 1

# The output topic stamps records with the broker's append time; latency is measured from that stamp.
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic trips-out --partitions $Partitions --replication-factor 1 --config message.timestamp.type=LogAppendTime

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe
