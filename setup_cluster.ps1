# Starts the three-broker Kafka cluster this lab expects, using Podman (no Docker Desktop needed).
# Brokers kafka1..kafka3 are reachable from Windows on localhost:29092, 39092 and 49092.
# Run once; to start over later: podman rm -f kafka1 kafka2 kafka3 ; podman network rm kafka-net
#
# Before running: cap the WSL virtual machine's memory so Kafka cannot starve Windows:
#   Set-Content -Path "$env:USERPROFILE\.wslconfig" -Value "[wsl2]", "memory=4GB", "swap=2GB"
#   wsl --shutdown
# and start the Podman machine:  podman machine start

podman network create kafka-net

foreach ($n in 1,2,3) {
  podman run -d --name "kafka$n" --hostname "kafka$n" --network kafka-net -p "$($n+1)9092:9092" `
    -e "KAFKA_NODE_ID=$n" `
    -e "KAFKA_PROCESS_ROLES=broker,controller" `
    -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka1:9093,2@kafka2:9093,3@kafka3:9093" `
    -e "KAFKA_LISTENERS=INTERNAL://:19092,EXTERNAL://:9092,CONTROLLER://:9093" `
    -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://kafka${n}:19092,EXTERNAL://localhost:$($n+1)9092" `
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT" `
    -e "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL" `
    -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" `
    -e "KAFKA_HEAP_OPTS=-Xms512m -Xmx512m" `
    docker.io/apache/kafka:4.4.0
}

# After about 30 seconds all three controllers should be voters:
#   podman exec kafka1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka1:19092 describe --status
