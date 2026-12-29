
# MQTT Configuration
MQTT_BROKER = "mqtt"
MQTT_PORT = 1883
DEFAULT_QOS = 1

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = [
    "kafka:29092",
    "kafka2:29092",
    "kafka3:29092"
]

# Smart City Configuration
DOMAINS = ["traffic", "environment", "energy"]
ZONES = ["zone_1", "zone_2", "zone_3"]
