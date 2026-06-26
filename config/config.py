# ==========================
# Kafka Configuration
# ==========================
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "clickstream"

# ==========================
# PostgreSQL Configuration
# ==========================
DB_HOST = "localhost"
DB_PORT = "5432"
DB_NAME = "clickstream_db"
DB_USER = "postgres"
DB_PASSWORD = "postgres"
DB_TABLE = "clickstream_data"

# ==========================
# Spark Configuration
# ==========================
CHECKPOINT_LOCATION = "C:/tmp/checkpoint_clickstream"