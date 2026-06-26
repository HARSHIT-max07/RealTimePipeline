from kafka import KafkaConsumer
from kafka.errors import KafkaError
from config.config import BOOTSTRAP_SERVERS, TOPIC_NAME
from utils.logger import get_logger

import json
import sys

logger = get_logger("consumer")

try:
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
        auto_offset_reset="latest"
    )

    logger.info("Kafka Consumer Connected Successfully.")

except Exception as e:
    logger.error(f"Unable to connect to Kafka: {e}")
    sys.exit(1)

try:
    for message in consumer:
        logger.info(f"Received Message: {message.value}")

except KeyboardInterrupt:
    logger.info("Consumer stopped by user.")

except KafkaError as e:
    logger.error(f"Kafka Error: {e}")

except Exception as e:
    logger.exception(f"Unexpected Error: {e}")

finally:
    consumer.close()
    logger.info("Kafka Consumer Closed.")