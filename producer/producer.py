from kafka import KafkaProducer
from kafka.errors import KafkaError
from config.config import BOOTSTRAP_SERVERS, TOPIC_NAME
from utils.logger import get_logger

import json
import random
import time
import sys

logger = get_logger("producer")


try:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    logger.info("Kafka Producer Connected Successfully.")

except Exception as e:
    logger.error(f"Unable to connect to Kafka: {e}")
    sys.exit(1)


try:

    while True:

        data = {
            "user_id": random.randint(1, 100),
            "product_id": random.randint(1, 50),
            "event": "click"
        }

        producer.send(TOPIC_NAME, data)

        logger.info(f"Sent Message: {data}")

        time.sleep(2)

except KeyboardInterrupt:

    logger.info("Producer stopped by user.")

except KafkaError as e:

    logger.error(f"Kafka Error: {e}")

except Exception as e:

    logger.exception(f"Unexpected Error: {e}")

finally:

    producer.close()

    logger.info("Kafka Producer Closed.")