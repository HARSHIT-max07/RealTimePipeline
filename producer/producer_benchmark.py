from kafka import KafkaProducer
from kafka.errors import KafkaError
from config.config import BOOTSTRAP_SERVERS, TOPIC_NAME
from utils.logger import get_logger

import json
import random
import time
import sys

logger = get_logger("producer_benchmark")

# ==========================
# CONFIGURATION
# ==========================

TOTAL_EVENTS = 1000000

# ==========================
# KAFKA CONNECTION
# ==========================

try:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )

    logger.info("Kafka Producer Connected Successfully.")

except Exception as e:
    logger.error(f"Unable to connect to Kafka: {e}")
    sys.exit(1)

# ==========================
# BENCHMARK
# ==========================

try:

    start_time = time.time()

    for i in range(TOTAL_EVENTS):

        data = {
            "user_id": random.randint(1, 100),
            "product_id": random.randint(1, 50),
            "event": "click"
        }

        producer.send(TOPIC_NAME, data)

        # Log every 10,000 events
        if (i + 1) % 10000 == 0:
            logger.info(f"Sent {i + 1} events")

    producer.flush()

    end_time = time.time()

    total_time = end_time - start_time
    throughput = TOTAL_EVENTS / total_time

    logger.info("=" * 50)
    logger.info(f"Total Events : {TOTAL_EVENTS}")
    logger.info(f"Total Time   : {total_time:.2f} sec")
    logger.info(f"Throughput   : {throughput:.2f} events/sec")
    logger.info("=" * 50)

except KeyboardInterrupt:

    logger.info("Benchmark stopped by user.")

except KafkaError as e:

    logger.error(f"Kafka Error: {e}")

except Exception as e:

    logger.exception(f"Unexpected Error: {e}")

finally:

    producer.close()

    logger.info("Producer Closed.")