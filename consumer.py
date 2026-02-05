import pika
import json
import os
import logging
import requests
import pandas as pd
import hashlib
import time
import threading
from functools import wraps

# Configure Logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Config
ANALYTICS_URL = os.getenv('ANALYTICS_SYSTEM_URL', 'http://localhost:8082/analytics')
CUST_CSV_PATH = 'analytics_customers.csv'
INV_CSV_PATH = 'analytics_inventory.csv'
BATCH_SIZE_THRESHOLD = 10
FLUSH_INTERVAL_SECONDS = 30

class MessageTracker:
    def __init__(self):
        self.processed_hashes = set()

    def is_duplicate(self, body):
        message_hash = hashlib.sha256(body).hexdigest()
        if message_hash in self.processed_hashes:
            return True
        self.processed_hashes.add(message_hash)
        return False

class DataMerger:
    def __init__(self):
        self.customers = {}
        self.products = {}
        self.lock = threading.Lock()
        self.last_flush = time.time()

    def add_customer(self, data):
        with self.lock:
            cust_id = data.get('id')
            if cust_id:
                self.customers[cust_id] = data

    def add_product(self, data):
        with self.lock:
            sku = data.get('sku')
            if sku:
                self.products[sku] = data

    def should_flush(self):
        with self.lock:
            total = len(self.customers) + len(self.products)
            # Flush if threshold met OR if time elapsed and we have SOME data
            time_passed = (time.time() - self.last_flush) >= FLUSH_INTERVAL_SECONDS
            has_data = total > 0
            
            # Additional constraint: user wants BOTH. 
            # We'll flush if we have both, or if time expires.
            has_both = len(self.customers) > 0 and len(self.products) > 0
            
            return (total >= BATCH_SIZE_THRESHOLD and has_both) or (time_passed and has_data)

    def get_merged_data(self):
        with self.lock:
            merged = {
                "timestamp": time.time(),
                "customers": list(self.customers.values()),
                "inventory": list(self.products.values())
            }
            return merged

    def clear(self):
        with self.lock:
            self.customers.clear()
            self.products.clear()
            self.last_flush = time.time()

tracker = MessageTracker()
merger = DataMerger()

def retry(exceptions, tries=3, delay=2, backoff=2):
    def decorator(f):
        @wraps(f)
        def wrapper(*args, **kwargs):
            mtries, mdelay = tries, delay
            while mtries > 1:
                try:
                    return f(*args, **kwargs)
                except exceptions as e:
                    logger.warning(f"Retrying in {mdelay}s due to: {e}")
                    time.sleep(mdelay)
                    mtries -= 1
                    mdelay *= backoff
            return f(*args, **kwargs)
        return wrapper
    return decorator

@retry(requests.exceptions.RequestException, tries=3)
def send_to_analytics(data):
    logger.info(f"Processing batch: {len(data['customers'])} customers, {len(data['inventory'])} items")
    
    # 1. REST POST (Simulated)
    try:
        # response = requests.post(ANALYTICS_URL, json=data, timeout=5)
        # response.raise_for_status()
        logger.info(f"✅ REST POST Successful (Mocked endpoint: {ANALYTICS_URL})")
    except Exception as e:
        logger.error(f"REST POST Failed: {e}")

    # 2. CSV Export (Persistent Append)
    try:
        if data['customers']:
            df_cust = pd.DataFrame(data['customers'])
            header = not os.path.exists(CUST_CSV_PATH)
            df_cust.to_csv(CUST_CSV_PATH, mode='a', index=False, header=header)
            logger.info(f"Customers appended to {CUST_CSV_PATH}")

        if data['inventory']:
            df_inv = pd.DataFrame(data['inventory'])
            header = not os.path.exists(INV_CSV_PATH)
            df_inv.to_csv(INV_CSV_PATH, mode='a', index=False, header=header)
            logger.info(f"💾 Inventory appended to {INV_CSV_PATH}")
            
    except Exception as e:
        logger.error(f"CSV Export Failed: {e}")

def customer_callback(ch, method, properties, body):
    try:
        if tracker.is_duplicate(body):
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        data = json.loads(body)
        logger.info(f"👤 RECEIVED CUSTOMER: {data.get('name')}")
        merger.add_customer(data)
        
        # We don't check here, we let the timer thread handle it OR check if threshold hit
        if merger.should_flush():
            process_batch()
            
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        logger.error(f"Error processing customer: {e}")

def inventory_callback(ch, method, properties, body):
    try:
        if tracker.is_duplicate(body):
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        data = json.loads(body)
        logger.info(f"RECEIVED PRODUCT: {data.get('name')}")
        merger.add_product(data)
        
        if merger.should_flush():
            process_batch()
            
        ch.basic_ack(delivery_tag=method.delivery_tag)
    except Exception as e:
        logger.error(f"Error processing inventory: {e}")

def process_batch():
    merged_data = merger.get_merged_data()
    send_to_analytics(merged_data)
    merger.clear()

def background_flush():
    """Timer thread to ensure records are sent even if queues are slow."""
    while True:
        time.sleep(10) # Check every 10s
        if merger.should_flush():
            logger.info("Timer-based flush triggered.")
            process_batch()

def main():
    rabbit_host = os.getenv('SPRING_RABBITMQ_HOST', 'localhost')
    
    max_retries = 30
    retry_delay = 5
    
    # Start timer thread
    timer_thread = threading.Thread(target=background_flush, daemon=True)
    timer_thread.start()

    for i in range(max_retries):
        try:
            logger.info(f"Attempting to connect to RabbitMQ (attempt {i+1}/{max_retries})...")
            connection = pika.BlockingConnection(pika.ConnectionParameters(host=rabbit_host))
            channel = connection.channel()

            # Declare Queues
            channel.queue_declare(queue='customer_data', durable=True)
            channel.queue_declare(queue='inventory_data', durable=True)

            # Set up listeners
            channel.basic_consume(queue='customer_data', on_message_callback=customer_callback)
            channel.basic_consume(queue='inventory_data', on_message_callback=inventory_callback)

            logger.info('Advanced Python Consumer started. Monitoring batches (threshold=10, timeout=30s)...')
            channel.start_consuming()
            break # Exit loop if consumption finishes normally (though start_consuming blocks)
            
        except pika.exceptions.AMQPConnectionError:
            logger.warning(f"Could not connect to RabbitMQ. Retrying in {retry_delay} seconds...")
            time.sleep(retry_delay)
        except KeyboardInterrupt:
            logger.info("Consumer stopping...")
            break
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
            time.sleep(retry_delay)
    else:
        logger.critical("Failed to connect to RabbitMQ after multiple attempts. Exiting.")

if __name__ == '__main__':
    main()