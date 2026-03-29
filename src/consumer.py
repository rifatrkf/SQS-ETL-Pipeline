import os
import boto3
import json
import logging
import psycopg2
from datetime import datetime, timedelta
from dotenv import load_dotenv

# Load variables from .env file into the environment
load_dotenv()

# CONFIGURATION
QUEUE_URL = os.getenv("SQS_QUEUE_URL")
ENDPOINT = os.getenv("AWS_ENDPOINT_URL")
REGION = os.getenv("AWS_REGION")
AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")

DB_HOST = os.getenv("DB_HOST")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASS = os.getenv("DB_PASS")

# Standard logging configuration
logging.basicConfig(level=logging.INFO, format='%(levelname)s: %(message)s')
logger = logging.getLogger(__name__)

class SQSDataPipeline:
    def __init__(self):
        """Initialize SQS Client and Database Connection."""
        # Setup SQS Client
        self.sqs = boto3.client(
            'sqs',
            region_name=REGION,
            endpoint_url=ENDPOINT,
            aws_access_key_id='test',
            aws_secret_access_key='test'
        )
        
        # Setup Database Connection
        try:
            self.db_conn = psycopg2.connect(
                host=DB_HOST,
                database=DB_NAME,
                user=DB_USER,
                password=DB_PASS
            )
            logger.info("Successfully connected to the database.")
        except psycopg2.Error as e:
            logger.error(f"Failed to connect to the database: {e}")
            raise

    def extract_messages(self, max_messages=5):
        """Fetch messages from the SQS queue using long polling."""
        response = self.sqs.receive_message(
            QueueUrl=QUEUE_URL,
            MaxNumberOfMessages=max_messages,
            WaitTimeSeconds=5 
        )
        return response.get('Messages', [])

    def transform(self, raw_body):
        """
        Standardize different event structures into a single format.
        Handles 'route' and 'locations' patterns.
        """
        try:
            data = json.loads(raw_body)
            
            # Helper to merge name and surname
            full_name = f"{data.get('name', '')} {data.get('surname', '')}".strip()
            
            # Logic for 'route' based events
            if 'route' in data:
                route = data['route']
                first_leg = route[0]
                last_leg = route[-1]
                
                departure = first_leg['from']
                destination = last_leg['to']
                
                # Parse the start date string
                start_dt = datetime.strptime(first_leg['started_at'], '%d/%m/%Y %H:%M:%S')
                start_date = start_dt.strftime('%Y-%m-%d %H:%M:%S')
                
                # Calculate end date: last leg start_at + duration
                last_leg_start_dt = datetime.strptime(last_leg['started_at'], '%d/%m/%Y %H:%M:%S')
                duration_minutes = last_leg.get('duration', 0)
                end_dt = last_leg_start_dt + timedelta(minutes=duration_minutes)
                end_date = end_dt.strftime('%Y-%m-%d %H:%M:%S')
            
            # Logic for 'locations' based events
            elif 'locations' in data:
                locs = data['locations']
                departure = locs[0]['location']
                destination = locs[-1]['location']
                
                # Convert UNIX timestamp to readable format
                start_date = datetime.fromtimestamp(locs[0]['timestamp']).strftime('%Y-%m-%d %H:%M:%S')
                end_date = datetime.fromtimestamp(locs[-1]['timestamp']).strftime('%Y-%m-%d %H:%M:%S')
            
            else:
                return None  # Unknown structure

            return {
                "id": data.get('id'),
                "mail": data.get('mail'),
                "name": full_name,
                "trip": {
                    "departure": departure,
                    "destination": destination,
                    "start_date": start_date,
                    "end_date": end_date
                }
            }
        except (json.JSONDecodeError, KeyError, IndexError, TypeError):
            return None  # Skip malformed messages

    def load_to_db(self, data):
        """Save data to PostgreSQL with Upsert (Idempotency) logic."""
        insert_query = """
            INSERT INTO trips (id, mail, name, departure, destination, start_date, end_date)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO UPDATE SET
                mail = EXCLUDED.mail,
                name = EXCLUDED.name,
                departure = EXCLUDED.departure,
                destination = EXCLUDED.destination,
                start_date = EXCLUDED.start_date,
                end_date = EXCLUDED.end_date;
        """
        # Extract values from dictionary
        values = (
            data['id'], 
            data['mail'], 
            data['name'],
            data['trip']['departure'], 
            data['trip']['destination'],
            data['trip']['start_date'], 
            data['trip']['end_date']
        )

        try:
            with self.db_conn.cursor() as cur:
                cur.execute(insert_query, values)
                self.db_conn.commit()
                
                # Log success for both Insert and Update operations
                logger.info(f"Record ID {data['id']} successfully upserted into the database.")
                
            return True # Return True if database operation is successful
            
        except psycopg2.Error as e:
            logger.error(f"Failed to save Record ID {data['id']}: {e}")
            self.db_conn.rollback() # Rollback transaction on error
            return False

    def delete_message(self, receipt_handle):
        """Remove processed message from the queue to prevent reprocessing."""
        self.sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=receipt_handle)

    def close_connections(self):
        """Safely close database connection."""
        if hasattr(self, 'db_conn') and self.db_conn:
            self.db_conn.close()
            logger.info("Database connection closed gracefully.")

    def run(self):
        """Main execution loop (Orchestrator)."""
        logger.info("ETL Pipeline execution started...")
        messages = self.extract_messages()
        
        if not messages:
            logger.info("The queue is currently empty.")
            return

        for msg in messages:
            clean_data = self.transform(msg['Body'])
            
            if not clean_data:
                logger.warning("Malformed message detected. Deleted from queue.")
                self.delete_message(msg['ReceiptHandle'])
                continue 

            is_saved = self.load_to_db(clean_data)
            
            if is_saved:
                self.delete_message(msg['ReceiptHandle'])
                logger.info(f"Message ID {clean_data['id']} successfully processed and deleted from queue.")

if __name__ == "__main__":
    pipeline = SQSDataPipeline()
    try:
        pipeline.run()
    finally:
        pipeline.close_connections()