import argparse
from datetime import datetime, timezone
import logging
import os
from typing import Any, Dict, List
import boto3
from botocore.client import Config
import clickhouse_connect

from src.common.serialization import deserialize_event
from src.common.validation import ValidationError, validate_order_created, validate_product_viewed

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("warehouse_loader")


class WarehouseLoader:
    """Reads raw JSON objects from S3 Data Lake, validates schemas,

    and loads into ClickHouse analytical tables.
    """

    def __init__(
        self,
        s3_endpoint: str,
        bucket_name: str,
        clickhouse_host: str,
        clickhouse_port: int,
        clickhouse_db: str,
        clickhouse_user: str = "default",
        clickhouse_password: str = "",
        aws_access_key: str = "anykey",
        aws_secret_key: str = "anysecret",
    ):
        self.bucket_name = bucket_name
        self.s3_client = boto3.client(
            "s3",
            endpoint_url=s3_endpoint,
            aws_access_key_id=aws_access_key,
            aws_secret_access_key=aws_secret_key,
            config=Config(s3={"addressing_style": "path"}, signature_version="s3v4"),
            region_name="us-east-1",
        )
        self.ch_client = clickhouse_connect.get_client(
            host=clickhouse_host,
            port=clickhouse_port,
            database=clickhouse_db,
            username=clickhouse_user,
            password=clickhouse_password,
        )

    def load_from_prefix(self, prefix: str = "raw/") -> Dict[str, int]:
        logger.info("Scanning s3://%s/%s", self.bucket_name, prefix)
        paginator = self.s3_client.get_paginator("list_objects_v2")

        order_rows: List[List[Any]] = []
        view_rows: List[List[Any]] = []
        skipped = 0

        for page in paginator.paginate(Bucket=self.bucket_name, Prefix=prefix):
            for obj in page.get("Contents", []):
                key = obj["Key"]
                if not key.endswith(".json"):
                    continue

                try:
                    response = self.s3_client.get_object(Bucket=self.bucket_name, Key=key)
                    raw_bytes = response["Body"].read()
                except Exception:
                    logger.exception("Cannot read S3 object %s; aborting for retry", key)
                    raise

                try:
                    event = deserialize_event(raw_bytes)
                    event_type = event.get("event_type")
                    metadata = response.get("Metadata", {})
                    kafka_topic = metadata.get("kafka-topic", "unknown")
                    kafka_partition = int(metadata.get("kafka-partition", 0))
                    kafka_offset = int(metadata.get("kafka-offset", 0))

                    if event_type == "OrderCreated":
                        validate_order_created(event)
                        event_dt = datetime.fromisoformat(
                            event["event_time"].replace("Z", "+00:00")
                        ).astimezone(timezone.utc)
                        order_rows.append([
                            event["event_id"],
                            event_dt,
                            event["order_id"],
                            event["customer_id"],
                            int(event["total_amount"]),
                            event["currency"],
                            kafka_topic,
                            kafka_partition,
                            kafka_offset,
                        ])
                    elif event_type == "ProductViewed":
                        validate_product_viewed(event)
                        event_dt = datetime.fromisoformat(
                            event["event_time"].replace("Z", "+00:00")
                        ).astimezone(timezone.utc)
                        view_rows.append([
                            event["event_id"],
                            event_dt,
                            event["customer_id"],
                            event["product_id"],
                            event.get("session_id", ""),
                            event.get("device_type", "unknown"),
                            kafka_topic,
                            kafka_partition,
                            kafka_offset,
                        ])
                    else:
                        logger.warning("Unknown event_type in %s: %s", key, event_type)
                        skipped += 1
                except (ValidationError, ValueError, TypeError, KeyError) as err:
                    logger.warning("Skipping invalid object %s: %s", key, err)
                    skipped += 1

        if order_rows:
            self.ch_client.insert(
                "orders",
                order_rows,
                column_names=[
                    "event_id", "event_time", "order_id", "customer_id",
                    "total_amount", "currency", "kafka_topic",
                    "kafka_partition", "kafka_offset",
                ],
            )
            logger.info("Inserted %d rows into analytics.orders", len(order_rows))

        if view_rows:
            self.ch_client.insert(
                "product_views",
                view_rows,
                column_names=[
                    "event_id", "event_time", "customer_id", "product_id",
                    "session_id", "device_type", "kafka_topic",
                    "kafka_partition", "kafka_offset",
                ],
            )
            logger.info("Inserted %d rows into analytics.product_views", len(view_rows))

        summary = {
            "orders_loaded": len(order_rows),
            "views_loaded": len(view_rows),
            "skipped": skipped,
        }
        logger.info("--- LOAD SUMMARY --- %s", summary)
        return summary


def main():
    default_s3 = os.getenv("S3_ENDPOINT_URL", "http://object-storage:8333")
    default_bucket = os.getenv("S3_BUCKET_NAME", "ecommerce-raw")
    default_ch_host = os.getenv("CLICKHOUSE_HOST", "clickhouse")
    default_ch_port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
    default_ch_db = os.getenv("CLICKHOUSE_DB", "analytics")
    default_ch_user = os.getenv("CLICKHOUSE_USER", "default")
    default_ch_password = os.getenv("CLICKHOUSE_PASSWORD", "")
    default_access = os.getenv("AWS_ACCESS_KEY_ID", "anykey")
    default_secret = os.getenv("AWS_SECRET_ACCESS_KEY", "anysecret")

    parser = argparse.ArgumentParser(description="Load S3 raw events to ClickHouse.")
    parser.add_argument("--prefix", type=str, default="raw/")
    args = parser.parse_args()

    loader = WarehouseLoader(
        s3_endpoint=default_s3,
        bucket_name=default_bucket,
        clickhouse_host=default_ch_host,
        clickhouse_port=default_ch_port,
        clickhouse_db=default_ch_db,
        clickhouse_user=default_ch_user,
        clickhouse_password=default_ch_password,
        aws_access_key=default_access,
        aws_secret_key=default_secret,
    )
    loader.load_from_prefix(prefix=args.prefix)


if __name__ == "__main__":
    main()
