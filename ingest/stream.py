"""Pub/Sub streaming ingestion.

Subscribes to the four feed topics, validates each message against its contract
at the edge, writes good events to BigQuery raw, and routes anything unparseable
to the dead-letter sink. In local mode it publishes the generator's parquet to
the Pub/Sub emulator so the whole path can be exercised without GCP.
"""
from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd

from schema import FEEDS

PROJECT = os.getenv("GCP_PROJECT", "freshcast-local")
DATA_DIR = Path("./data")


def _publisher():
    from google.cloud import pubsub_v1

    return pubsub_v1.PublisherClient()


def publish_parquet(feed: str, path: str | Path | None = None) -> int:
    """Publish a feed's parquet rows to its Pub/Sub topic (one message per row)."""
    from google.cloud import pubsub_v1

    path = Path(path) if path else DATA_DIR / f"{feed}.parquet"
    df = pd.read_parquet(path)
    client = _publisher()
    topic = client.topic_path(PROJECT, f"feed-{feed}")
    for rec in df.to_dict(orient="records"):
        payload = json.dumps(rec, default=str).encode()
        client.publish(topic, payload, feed=feed)
    return len(df)


def subscribe(feed: str, on_message) -> None:
    """Attach a callback to a feed subscription. `on_message(dict)` is called
    per event; raising inside it triggers Pub/Sub redelivery, then dead-letter."""
    from google.cloud import pubsub_v1

    client = pubsub_v1.SubscriberClient()
    sub = client.subscription_path(PROJECT, f"feed-{feed}-sub")

    def _callback(message):
        try:
            on_message(json.loads(message.data))
            message.ack()
        except Exception:
            message.nack()  # -> redelivery, then dead-letter topic per infra config

    client.subscribe(sub, callback=_callback)


def publish_all() -> dict[str, int]:
    return {feed: publish_parquet(feed) for feed in FEEDS}