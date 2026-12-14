from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

import pika

RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "guest")
RABBITMQ_PASS = os.getenv("RABBITMQ_PASS", "guest")

EXCHANGE_NAME = "course_registration"
EXCHANGE_TYPE = "fanout"


CREDIT_PRICE = 1_100_000

DATA_DIR = Path(__file__).resolve().parent / "data"


def create_connection() -> pika.BlockingConnection:
    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
        heartbeat=60,
    )
    return pika.BlockingConnection(params)


def declare_fanout_exchange(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    channel.exchange_declare(
        exchange=EXCHANGE_NAME,
        exchange_type=EXCHANGE_TYPE,
        durable=True,
    )


def declare_and_bind_queue(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    queue_name: str,
    ephemeral: bool = False,
) -> str:
    """
    - ephemeral=False: queue cố định, durable=True, không mất khi tắt service.
    - ephemeral=True (Câu 3): queue tạm exclusive=True, tự động bị xóa ngay khi subscriber ngắt kết nối.
    """
    if ephemeral:
        result = channel.queue_declare(queue="", exclusive=True, durable=False)
        actual_queue = result.method.queue
    else:
        result = channel.queue_declare(
            queue=queue_name,
            durable=True,
            exclusive=False,
            auto_delete=False,
        )
        actual_queue = result.method.queue

    channel.queue_bind(exchange=EXCHANGE_NAME, queue=actual_queue)
    return actual_queue


def load_json(filename: str, default: Any) -> Any:
    path = DATA_DIR / filename
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as f:
        return json.load(f)


def save_json(filename: str, data: Any) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    path = DATA_DIR / filename
    with path.open("w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)


def reset_json(filename: str) -> None:
    path = DATA_DIR / filename
    if path.exists():
        path.unlink()
