from __future__ import annotations

import argparse
import json

from common import (
    CREDIT_PRICE,
    EXCHANGE_NAME,
    create_connection,
    declare_and_bind_queue,
    declare_fanout_exchange,
    load_json,
    reset_json,
    save_json,
)

DEFAULT_QUEUE = "tuition_queue"
STATE_FILE = "tuition_state.json"


def load_state() -> dict:
    return load_json(STATE_FILE, {"totals": {}, "processed_ids": []})


def save_state(state: dict) -> None:
    save_json(STATE_FILE, state)


def main() -> None:
    parser = argparse.ArgumentParser(description="Subscriber: Service Học phí")
    parser.add_argument(
        "--queue",
        default=DEFAULT_QUEUE,
        help=f"Tên queue (mặc định: {DEFAULT_QUEUE}",
    )
    parser.add_argument(
        "--ephemeral",
        action="store_true",
        help="Dùng queue tạm không durable",
    )
    parser.add_argument(
        "--no-idempotent",
        action="store_true",
        help="Tắt kiểm tra trùng message_id",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Xóa dữ liệu tổng học phí & danh sách message_id đã lưu trước đó",
    )
    args = parser.parse_args()

    if args.reset:
        reset_json(STATE_FILE)
        print("[Học phí] Đã reset dữ liệu học phí.")

    state = load_state()
    idempotent_enabled = not args.no_idempotent

    connection = create_connection()
    channel = connection.channel()
    declare_fanout_exchange(channel)
    queue_name = declare_and_bind_queue(channel, args.queue, ephemeral=args.ephemeral)
    channel.basic_qos(prefetch_count=1)

    print("--- SERVICE HỌC PHÍ PREMIUM ---")
    print(
        f"Exchange: {EXCHANGE_NAME} | Queue: {queue_name} | "
        f"Durable: {not args.ephemeral} | Idempotent: {idempotent_enabled} | "
        f"Đơn giá: {CREDIT_PRICE:,} VND/TC"
    )
    print("Đang chờ thông báo...\n")

    def on_message(ch, method, properties, body: bytes) -> None:
        msg = json.loads(body.decode("utf-8"))
        msg_id = msg["message_id"]
        student_id = msg["student_id"]
        course_id = msg["course_id"]
        credits = int(msg["credits"])

        if idempotent_enabled and msg_id in state["processed_ids"]:
            current_total = state["totals"].get(student_id, 0)
            print(
                f"[Học phí] [BỎ QUA TRÙNG] msg_id={msg_id} đã được xử lý trước đó! "
                f"SV={student_id} | Môn={course_id} | Tổng học phí giữ nguyên: {current_total:,} VND"
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        fee = credits * CREDIT_PRICE
        new_total = state["totals"].get(student_id, 0) + fee
        state["totals"][student_id] = new_total
        if msg_id not in state["processed_ids"]:
            state["processed_ids"].append(msg_id)
        save_state(state)

        print(
            f"[Học phí] SV {student_id} | +{credits} TC × {CREDIT_PRICE:,} = +{fee:,} VND "
            f"(Môn {course_id}) => Tổng tiền: {new_total:,} VND [msg_id={msg_id}]"
        )
        # Xác nhận thủ công (manual ack) sau khi đã lưu kết quả
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[Học phí] Đã dừng service.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
