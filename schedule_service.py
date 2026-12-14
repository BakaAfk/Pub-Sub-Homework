from __future__ import annotations

import argparse
import json

from common import (
    EXCHANGE_NAME,
    create_connection,
    declare_and_bind_queue,
    declare_fanout_exchange,
    load_json,
    reset_json,
    save_json,
)

DEFAULT_QUEUE = "schedule_queue"
STATE_FILE = "schedule_state.json"


def main() -> None:
    parser = argparse.ArgumentParser(description="Subscriber: Service Thời khóa biểu")
    parser.add_argument(
        "--queue",
        default=DEFAULT_QUEUE,
        help=f"Tên queue (mặc định: {DEFAULT_QUEUE})",
    )
    parser.add_argument(
        "--ephemeral",
        action="store_true",
        help="Dùng queue tạm (tự xóa khi tắt service)",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Xóa danh sách môn đã lưu trước đó",
    )
    args = parser.parse_args()

    if args.reset:
        reset_json(STATE_FILE)
        print("[Thời khóa biểu] Đã reset dữ liệu thời khóa biểu.")

    schedules: dict[str, list[str]] = load_json(STATE_FILE, {})

    connection = create_connection()
    channel = connection.channel()
    declare_fanout_exchange(channel)
    queue_name = declare_and_bind_queue(channel, args.queue, ephemeral=args.ephemeral)
    channel.basic_qos(prefetch_count=1)

    print("--- SERVICE TKB PREMIUM ---")
    print(f"Exchange: {EXCHANGE_NAME} | Queue: {queue_name} | Ephemeral: {args.ephemeral}")
    print("Đang chờ thông báo...\n")

    def on_message(ch, method, properties, body: bytes) -> None:
        msg = json.loads(body.decode("utf-8"))
        student_id = msg["student_id"]
        course_id = msg["course_id"]

        courses = schedules.setdefault(student_id, [])
        if course_id not in courses:
            courses.append(course_id)
            save_json(STATE_FILE, schedules)

        print(
            f"[Thời khóa biểu] Đã thêm môn {course_id} cho SV {student_id} "
            f"=> Danh sách môn ({len(courses)}): {courses} [msg_id={msg['message_id']}]"
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[Thời khóa biểu] Đã dừng service.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
