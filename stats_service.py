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

DEFAULT_QUEUE = "stats_queue"
STATE_FILE = "stats_state.json"


def main() -> None:
    parser = argparse.ArgumentParser(description="Subscriber: Service Thống kê sĩ số từng môn")
    parser.add_argument("--queue", default=DEFAULT_QUEUE, help=f"Tên queue (mặc định: {DEFAULT_QUEUE})")
    parser.add_argument("--reset", action="store_true", help="Xóa dữ liệu thống kê đã lưu trước đó")
    args = parser.parse_args()

    if args.reset:
        reset_json(STATE_FILE)
        print("[Thống kê] Đã reset dữ liệu sĩ số.")

    # Lưu danh sách mã SV duy nhất theo từng mã môn: {course_id: [student_id, ...]}
    course_students: dict[str, list[str]] = load_json(STATE_FILE, {})

    connection = create_connection()
    channel = connection.channel()
    declare_fanout_exchange(channel)
    queue_name = declare_and_bind_queue(channel, args.queue, ephemeral=False)
    channel.basic_qos(prefetch_count=1)

    print("--- SERVICE STATS PREMIUM ---")
    print(f"Exchange: {EXCHANGE_NAME} | Queue: {queue_name}")
    print("Đang chờ thông báo...\n")

    def on_message(ch, method, properties, body: bytes) -> None:
        msg = json.loads(body.decode("utf-8"))
        student_id = msg["student_id"]
        course_id = msg["course_id"]

        students = course_students.setdefault(course_id, [])
        if student_id not in students:
            students.append(student_id)
            save_json(STATE_FILE, course_students)

        summary = ", ".join(f"{cid}: {len(svs)} SV" for cid, svs in sorted(course_students.items()))
        print(
            f"[Thống kê] Nhận đăng ký SV {student_id} -> Môn {course_id} | "
            f"Sĩ số hiện tại: {summary}"
        )
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[Thống kê] Đã dừng service.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
