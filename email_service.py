from __future__ import annotations

import argparse
import json

from common import (
    EXCHANGE_NAME,
    create_connection,
    declare_and_bind_queue,
    declare_fanout_exchange,
)

DEFAULT_QUEUE = "email_queue"


def main() -> None:
    parser = argparse.ArgumentParser(description="Subscriber: Service Email")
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
    args = parser.parse_args()

    connection = create_connection()
    channel = connection.channel()
    declare_fanout_exchange(channel)
    queue_name = declare_and_bind_queue(channel, args.queue, ephemeral=args.ephemeral)
    channel.basic_qos(prefetch_count=1)

    print(f"--- SERVICE EMAIL PREMIUM ---")
    print(f"Exchange: {EXCHANGE_NAME} | Queue: {queue_name} | Ephemeral: {args.ephemeral}")
    print("Đang chờ thông báo...\n")

    def on_message(ch, method, properties, body: bytes) -> None:
        msg = json.loads(body.decode("utf-8"))
        print(
            f"[Email] Đã gửi email cho SV {msg['student_id']}: "
            f"Đăng ký thành công môn {msg['course_id']} ({msg['credits']} tín chỉ) "
            f"[msg_id={msg['message_id']}]"
        )
        # Xác nhận thủ công (manual ack) sau khi xử lý xong
        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=queue_name, on_message_callback=on_message, auto_ack=False)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("\n[Email] Đã dừng service.")
    finally:
        if connection.is_open:
            connection.close()


if __name__ == "__main__":
    main()
