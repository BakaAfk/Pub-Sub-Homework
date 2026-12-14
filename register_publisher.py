from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime

import pika

from common import (
    EXCHANGE_NAME,
    create_connection,
    declare_fanout_exchange,
    load_json,
    reset_json,
    save_json,
)

HISTORY_FILE = "sent_messages.json"


def publish_message(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    payload: dict,
    is_resend: bool = False,
) -> None:
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    channel.basic_publish(
        exchange=EXCHANGE_NAME,
        routing_key="",
        body=body,
        properties=pika.BasicProperties(
            delivery_mode=pika.DeliveryMode.Persistent,
            content_type="application/json",
            message_id=payload["message_id"],
        ),
    )
    tag = "GỬI LẠI" if is_resend else "ĐÃ GỬI"
    print(
        f"[Đăng ký] [{tag}] msg_id={payload['message_id']} | "
        f"SV={payload['student_id']} | Môn={payload['course_id']} | "
        f"Tín chỉ={payload['credits']}"
    )


def create_payload(student_id: str, course_id: str, credits: int) -> dict:
    return {
        "message_id": str(uuid.uuid4()),
        "student_id": student_id,
        "course_id": course_id,
        "credits": credits,
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def save_to_history(payload: dict) -> list[dict]:
    history: list[dict] = load_json(HISTORY_FILE, [])
    history.append(payload)
    save_json(HISTORY_FILE, history)
    return history


def send_sample_five(
    channel: pika.adapters.blocking_connection.BlockingChannel,
    student_id: str = "24020036",
) -> None:
    sample_courses = [
        ("INT0036", 3),
        ("INT3110", 3),
        ("INT3202", 4),
        ("INT2204", 3),
        ("INT3401", 2),
    ]
    for course_id, credits in sample_courses:
        payload = create_payload(student_id, course_id, credits)
        publish_message(channel, payload)
        save_to_history(payload)


def interactive_loop(channel: pika.adapters.blocking_connection.BlockingChannel) -> None:
    print("--- SERVICE DKMH PREMIUM ---")
    print(f"Exchange: {EXCHANGE_NAME} (fanout)")

    while True:
        print("\nChọn thao tác:")
        print("  1. Đăng ký 1 môn mới")
        print("  2. Gửi nhanh 5 môn mẫu (Câu 2 / Câu 3)")
        print("  3. Gửi lại thông báo cũ (Câu 5)")
        print("  4. Xem lịch sử thông báo đã gửi")
        print("  0. Thoát")
        choice = input("Nhập lựa chọn: ").strip()

        if choice == "1":
            student_id = input("  Mã sinh viên [24020036]: ").strip() or "24020036"
            course_id = input("  Mã môn học   [INT0036]: ").strip() or "INT0036"
            credits_raw = input("  Số tín chỉ   [3]: ").strip() or "3"
            try:
                credits = int(credits_raw)
            except ValueError:
                print("  Lỗi: Số tín chỉ phải là số nguyên.")
                continue
            payload = create_payload(student_id, course_id, credits)
            publish_message(channel, payload)
            save_to_history(payload)

        elif choice == "2":
            student_id = input("  Mã sinh viên [24020036]: ").strip() or "24020036"
            send_sample_five(channel, student_id)

        elif choice == "3":
            history: list[dict] = load_json(HISTORY_FILE, [])
            if not history:
                print("  Chưa có thông báo nào trong lịch sử. Hãy gửi ít nhất 1 môn trước.")
                continue
            print("  Danh sách thông báo đã gửi:")
            for idx, msg in enumerate(history, start=1):
                print(
                    f"    [{idx}] msg_id={msg['message_id']} | "
                    f"SV={msg['student_id']} | Môn={msg['course_id']} ({msg['credits']} TC)"
                )
            sel_raw = input(f"  Chọn số thứ tự muốn gửi lại [{len(history)}]: ").strip()
            sel = len(history) if not sel_raw else int(sel_raw)
            if not (1 <= sel <= len(history)):
                print("  Lựa chọn không hợp lệ.")
                continue
            publish_message(channel, history[sel - 1], is_resend=True)

        elif choice == "4":
            history = load_json(HISTORY_FILE, [])
            if not history:
                print("  Lịch sử trống.")
            else:
                for idx, msg in enumerate(history, start=1):
                    print(
                        f"  [{idx}] {msg.get('timestamp', '')} | msg_id={msg['message_id']} | "
                        f"SV={msg['student_id']} | Môn={msg['course_id']} ({msg['credits']} TC)"
                    )

        elif choice == "0":
            print("Đã thoát Publisher.")
            break
        else:
            print("Lựa chọn không hợp lệ, vui lòng chọn 0-4.")


def main() -> None:
    parser = argparse.ArgumentParser(description="Publisher: Service Đăng ký môn học")
    parser.add_argument("--student", help="Mã sinh viên (gửi nhanh 1 thông báo qua CLI)")
    parser.add_argument("--course", help="Mã môn học (dùng kèm --student)")
    parser.add_argument("--credits", type=int, default=3, help="Số tín chỉ (mặc định: 3)")
    parser.add_argument("--batch5", action="store_true", help="Gửi nhanh 5 môn mẫu rồi thoát")
    parser.add_argument(
        "--resend-last",
        action="store_true",
        help="Gửi lại thông báo gần nhất với cùng message_id rồi thoát",
    )
    parser.add_argument("--reset", action="store_true", help="Xóa lịch sử thông báo đã gửi")
    args = parser.parse_args()

    if args.reset:
        reset_json(HISTORY_FILE)
        print("[Đăng ký] Đã xóa lịch sử thông báo cũ.")

    connection = create_connection()
    channel = connection.channel()
    declare_fanout_exchange(channel)

    try:
        if args.batch5:
            send_sample_five(channel, args.student or "24020036")
        elif args.resend_last:
            history: list[dict] = load_json(HISTORY_FILE, [])
            if not history:
                print("[Đăng ký] Lỗi: Chưa có thông báo nào để gửi lại.")
            else:
                publish_message(channel, history[-1], is_resend=True)
        elif args.student and args.course:
            payload = create_payload(args.student, args.course, args.credits)
            publish_message(channel, payload)
            save_to_history(payload)
        else:
            interactive_loop(channel)
    finally:
        connection.close()


if __name__ == "__main__":
    main()
