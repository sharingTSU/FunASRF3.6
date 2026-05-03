#!/usr/bin/env python3
# -*- encoding: utf-8 -*-
"""
字幕 UDP 推流示例 - 接收端
展示如何接收 UDP 组播发送的字幕并显示
"""

import argparse
import sys
import os
import threading
import time
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from subtitle_streamer import SubtitleUDPReceiver


class SubtitleDisplay:
    """
    字幕显示类
    管理接收到的字幕并提供显示功能
    """

    def __init__(self, max_history: int = 50):
        self.subtitles = []
        self.max_history = max_history
        self.lock = threading.Lock()
        self.total_received = 0

    def add_subtitle(self, message: dict):
        """添加字幕到历史记录"""
        with self.lock:
            self.subtitles.append({
                "received_time": datetime.now(),
                "data": message
            })
            self.total_received += 1

            if len(self.subtitles) > self.max_history:
                self.subtitles = self.subtitles[-self.max_history:]

    def get_recent(self, count: int = 10) -> list:
        """获取最近的字幕"""
        with self.lock:
            return list(self.subtitles[-count:])

    def get_stats(self) -> dict:
        """获取统计信息"""
        with self.lock:
            return {
                "total_received": self.total_received,
                "history_size": len(self.subtitles)
            }

    def clear(self):
        """清空历史记录"""
        with self.lock:
            self.subtitles = []
            self.total_received = 0


def format_subtitle_message(message: dict, index: int = None) -> str:
    """
    格式化字幕消息用于显示

    Args:
        message: 字幕消息字典
        index: 可选的序号

    Returns:
        str: 格式化后的字符串
    """
    lines = []

    if index is not None:
        lines.append(f"[{index}] ", end="")

    text = message.get("text", "")
    timestamp = message.get("timestamp", "")
    start_time = message.get("start_time", 0.0)
    end_time = message.get("end_time", 0.0)
    confidence = message.get("confidence", 1.0)
    is_final = message.get("is_final", True)
    speaker = message.get("speaker", None)
    key = message.get("key", "")

    prefix = "► " if is_final else "◐ "
    lines.append(f"{prefix}{text}")

    details = []
    if start_time > 0 or end_time > 0:
        details.append(f"时间: {start_time:.2f}s - {end_time:.2f}s")
    if confidence < 1.0:
        details.append(f"置信度: {confidence:.2%}")
    if speaker:
        details.append(f"说话人: {speaker}")
    if key:
        details.append(f"来源: {key}")

    if details:
        lines.append(f"   ({', '.join(details)})")

    lines.append(f"   接收时间: {timestamp}")

    return "\n".join(lines)


def simple_callback_example():
    """
    简单回调函数示例
    直接打印接收到的字幕
    """
    print("=== 简单回调示例 ===")
    print("等待接收字幕... (按 Ctrl+C 退出)")
    print()

    def print_subtitle(message):
        text = message.get("text", "")
        timestamp = message.get("timestamp", "")
        print(f"[{timestamp}] {text}")

    receiver = SubtitleUDPReceiver(
        multicast_group="224.0.0.1",
        port=5007,
        callback=print_subtitle
    )

    try:
        receiver.start()
        while True:
            time.sleep(0.1)
    except KeyboardInterrupt:
        print("\n用户中断，停止接收")
    finally:
        receiver.stop()

    print("简单回调示例完成\n")


def interactive_display_example():
    """
    交互式显示示例
    提供命令行界面查看字幕历史和统计信息
    """
    print("=== 交互式显示示例 ===")
    print("命令说明:")
    print("  'list'  - 显示最近的字幕")
    print("  'stats' - 显示统计信息")
    print("  'clear' - 清空历史记录")
    print("  'quit'  - 退出程序")
    print("或者直接按回车查看最新字幕")
    print()

    display = SubtitleDisplay(max_history=100)

    def on_subtitle_received(message):
        display.add_subtitle(message)
        text = message.get("text", "")
        print(f"\r► 新字幕: {text[:50]}{'...' if len(text) > 50 else ''}")
        print("命令 > ", end="", flush=True)

    receiver = SubtitleUDPReceiver(
        multicast_group="224.0.0.1",
        port=5007,
        callback=on_subtitle_received
    )

    receiver.start()

    try:
        while True:
            try:
                user_input = input("命令 > ").strip().lower()
            except EOFError:
                break

            if user_input == "quit" or user_input == "q":
                print("退出程序...")
                break

            elif user_input == "list" or user_input == "l":
                recent = display.get_recent(10)
                if not recent:
                    print("  暂无字幕记录")
                else:
                    print(f"  最近 {len(recent)} 条字幕:")
                    for i, item in enumerate(recent, 1):
                        received_time = item["received_time"].strftime("%H:%M:%S")
                        data = item["data"]
                        text = data.get("text", "")
                        print(f"    [{i}] {received_time} - {text}")

            elif user_input == "stats" or user_input == "s":
                stats = display.get_stats()
                print(f"  统计信息:")
                print(f"    总接收数: {stats['total_received']}")
                print(f"    历史记录数: {stats['history_size']}")

            elif user_input == "clear" or user_input == "c":
                display.clear()
                print("  历史记录已清空")

            elif user_input == "":
                recent = display.get_recent(5)
                if recent:
                    latest = recent[-1]
                    print(f"  最新字幕:")
                    print(format_subtitle_message(latest["data"]))
                else:
                    print("  暂无字幕")

            else:
                print(f"  未知命令: {user_input}")
                print("  可用命令: list, stats, clear, quit")

            print()

    except KeyboardInterrupt:
        print("\n用户中断，停止接收")
    finally:
        receiver.stop()

    print("交互式显示示例完成\n")


def file_output_example(output_file: str = "subtitles.txt"):
    """
    文件输出示例
    将接收到的字幕保存到文件
    """
    print(f"=== 文件输出示例 ===")
    print(f"字幕将保存到: {output_file}")
    print("等待接收字幕... (按 Ctrl+C 退出)")
    print()

    file_lock = threading.Lock()

    def save_to_file(message):
        with file_lock:
            with open(output_file, "a", encoding="utf-8") as f:
                timestamp = message.get("timestamp", datetime.now().isoformat())
                text = message.get("text", "")
                start_time = message.get("start_time", 0.0)
                end_time = message.get("end_time", 0.0)
                confidence = message.get("confidence", 1.0)

                line = f"[{timestamp}] [{start_time:.2f}-{end_time:.2f}] ({confidence:.2%}) {text}\n"
                f.write(line)
                f.flush()

                print(f"已保存: {text[:50]}{'...' if len(text) > 50 else ''}")

    receiver = SubtitleUDPReceiver(
        multicast_group="224.0.0.1",
        port=5007,
        callback=save_to_file
    )

    try:
        with open(output_file, "w", encoding="utf-8") as f:
            f.write(f"=== 字幕记录开始 ===\n")
            f.write(f"开始时间: {datetime.now().isoformat()}\n")
            f.write(f"=" * 50 + "\n\n")

        receiver.start()
        while True:
            time.sleep(0.1)
    except KeyboardInterrupt:
        print("\n用户中断，停止接收")
        with open(output_file, "a", encoding="utf-8") as f:
            f.write(f"\n{'=' * 50}\n")
            f.write(f"结束时间: {datetime.now().isoformat()}\n")
            f.write(f"=== 字幕记录结束 ===\n")
    finally:
        receiver.stop()

    print(f"字幕已保存到: {output_file}")
    print("文件输出示例完成\n")


def main():
    parser = argparse.ArgumentParser(
        description="字幕 UDP 推流示例 - 接收端",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
使用示例:
  # 运行简单回调示例（直接打印）
  python example_receiver.py --example simple

  # 运行交互式显示示例
  python example_receiver.py --example interactive

  # 运行文件输出示例
  python example_receiver.py --example file --output my_subtitles.txt

  # 自定义组播地址和端口
  python example_receiver.py --multicast 224.0.0.2 --port 5008
        """
    )

    parser.add_argument(
        "--multicast", "-g",
        type=str,
        default="224.0.0.1",
        help="组播地址（默认: 224.0.0.1）"
    )

    parser.add_argument(
        "--port", "-p",
        type=int,
        default=5007,
        help="端口号（默认: 5007）"
    )

    parser.add_argument(
        "--example", "-e",
        type=str,
        choices=["simple", "interactive", "file", "all"],
        default="interactive",
        help="要运行的示例类型（默认: interactive）"
    )

    parser.add_argument(
        "--output", "-o",
        type=str,
        default="subtitles.txt",
        help="文件输出示例的输出文件路径（默认: subtitles.txt）"
    )

    args = parser.parse_args()

    print("=" * 60)
    print("字幕 UDP 推流示例 - 接收端")
    print(f"组播地址: {args.multicast}:{args.port}")
    print("=" * 60)
    print()

    if args.example == "simple":
        simple_callback_example()
    elif args.example == "interactive":
        interactive_display_example()
    elif args.example == "file":
        file_output_example(args.output)
    elif args.example == "all":
        print("注意：'all' 选项在此示例中不适用")
        print("请选择: simple, interactive, 或 file")
        print("将运行 interactive 示例...")
        print()
        interactive_display_example()

    print("=" * 60)
    print("接收端示例运行完成！")
    print("=" * 60)


if __name__ == "__main__":
    main()
