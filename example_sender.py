#!/usr/bin/env python3
# -*- encoding: utf-8 -*-
"""
字幕 UDP 推流示例 - 发送端
展示如何集成 FunASR 识别结果并通过 UDP 组播发送
"""

import argparse
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from subtitle_streamer import SubtitleStreamer, SubtitleUDPSender


def basic_send_example():
    """
    基础发送示例：直接使用 SubtitleUDPSender 发送测试数据
    """
    print("=== 基础发送示例 ===")

    sender = SubtitleUDPSender(
        multicast_group="224.0.0.1",
        port=5007,
        ttl=1
    )

    test_subtitles = [
        {"text": "欢迎使用字幕 UDP 推流系统", "start_time": 0.0, "end_time": 2.0},
        {"text": "这是第一条测试字幕", "start_time": 2.0, "end_time": 4.0},
        {"text": "这是第二条测试字幕", "start_time": 4.0, "end_time": 6.0},
        {"text": "感谢您的使用！", "start_time": 6.0, "end_time": 8.0},
    ]

    import time
    from datetime import datetime

    for i, subtitle in enumerate(test_subtitles):
        message = {
            "timestamp": datetime.now().isoformat(),
            "text": subtitle["text"],
            "start_time": subtitle["start_time"],
            "end_time": subtitle["end_time"],
            "confidence": 0.95,
            "is_final": True,
            "index": i
        }

        success = sender.send(message)
        status = "成功" if success else "失败"
        print(f"发送字幕 [{i+1}/{len(test_subtitles)}] {status}: {subtitle['text']}")

        time.sleep(0.5)

    sender.close()
    print("基础发送示例完成\n")


def funasr_integration_example(audio_path: str = None, model_name: str = None):
    """
    FunASR 集成示例：使用 SubtitleStreamer 处理识别结果

    Args:
        audio_path: 音频文件路径
        model_name: FunASR 模型名称
    """
    print("=== FunASR 集成示例 ===")

    try:
        from funasr import AutoModel
    except ImportError:
        print("错误: 未找到 funasr 模块，请确保 FunASR 已正确安装")
        print("跳过 FunASR 集成示例，仅运行基础示例")
        return

    if model_name is None:
        model_name = "iic/speech_paraformer-large_asr_nat-zh-cn-16k-common-vocab8404-pytorch"

    print(f"正在加载 FunASR 模型: {model_name}")
    print("注意：首次加载可能需要下载模型，请耐心等待...")

    try:
        model = AutoModel(
            model=model_name,
            model_revision="master",
            device="cpu",
            ncpu=4
        )
    except Exception as e:
        print(f"加载模型失败: {e}")
        print("请检查网络连接或模型名称是否正确")
        return

    streamer = SubtitleStreamer(
        funasr_model=model,
        multicast_group="224.0.0.1",
        port=5007,
        queue_maxsize=100
    )

    if audio_path and os.path.exists(audio_path):
        print(f"正在处理音频文件: {audio_path}")
        try:
            results = streamer.generate_and_stream(input=audio_path)
            print(f"处理完成，共识别 {len(results)} 个结果")
            for i, result in enumerate(results):
                print(f"  [{i+1}] {result.get('text', '')}")
        except Exception as e:
            print(f"处理音频失败: {e}")
    else:
        print("未提供有效音频路径，发送模拟识别结果")
        mock_results = [
            {"text": "今天天气真好", "key": "mock_1", "timestamp": [[0, 500], [500, 1000]]},
            {"text": "适合出去散步", "key": "mock_2", "timestamp": [[1000, 1500], [1500, 2000]]},
            {"text": "你觉得呢", "key": "mock_3", "timestamp": [[2000, 2500]]},
        ]
        count = streamer.process_results(mock_results)
        print(f"已发送 {count} 条模拟字幕")

    import time
    time.sleep(1.0)

    streamer.stop()
    print("FunASR 集成示例完成\n")


def context_manager_example():
    """
    使用上下文管理器的示例
    """
    print("=== 上下文管理器示例 ===")

    from subtitle_streamer import SubtitleUDPSender
    from datetime import datetime

    with SubtitleUDPSender(multicast_group="224.0.0.1", port=5007) as sender:
        for i in range(3):
            message = {
                "timestamp": datetime.now().isoformat(),
                "text": f"上下文管理器测试消息 {i+1}",
                "start_time": i * 2.0,
                "end_time": (i + 1) * 2.0,
                "confidence": 0.9,
                "is_final": True
            }
            sender.send(message)
            print(f"发送: {message['text']}")
            import time
            time.sleep(0.3)

    print("上下文管理器示例完成（socket 已自动关闭）\n")


def main():
    parser = argparse.ArgumentParser(
        description="字幕 UDP 推流示例 - 发送端",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
使用示例:
  # 运行所有示例
  python example_sender.py

  # 运行 FunASR 集成示例（需要音频文件）
  python example_sender.py --audio path/to/audio.wav

  # 指定自定义模型
  python example_sender.py --audio test.wav --model iic/speech_paraformer-large_asr_nat-zh-cn-16k-common-vocab8404-pytorch

  # 自定义组播地址和端口
  python example_sender.py --multicast 224.0.0.2 --port 5008
        """
    )

    parser.add_argument(
        "--audio", "-a",
        type=str,
        default=None,
        help="音频文件路径（用于 FunASR 集成示例）"
    )

    parser.add_argument(
        "--model", "-m",
        type=str,
        default="iic/speech_paraformer-large_asr_nat-zh-cn-16k-common-vocab8404-pytorch",
        help="FunASR 模型名称（默认: paraformer-large）"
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
        choices=["basic", "funasr", "context", "all"],
        default="all",
        help="要运行的示例类型（默认: all）"
    )

    args = parser.parse_args()

    print("=" * 60)
    print("字幕 UDP 推流示例 - 发送端")
    print(f"组播地址: {args.multicast}:{args.port}")
    print("=" * 60)
    print()

    if args.example == "basic" or args.example == "all":
        basic_send_example()

    if args.example == "context" or args.example == "all":
        context_manager_example()

    if args.example == "funasr" or args.example == "all":
        funasr_integration_example(args.audio, args.model)

    print("=" * 60)
    print("所有示例运行完成！")
    print("提示：请在另一终端运行 example_receiver.py 查看接收效果")
    print("=" * 60)


if __name__ == "__main__":
    main()
