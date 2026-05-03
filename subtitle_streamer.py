#!/usr/bin/env python3
# -*- encoding: utf-8 -*-
"""
字幕 UDP 推流模块
从 FunASR 识别结果队列中取出文本，通过 UDP 组播发送 JSON 格式的字幕片段
"""

import json
import socket
import threading
import queue
import time
from datetime import datetime
from typing import Optional, Dict, Any, List
import logging

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class SubtitleUDPSender:
    """
    UDP 字幕发送器
    通过 UDP 组播发送 JSON 格式的字幕片段
    """

    def __init__(
        self,
        multicast_group: str = "224.0.0.1",
        port: int = 5007,
        ttl: int = 1,
        buffer_size: int = 65507
    ):
        """
        初始化 UDP 发送器

        Args:
            multicast_group: 组播地址，默认为 224.0.0.1
            port: 端口号，默认为 5007
            ttl: 生存时间，默认为 1（本地子网）
            buffer_size: UDP 缓冲区大小，默认为 65507（最大 UDP 数据报大小）
        """
        self.multicast_group = multicast_group
        self.port = port
        self.ttl = ttl
        self.buffer_size = buffer_size

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, self.ttl)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        logger.info(f"UDP 发送器初始化完成: 组播地址={multicast_group}:{port}, TTL={ttl}")

    def send(self, data: Dict[str, Any]) -> bool:
        """
        发送 JSON 格式的数据

        Args:
            data: 要发送的字典数据

        Returns:
            bool: 发送成功返回 True，失败返回 False
        """
        try:
            json_str = json.dumps(data, ensure_ascii=False, default=str)
            json_bytes = json_str.encode('utf-8')

            if len(json_bytes) > self.buffer_size:
                logger.warning(f"数据过大 ({len(json_bytes)} bytes)，可能导致分片或丢失")

            self.sock.sendto(json_bytes, (self.multicast_group, self.port))
            logger.debug(f"发送字幕: {data.get('text', '')[:50]}...")
            return True

        except Exception as e:
            logger.error(f"发送数据失败: {e}")
            return False

    def close(self):
        """关闭 socket 连接"""
        try:
            self.sock.close()
            logger.info("UDP 发送器已关闭")
        except Exception as e:
            logger.error(f"关闭 socket 失败: {e}")


class SubtitleStreamer:
    """
    字幕流处理器
    从 FunASR 获取识别结果，通过队列传递给 UDP 发送线程
    """

    def __init__(
        self,
        funasr_model=None,
        multicast_group: str = "224.0.0.1",
        port: int = 5007,
        queue_maxsize: int = 100,
        auto_start: bool = True
    ):
        """
        初始化字幕流处理器

        Args:
            funasr_model: FunASR 模型实例（AutoModel）
            multicast_group: 组播地址
            port: 端口号
            queue_maxsize: 结果队列最大大小
            auto_start: 是否自动启动发送线程
        """
        self.funasr_model = funasr_model
        self.result_queue = queue.Queue(maxsize=queue_maxsize)
        self.sender = SubtitleUDPSender(multicast_group, port)

        self.running = False
        self.send_thread: Optional[threading.Thread] = None

        if auto_start:
            self.start()

    def start(self):
        """启动发送线程"""
        if self.running:
            logger.warning("发送线程已经在运行中")
            return

        self.running = True
        self.send_thread = threading.Thread(target=self._send_loop, daemon=True)
        self.send_thread.start()
        logger.info("字幕流处理器已启动，发送线程正在运行")

    def stop(self):
        """停止发送线程"""
        self.running = False
        if self.send_thread:
            self.send_thread.join(timeout=2.0)
        self.sender.close()
        logger.info("字幕流处理器已停止")

    def _send_loop(self):
        """发送循环，从队列中获取结果并发送"""
        logger.info("发送循环已启动")
        while self.running:
            try:
                result = self.result_queue.get(timeout=0.1)
                if result:
                    self.sender.send(result)
                self.result_queue.task_done()
            except queue.Empty:
                continue
            except Exception as e:
                logger.error(f"发送循环错误: {e}")

    def _create_subtitle_message(
        self,
        text: str,
        start_time: float = 0.0,
        end_time: float = 0.0,
        confidence: float = 1.0,
        is_final: bool = True,
        speaker: Optional[str] = None,
        timestamp: Optional[List] = None,
        key: str = ""
    ) -> Dict[str, Any]:
        """
        创建字幕消息

        Args:
            text: 识别文本
            start_time: 开始时间（秒）
            end_time: 结束时间（秒）
            confidence: 置信度
            is_final: 是否为最终结果
            speaker: 说话人标识
            timestamp: 时间戳列表
            key: 音频文件标识

        Returns:
            Dict[str, Any]: 字幕消息字典
        """
        message = {
            "timestamp": datetime.now().isoformat(),
            "text": text,
            "start_time": start_time,
            "end_time": end_time,
            "confidence": confidence,
            "is_final": is_final,
            "key": key
        }

        if speaker:
            message["speaker"] = speaker

        if timestamp:
            message["word_timestamps"] = timestamp

        return message

    def process_funasr_result(self, result: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        处理单个 FunASR 识别结果

        Args:
            result: FunASR 返回的识别结果字典

        Returns:
            Optional[Dict[str, Any]]: 处理后的字幕消息，如果无法处理返回 None
        """
        try:
            text = result.get("text", "")
            if not text.strip():
                return None

            key = result.get("key", "")
            timestamp = result.get("timestamp", [])

            start_time = 0.0
            end_time = 0.0

            if timestamp and len(timestamp) > 0:
                if isinstance(timestamp[0], dict):
                    start_time = float(timestamp[0].get("start_time", 0.0))
                    end_time = float(timestamp[-1].get("end_time", 0.0))
                elif isinstance(timestamp[0], (list, tuple)):
                    start_time = timestamp[0][0] / 1000.0 if len(timestamp[0]) > 0 else 0.0
                    end_time = timestamp[-1][1] / 1000.0 if len(timestamp[-1]) > 1 else 0.0

            confidence = result.get("confidence", 1.0)
            speaker = result.get("speaker", None)

            subtitle_msg = self._create_subtitle_message(
                text=text,
                start_time=start_time,
                end_time=end_time,
                confidence=confidence,
                is_final=True,
                speaker=speaker,
                timestamp=timestamp,
                key=key
            )

            return subtitle_msg

        except Exception as e:
            logger.error(f"处理 FunASR 结果失败: {e}")
            return None

    def enqueue_result(self, result: Dict[str, Any]) -> bool:
        """
        将识别结果放入队列

        Args:
            result: FunASR 识别结果

        Returns:
            bool: 成功放入队列返回 True，否则返回 False
        """
        subtitle_msg = self.process_funasr_result(result)
        if subtitle_msg is None:
            return False

        try:
            self.result_queue.put(subtitle_msg, block=False)
            logger.info(f"字幕已入队: {subtitle_msg.get('text', '')[:30]}...")
            return True
        except queue.Full:
            logger.warning("结果队列已满，丢弃旧的结果")
            try:
                self.result_queue.get_nowait()
                self.result_queue.task_done()
                self.result_queue.put(subtitle_msg, block=False)
                return True
            except Exception as e:
                logger.error(f"处理队列满时出错: {e}")
                return False

    def process_results(self, results: List[Dict[str, Any]]) -> int:
        """
        批量处理 FunASR 识别结果

        Args:
            results: FunASR 返回的结果列表

        Returns:
            int: 成功处理的结果数量
        """
        count = 0
        for result in results:
            if self.enqueue_result(result):
                count += 1
        return count

    def generate_and_stream(self, input, **kwargs) -> List[Dict[str, Any]]:
        """
        执行识别并流式发送结果

        Args:
            input: 输入音频数据（与 FunASR generate() 方法保持一致）
            **kwargs: 传递给 FunASR 的额外参数

        Returns:
            List[Dict[str, Any]]: 识别结果列表
        """
        if self.funasr_model is None:
            logger.error("FunASR 模型未初始化")
            return []

        results = self.funasr_model.generate(input=input, **kwargs)
        self.process_results(results)
        return results

    def __enter__(self):
        """上下文管理器入口"""
        if not self.running:
            self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.stop()
        return False


class SubtitleUDPReceiver:
    """
    UDP 字幕接收器
    接收 UDP 组播发送的 JSON 格式字幕片段
    """

    def __init__(
        self,
        multicast_group: str = "224.0.0.1",
        port: int = 5007,
        buffer_size: int = 65507,
        callback=None
    ):
        """
        初始化 UDP 接收器

        Args:
            multicast_group: 组播地址
            port: 端口号
            buffer_size: 缓冲区大小
            callback: 收到消息时的回调函数
        """
        self.multicast_group = multicast_group
        self.port = port
        self.buffer_size = buffer_size
        self.callback = callback

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        except AttributeError:
            pass

        self.sock.bind(('', port))

        mreq = socket.inet_aton(multicast_group) + socket.inet_aton('0.0.0.0')
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

        self.running = False
        self.receive_thread: Optional[threading.Thread] = None

        logger.info(f"UDP 接收器初始化完成: 组播地址={multicast_group}:{port}")

    def set_callback(self, callback):
        """设置消息回调函数"""
        self.callback = callback

    def start(self):
        """启动接收线程"""
        if self.running:
            logger.warning("接收线程已经在运行中")
            return

        self.running = True
        self.receive_thread = threading.Thread(target=self._receive_loop, daemon=True)
        self.receive_thread.start()
        logger.info("UDP 接收器已启动")

    def stop(self):
        """停止接收线程"""
        self.running = False
        if self.receive_thread:
            self.receive_thread.join(timeout=2.0)
        try:
            self.sock.close()
        except Exception as e:
            logger.error(f"关闭 socket 失败: {e}")
        logger.info("UDP 接收器已停止")

    def _receive_loop(self):
        """接收循环"""
        logger.info("接收循环已启动")
        while self.running:
            try:
                self.sock.settimeout(0.1)
                try:
                    data, addr = self.sock.recvfrom(self.buffer_size)
                    json_str = data.decode('utf-8')
                    message = json.loads(json_str)

                    logger.info(f"收到来自 {addr} 的字幕: {message.get('text', '')}")

                    if self.callback:
                        try:
                            self.callback(message)
                        except Exception as e:
                            logger.error(f"回调函数执行失败: {e}")

                except socket.timeout:
                    continue

            except Exception as e:
                if self.running:
                    logger.error(f"接收循环错误: {e}")

    def __enter__(self):
        """上下文管理器入口"""
        if not self.running:
            self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """上下文管理器出口"""
        self.stop()
        return False
