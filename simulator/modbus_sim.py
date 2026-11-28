#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
i.MX6ULL 工业协议网关项目 —— Ubuntu 端 Modbus TCP 设备模拟器 (modbus_sim.py)

特点：
1. 纯 Python3 标准库实现（无需 pip 安装 pymodbus，零第三方依赖，即拷即用）
2. 严格遵循《工业协议网关项目计划书 V1.0》第 1、2、7 节规范：
   - 默认监听：0.0.0.0:1502，单元标识 (Unit ID) = 1
   - 保持寄存器（零起始地址）：
     * 地址 0：模拟温度（16 位二进制补码有符号数，单位 0.1 ℃，默认 253 即 25.3 ℃；负温如 -5.5 ℃ 对应补码 65481）
     * 地址 1：模拟光照（16 位无符号数，单位 lx，默认 600 lx）
     * 地址 2：模拟继电器（仅允许 0 或 1，默认 0）
   - 支持功能码：
     * 0x03 (读保持寄存器)：支持网关连续读取地址 0~2 的 3 个寄存器及单寄存器读回校验
     * 0x06 (写单个寄存器)：支持网关写地址 2 继电器（校验值必须为 0 或 1）
3. 支持终端交互式命令，方便执行 T01~T10 验收测试：
   - status        : 查看当前 3 个寄存器的原始值与物理量
   - temp -5.5     : 将温度设为 -5.5 ℃（自动转换为 16 位补码 65481，用于验证 T01 负温度）
   - temp 25.3     : 将温度设为 25.3 ℃（寄存器值 253）
   - light 1200    : 将光照设为 1200 lx
   - relay 1       : 手动将继电器设为 1（或 0）
   - auto on / off : 开启或关闭温湿度/光照周期微幅波动模拟
   - quit / exit   : 退出模拟器（可用于 T06 模拟器断线与恢复测试）

启动方法（在 Ubuntu 终端执行）：
   chmod +x ~/gateway/simulator/modbus_sim.py
   python3 ~/gateway/simulator/modbus_sim.py
"""

import argparse
import random
import socket
import struct
import sys
import threading
import time

# Modbus 异常码定义
EX_ILLEGAL_FUNCTION = 0x01
EX_ILLEGAL_DATA_ADDRESS = 0x02
EX_ILLEGAL_DATA_VALUE = 0x03


def int16_to_uint16(val: int) -> int:
    """将有符号 16 位整数 (-32768..32767) 转换为 16 位二进制补码无符号表示 (0..65535)"""
    return val & 0xFFFF


def uint16_to_int16(raw: int) -> int:
    """将 16 位无符号寄存器值 (0..65535) 还原为有符号 16 位补码整数 (-32768..32767)"""
    raw &= 0xFFFF
    return raw - 0x10000 if raw >= 0x8000 else raw


class ModbusRegisterBank:
    """线程安全的保持寄存器组（地址 0: 温度, 地址 1: 光照, 地址 2: 继电器）"""

    def __init__(self, temp_raw: int = 253, light_lx: int = 600, relay: int = 0):
        self._lock = threading.Lock()
        # 寄存器数组：索引 0, 1, 2
        self._regs = [
            int16_to_uint16(temp_raw),
            light_lx & 0xFFFF,
            1 if relay else 0,
        ]
        self.auto_update = False

    def read_registers(self, start_addr: int, count: int):
        """功能码 0x03：读取连续保持寄存器"""
        if count < 1 or start_addr < 0 or (start_addr + count) > len(self._regs):
            return None, EX_ILLEGAL_DATA_ADDRESS
        with self._lock:
            return list(self._regs[start_addr : start_addr + count]), 0

    def write_single_register(self, addr: int, value: int):
        """功能码 0x06：写入单个保持寄存器"""
        if addr < 0 or addr >= len(self._regs):
            return EX_ILLEGAL_DATA_ADDRESS
        value &= 0xFFFF
        # 地址 2（继电器）严格限制只能写入 0 或 1
        if addr == 2 and value not in (0, 1):
            return EX_ILLEGAL_DATA_VALUE
        with self._lock:
            self._regs[addr] = value
        return 0

    def set_temperature_c(self, temp_c: float) -> int:
        raw_signed = int(round(temp_c * 10.0))
        if raw_signed < -32768 or raw_signed > 32767:
            raise ValueError("温度超出 16 位有符号整数表示范围")
        raw_u16 = int16_to_uint16(raw_signed)
        with self._lock:
            self._regs[0] = raw_u16
        return raw_u16

    def set_light_lux(self, lux: int) -> int:
        if lux < 0 or lux > 65535:
            raise ValueError("光照范围必须在 0 ~ 65535 lx 之间")
        with self._lock:
            self._regs[1] = lux
        return lux

    def set_relay(self, val: int) -> int:
        if val not in (0, 1):
            raise ValueError("继电器状态仅允许为 0 或 1")
        with self._lock:
            self._regs[2] = val
        return val

    def snapshot(self):
        with self._lock:
            r0, r1, r2 = self._regs[0], self._regs[1], self._regs[2]
        temp_signed = uint16_to_int16(r0)
        return {
            "reg0_raw": r0,
            "temp_signed": temp_signed,
            "temp_c": temp_signed / 10.0,
            "reg1_light": r1,
            "reg2_relay": r2,
            "auto": self.auto_update,
        }

    def step_auto_simulation(self):
        """当开启 auto 模式时，在 [-10.0, 50.0] ℃ 和 [0, 2000] lx 范围内小幅随机游走"""
        with self._lock:
            if not self.auto_update:
                return
            cur_temp = uint16_to_int16(self._regs[0])
            cur_temp += random.choice([-2, -1, 0, 1, 2])
            cur_temp = max(-100, min(500, cur_temp))
            self._regs[0] = int16_to_uint16(cur_temp)

            cur_light = self._regs[1] + random.choice([-15, -5, 0, 5, 15])
            self._regs[1] = max(0, min(2000, cur_light))


def recv_exact(sock: socket.socket, n: int) -> bytes:
    """从 TCP 套接字完整读取指定字节数"""
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return b""
        buf.extend(chunk)
    return bytes(buf)


def handle_client(
    client_sock: socket.socket,
    client_addr,
    bank: ModbusRegisterBank,
    expected_unit_id: int,
    verbose: bool,
):
    print(f"[连接建立] 网关客户端已连接: {client_addr[0]}:{client_addr[1]}")
    try:
        while True:
            # 1. 读取 7 字节 MBAP 报文头: TransactionID(2), ProtocolID(2), Length(2), UnitID(1)
            mbap = recv_exact(client_sock, 7)
            if not mbap:
                break
            tid, pid, length, unit_id = struct.unpack(">HHHB", mbap)
            if pid != 0 or length < 2 or length > 254:
                print(f"[协议错误] 来自 {client_addr} 的非法 MBAP 头: pid={pid}, len={length}")
                break

            # 2. 读取剩余 PDU (length 包含 unit_id 的 1 字节，故 PDU 长度为 length - 1)
            pdu = recv_exact(client_sock, length - 1)
            if not pdu:
                break

            func_code = pdu[0]

            # 检查 Unit ID 是否匹配配置（默认 1）
            if unit_id != expected_unit_id and unit_id != 0xFF:
                if verbose:
                    print(
                        f"[忽略请求] Unit ID 不匹配: 收到 {unit_id}, 期望 {expected_unit_id}"
                    )
                continue

            # 处理功能码 0x03: 读保持寄存器
            if func_code == 0x03:
                if len(pdu) != 5:
                    resp_pdu = struct.pack(">BB", func_code | 0x80, EX_ILLEGAL_DATA_VALUE)
                else:
                    start_addr, count = struct.unpack(">HH", pdu[1:5])
                    regs, err = bank.read_registers(start_addr, count)
                    if err != 0:
                        resp_pdu = struct.pack(">BB", func_code | 0x80, err)
                        print(
                            f"[0x03 异常] 读地址={start_addr}, 数量={count} -> 错误码 0x{err:02X}"
                        )
                    else:
                        byte_count = count * 2
                        resp_pdu = struct.pack(
                            f">BB{count}H", func_code, byte_count, *regs
                        )
                        if verbose:
                            s = bank.snapshot()
                            print(
                                f"[0x03 读取] addr={start_addr}..{start_addr+count-1} -> "
                                f"raw={regs} (温度={s['temp_c']:.1f}℃, 光照={s['reg1_light']}lx, 继电器={s['reg2_relay']})"
                            )

            # 处理功能码 0x06: 写单个保持寄存器
            elif func_code == 0x06:
                if len(pdu) != 5:
                    resp_pdu = struct.pack(">BB", func_code | 0x80, EX_ILLEGAL_DATA_VALUE)
                else:
                    reg_addr, reg_val = struct.unpack(">HH", pdu[1:5])
                    err = bank.write_single_register(reg_addr, reg_val)
                    if err != 0:
                        resp_pdu = struct.pack(">BB", func_code | 0x80, err)
                        print(
                            f"[0x06 拒绝] 写地址={reg_addr}, 值={reg_val} -> 异常码 0x{err:02X}"
                        )
                    else:
                        # 标准 0x06 成功响应原样回显请求 PDU
                        resp_pdu = pdu
                        s = bank.snapshot()
                        print(
                            f"[0x06 写入成功] 地址={reg_addr} 写入值={reg_val} | "
                            f"当前状态: 温度={s['temp_c']:.1f}℃(raw={s['reg0_raw']}), "
                            f"光照={s['reg1_light']}lx, 继电器={s['reg2_relay']}"
                        )

            # 其他未支持功能码返回 0x01 Illegal Function
            else:
                resp_pdu = struct.pack(">BB", func_code | 0x80, EX_ILLEGAL_FUNCTION)
                print(f"[未知功能码] 收到未支持的功能码 0x{func_code:02X}")

            resp_mbap = struct.pack(">HHHB", tid, 0, len(resp_pdu) + 1, unit_id)
            client_sock.sendall(resp_mbap + resp_pdu)

    except ConnectionResetError:
        pass
    except Exception as exc:
        print(f"[连接异常] 客户端 {client_addr}: {exc}")
    finally:
        client_sock.close()
        print(f"[连接断开] 网关客户端已断开: {client_addr[0]}:{client_addr[1]}")


def print_status(bank: ModbusRegisterBank):
    s = bank.snapshot()
    print(
        f"  当前寄存器状态 -> "
        f"[地址0 温度] 原始无符号={s['reg0_raw']} (有符号={s['temp_signed']}, 物理值={s['temp_c']:.1f} ℃) | "
        f"[地址1 光照] {s['reg1_light']} lx | "
        f"[地址2 继电器] {s['reg2_relay']} | "
        f"自动波动={'开启' if s['auto'] else '关闭'}"
    )


def main():
    parser = argparse.ArgumentParser(
        description="i.MX6ULL 工业协议网关 Modbus TCP 设备模拟器"
    )
    parser.add_argument("--host", default="0.0.0.0", help="监听地址 (默认: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=1502, help="监听端口 (默认: 1502)")
    parser.add_argument("--unit-id", type=int, default=1, help="单元标识 Unit ID (默认: 1)")
    parser.add_argument(
        "--quiet", action="store_true", help="静默模式（不打印每次 0x03 周期读取日志，仅打印写入和连接变化）"
    )
    args = parser.parse_args()

    bank = ModbusRegisterBank(temp_raw=253, light_lx=600, relay=0)
    stop_event = threading.Event()

    # 后台自动波动线程（默认关闭，可通过交互命令 auto on 开启）
    def auto_worker():
        while not stop_event.is_set():
            time.sleep(1.0)
            bank.step_auto_simulation()

    threading.Thread(target=auto_worker, daemon=True).start()

    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        server_sock.bind((args.host, args.port))
        server_sock.listen(8)
    except OSError as exc:
        print(f"[启动失败] 无法绑定 {args.host}:{args.port} -> {exc}")
        sys.exit(1)

    def accept_worker():
        while not stop_event.is_set():
            try:
                client_sock, client_addr = server_sock.accept()
                t = threading.Thread(
                    target=handle_client,
                    args=(
                        client_sock,
                        client_addr,
                        bank,
                        args.unit_id,
                        not args.quiet,
                    ),
                    daemon=True,
                )
                t.start()
            except OSError:
                break

    threading.Thread(target=accept_worker, daemon=True).start()

    print("=" * 72)
    print(
        f"Modbus TCP 设备模拟器已启动 | 监听 {args.host}:{args.port} | Unit ID = {args.unit_id}"
    )
    print_status(bank)
    print("-" * 72)
    print(
        "可用交互命令: status | temp <℃如 -5.5 或 25.3> | light <0~65535> | relay <0|1> | auto <on|off> | quit"
    )
    print("=" * 72)

    try:
        while True:
            line = sys.stdin.readline()
            if not line:
                time.sleep(1.0)
                continue
            parts = line.strip().split()
            if not parts:
                continue
            cmd = parts[0].lower()
            try:
                if cmd in ("quit", "exit", "q"):
                    break
                elif cmd in ("status", "s"):
                    print_status(bank)
                elif cmd == "temp" and len(parts) == 2:
                    raw = bank.set_temperature_c(float(parts[1]))
                    print(f"  [已更新温度] 设定={float(parts[1]):.1f} ℃ (寄存器0 补码原始值={raw})")
                    print_status(bank)
                elif cmd == "light" and len(parts) == 2:
                    bank.set_light_lux(int(parts[1]))
                    print_status(bank)
                elif cmd == "relay" and len(parts) == 2:
                    bank.set_relay(int(parts[1]))
                    print_status(bank)
                elif cmd == "auto" and len(parts) == 2:
                    bank.auto_update = parts[1].lower() in ("on", "1", "true")
                    print_status(bank)
                else:
                    print(
                        "  未知命令。支持: status | temp -5.5 | light 800 | relay 1 | auto on | auto off | quit"
                    )
            except ValueError as ve:
                print(f"  [参数错误] {ve}")
    except KeyboardInterrupt:
        print("\n收到中断信号，正在退出模拟器...")
    finally:
        stop_event.set()
        server_sock.close()
        print("Modbus TCP 模拟器已停止。")


if __name__ == "__main__":
    main()