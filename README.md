# Modbus TCP – MQTT 工业协议网关

运行在正点原子 i.MX6ULL（ARM Linux）上的协议转换网关：周期采集 Modbus TCP
设备数据并以 JSON 经 MQTT 上报；接收控制命令（设置采样周期、控制继电器），
在设备侧真实执行后回复 ack。

## 设计要点

- **单一设备执行线程独占 Modbus 连接**，MQTT 回调只做解析与入队，
  回调不碰设备、不阻塞网络线程。
- **命令队列 32 深**：满 → 回复 `rejected / BUSY`；排队超过 3 s →
  `failed / COMMAND_EXPIRED`，过期命令不执行但必须回 ack。
- **set_relay 写后读回校验**：写响应只证明送达，读回一致才算生效，
  ack 只为生效背书；校验失败回 `VERIFY_FAILED`。
- **Modbus 连接状态机** disconnected / connecting / ready：断线 2 s 重连，
  健康局域网内恢复 ≤ 15 s；断线期间命令回 `failed / DEVICE_OFFLINE`，
  不尝试写设备。
- **状态话题 retained + LWT**：异常断开由 broker 发布遗嘱 offline；
  优雅退出（SIGINT/SIGTERM）主动发布 offline 后再断开。
- **配置文件启动校验**：逐项检查类型与范围，错项指名报错并拒绝启动
  （退出码 1），校验通过前不发起任何连接。
- 每 60 s 输出运行统计（采样成功/失败、遥测丢弃、命令 applied/rejected/failed），
  退出时输出 `[FINAL STATS]` 汇总。

## MQTT 话题

| 话题 | 方向 | QoS | 说明 |
|---|---|---|---|
| `edge/gw001/telemetry` | 网关 → 云 | 0 | 遥测：device_id、seq（开机起递增）、uptime_ms、temperature_c、light_lux、relay |
| `edge/gw001/cmd` | 云 → 网关 | 1 | 命令：request_id（1–64 字节）、cmd、参数 |
| `edge/gw001/ack` | 网关 → 云 | 1 | 执行回执：request_id、cmd、status、error_code、detail |
| `edge/gw001/status` | 网关 → 云 | 1 + retain | 在线状态快照，5 s 周期重发；LWT 为 offline |

命令：`set_relay`（参数 `value`，整数 0/1）、`set_interval`
（参数 `interval_ms`，整数 200–60000）。均为设值型幂等命令。

ack 错误码：`OK` / `INVALID_JSON` / `INVALID_PARAM` / `UNKNOWN_CMD` /
`BUSY` / `DEVICE_OFFLINE` / `MODBUS_TIMEOUT` / `VERIFY_FAILED` /
`COMMAND_EXPIRED`。命令载荷上限 1024 字节。

## Modbus 侧

模拟器/设备为 Modbus TCP 服务端（unit 1），保持寄存器：
0 = 温度（int16，×0.1 ℃）、1 = 光照（lx）、2 = 继电器（0/1）；
读用 FC03，写继电器用 FC06，响应超时 1000 ms。一次完整读回 3 个寄存器
才计为一个有效采样，读失败不发布过期数据。

## 目录

- `src/gateway.c` — 网关本体（单文件：配置、Modbus、MQTT、命令队列、统计）
- `src/mb_read_test.c` / `mb_poll_test.c` / `mqtt_test.c` / `poll_mqtt_test.c`
  — 开发阶段的单项验证程序（Makefile 中目标默认注释，按需放开）
- `simulator/modbus_sim.py` — Modbus TCP 模拟器（Python 3 标准库，端口 1502，
  支持交互改值与 auto 随机游走）
- `conf/gateway.conf` — 示例配置
- `Makefile` — 交叉编译（arm-linux-gnueabihf-gcc）
- `gateway` — 已编译的 ARM 可执行文件
- `TEST_REPORT.md` — T01–T10 验收测试报告

## 构建与运行

依赖（交叉编译为共享库，置于 `~/arm_libs`）：cJSON 1.7.19、
libmodbus 3.1.10、libmosquitto 2.0.18。

```sh
make gateway            # 交叉编译
./gateway               # 默认读 ./gateway.conf
./gateway -c conf/gateway.conf
```

开发/测试环境：Ubuntu 上运行模拟器与 Mosquitto broker（1883，匿名），
板子与 Ubuntu 走 192.168.100.0/24 专用链路。

## 测试结论

T01–T10 验收全部闭合：采样与数值、默认/可调采样周期、继电器控制、
非法命令电池（7/7）、Modbus 断线重连、Broker 断线重连、正常/异常退出、
批量命令队列满 BUSY、配置文件四连测，以及 6302 s 长稳挂测
（期间各注入一次模拟器重启与 Broker 重启，均自动恢复；
VmRSS 全程 596 kB 无增长，最终计数对账闭合）。
细节与实测数据见 `TEST_REPORT.md`；其中 T09 的 COMMAND_EXPIRED 为
机制签收（设计上无法在板上构造 3 s 排队，代码路径经审查确认），
T10 实测时长未满计划 2 小时，均已在报告中如实记录。
