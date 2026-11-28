#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <unistd.h>
#include <errno.h>
#include <modbus.h>
#include <time.h>
#include <string.h>
#include <signal.h>
#include <mosquitto.h>
#include <cjson/cJSON.h>

static volatile sig_atomic_t g_stop = 0;

static void sig_handler(int sig) {
    (void)sig;
    g_stop = 1;
}

void on_connect(struct mosquitto *mosq, void *obj, int rc) {
    (void)obj;
    if (rc == 0) {
        printf("[MQTT]连接Broker成功\n");
        cJSON *root = cJSON_CreateObject();
        if (root == NULL) {
            fprintf(stderr, "[JSON] cJSON_CreateObject 失败,丢弃本次上报\n");
            return;
        }

        cJSON_AddStringToObject(root, "gateway", "online");
        cJSON_AddStringToObject(root, "modbus", "ready");
        cJSON_AddNumberToObject(root, "interval_ms", 1000);

        char *payload = cJSON_PrintUnformatted(root);
        if (payload == NULL) {
            fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,丢弃本次上报\n");
            cJSON_Delete(root);
            return;
        }

        int pub_ret = mosquitto_publish(mosq, NULL, "edge/gw001/status", (int)strlen(payload), payload, 1, true);
        if (pub_ret != MOSQ_ERR_SUCCESS) {
            fprintf(stderr, "[MQTT] 发布online状态失败:%s\n", mosquitto_strerror(pub_ret));
        }

        free(payload);
        cJSON_Delete(root);

        int sub_ret = mosquitto_subscribe(mosq, NULL, "edge/gw001/cmd", 1);
        if (sub_ret != MOSQ_ERR_SUCCESS) {
            fprintf(stderr, "[MQTT]订阅失败:%s\n", mosquitto_strerror(sub_ret));
        }
    } else {
        fprintf(stderr, "[MQTT] 连接被拒绝:%s\n", mosquitto_connack_string(rc));
    }
}

void on_message(struct mosquitto *mosq, void *obj, const struct mosquitto_message *msg) {
    (void)mosq;
    (void)obj;
    if (msg->payloadlen > 0) {
        printf("收到消息 主题:%s 内容: %.*s\n", msg->topic, msg->payloadlen, (char *)msg->payload);
    } else {
        printf("收到消息 主题:%s 内容为空\n", msg->topic);
    }
}

int main(void) {
    struct sigaction sig;
    memset(&sig, 0, sizeof(sig));
    sig.sa_flags = 0;
    sig.sa_handler = sig_handler;
    sigemptyset(&sig.sa_mask);
    if (sigaction(SIGINT, &sig, NULL) == -1) {
        perror("sigaction error");
        exit(EXIT_FAILURE);
    }
    if (sigaction(SIGTERM, &sig, NULL) == -1) {
        perror("sigaction error");
        exit(EXIT_FAILURE);
    }

    modbus_t *ctx = modbus_new_tcp("192.168.100.2", 1502);
    if (ctx == NULL) {
        fprintf(stderr, "创建上下文失败:%s\n", modbus_strerror(errno));
        exit(EXIT_FAILURE);
    }

    if (modbus_set_slave(ctx, 1) == -1) {
        fprintf(stderr, "设置从机ID失败:%s\n", modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    if (modbus_set_response_timeout(ctx, 1, 0) == -1) {
        fprintf(stderr, "设置超时失败:%s\n", modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    if (modbus_connect(ctx) == -1) {
        fprintf(stderr, "连接模拟器失败:%s\n", modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    printf("成功连接到 Ubuntu Modbus模拟器(192.168.100.2:1502)\n");

    struct mosquitto *mosq = NULL;
    int mqtt_rc;
    if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "mosquitto_lib_init error\n");
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    mosq = mosquitto_new("gateway-gw001", true, NULL);
    if (!mosq) {
        fprintf(stderr, "mosquitto_new error\n");
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    cJSON *root_will = cJSON_CreateObject();
    if (root_will == NULL) {
        fprintf(stderr, "[JSON] cJSON_CreateObject 失败\n");
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    cJSON_AddStringToObject(root_will, "gateway", "offline");
    cJSON_AddStringToObject(root_will, "modbus", "unknown");

    char *willload = cJSON_PrintUnformatted(root_will);
    if (willload == NULL) {
        fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败\n");
        cJSON_Delete(root_will);
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    mqtt_rc = mosquitto_will_set(mosq, "edge/gw001/status", (int)strlen(willload), willload, 1, true);
    if (mqtt_rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "will_set error:%s\n", mosquitto_strerror(mqtt_rc));
        free(willload);
        cJSON_Delete(root_will);
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    free(willload);
    cJSON_Delete(root_will);

    mosquitto_connect_callback_set(mosq, on_connect);
    mosquitto_message_callback_set(mosq, on_message);

    mqtt_rc = mosquitto_connect(mosq, "192.168.100.2", 1883, 15);
    if (mqtt_rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "connect error:%s\n", mosquitto_strerror(mqtt_rc));
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    mqtt_rc = mosquitto_loop_start(mosq);
    if (mqtt_rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "start error:%s\n", mosquitto_strerror(mqtt_rc));
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    uint16_t seq = 0;
    uint16_t elapsed = 0;
    struct timespec start, next, now;
    clock_gettime(CLOCK_MONOTONIC, &start);
    next = start;

    while (!g_stop) {
        next.tv_sec += 1;
        clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &next, NULL);
        if (g_stop) {
            break;
        }

        uint16_t regs[3] = {0};
        int rc = modbus_read_registers(ctx, 0, 3, regs);
        if (rc != 3) {
            fprintf(stderr, "读取寄存器失败(rc=%d):%s\n", rc, modbus_strerror(errno));
            continue;
        }

        clock_gettime(CLOCK_MONOTONIC, &now);
        int64_t uptime_ms = (int64_t)(now.tv_sec - start.tv_sec) * 1000LL +
                            (int64_t)(now.tv_nsec - start.tv_nsec) / 1000000LL;
        seq++;
        elapsed = next.tv_sec - start.tv_sec;
        int16_t temp_raw_signed = (int16_t)regs[0];
        double temperature_c = temp_raw_signed / 10.0;
        uint16_t light_lux = regs[1];
        uint16_t relay_state = regs[2];

        printf("采集成功%u次 运行时间%u秒 温度:%.1f 度 | 光照:%u lx | 继电器:%u\n",
               seq, elapsed, temperature_c, light_lux, relay_state);

        /* 1. 构建并发布 telemetry */
        cJSON *root = cJSON_CreateObject();
        if (root == NULL) {
            fprintf(stderr, "[JSON] cJSON_CreateObject 失败,丢弃本次上报\n");
            continue;
        }

        cJSON_AddStringToObject(root, "device_id", "gw001");
        cJSON_AddNumberToObject(root, "seq", seq);
        cJSON_AddNumberToObject(root, "uptime_ms", (double)uptime_ms);
        cJSON_AddNumberToObject(root, "temperature_c", temperature_c);
        cJSON_AddNumberToObject(root, "light_lux", light_lux);
        cJSON_AddNumberToObject(root, "relay", relay_state);

        char *payload = cJSON_PrintUnformatted(root);
        if (payload == NULL) {
            fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,丢弃本次上报\n");
            cJSON_Delete(root);
            continue;
        }

        mqtt_rc = mosquitto_publish(mosq, NULL, "edge/gw001/telemetry",
                                    (int)strlen(payload), payload, 0, false);
        if (mqtt_rc != MOSQ_ERR_SUCCESS) {
            fprintf(stderr, "[MQTT] publish error:%s\n", mosquitto_strerror(mqtt_rc));
        }

        free(payload);
        cJSON_Delete(root);

        /* 2. 采集成功后，每 5 秒周期发布一次 status（QoS 1 + retain） */
        if ((next.tv_sec - start.tv_sec) % 5 == 0) {
            cJSON *root_status = cJSON_CreateObject();
            if (root_status == NULL) {
                fprintf(stderr, "[JSON] cJSON_CreateObject 失败,丢弃本次状态上报\n");
                continue;
            }

            cJSON_AddStringToObject(root_status, "gateway", "online");
            cJSON_AddStringToObject(root_status, "modbus", "ready");
            cJSON_AddNumberToObject(root_status, "interval_ms", 1000);

            char *statusload = cJSON_PrintUnformatted(root_status);
            if (statusload == NULL) {
                fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,丢弃本次状态上报\n");
                cJSON_Delete(root_status);
                continue;
            }

            mqtt_rc = mosquitto_publish(mosq, NULL, "edge/gw001/status",
                                        (int)strlen(statusload), statusload, 1, true);
            if (mqtt_rc != MOSQ_ERR_SUCCESS) {
                fprintf(stderr, "[MQTT] status publish error:%s\n", mosquitto_strerror(mqtt_rc));
            }

            free(statusload);
            cJSON_Delete(root_status);
        }
    }

    printf("共采集%d次\n", seq);
    printf("正在关闭MQTT客户端\n");

    /* 退出前发送 offline 状态（仅在构建与序列化成功时发布） */
    cJSON *root_offline = cJSON_CreateObject();
    if (root_offline == NULL) {
        fprintf(stderr, "[JSON] cJSON_CreateObject 失败,跳过offline上报\n");
    } else {
        cJSON_AddStringToObject(root_offline, "gateway", "offline");
        cJSON_AddStringToObject(root_offline, "modbus", "unknown");

        char *offline_msg = cJSON_PrintUnformatted(root_offline);
        if (offline_msg == NULL) {
            fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,跳过offline上报\n");
        } else {
            mqtt_rc = mosquitto_publish(mosq, NULL, "edge/gw001/status",
                                        (int)strlen(offline_msg), offline_msg, 1, true);
            if (mqtt_rc == MOSQ_ERR_SUCCESS) {
                usleep(100000);
            } else {
                fprintf(stderr, "[MQTT]发布offline状态失败:%s\n", mosquitto_strerror(mqtt_rc));
            }
            free(offline_msg);
        }
        cJSON_Delete(root_offline);
    }

    mosquitto_disconnect(mosq);
    mosquitto_loop_stop(mosq, false);
    mosquitto_destroy(mosq);
    mosquitto_lib_cleanup();

    modbus_close(ctx);
    modbus_free(ctx);
    exit(EXIT_SUCCESS);
}