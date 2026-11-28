#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <stdbool.h>
#include <unistd.h>
#include <errno.h>
#include <time.h>
#include <string.h>
#include <ctype.h>
#include <limits.h>
#include <math.h>
#include <pthread.h>
#include <signal.h>
#include <modbus.h>
#include <mosquitto.h>
#include <cjson/cJSON.h>

#define CMD_QUEUE_CAP        32
#define CMD_EXPIRE_MS        3000LL
#define MIN_INTERVAL_MS      200
#define MAX_INTERVAL_MS      60000
#define MAX_REQUEST_ID_LEN   64
#define MB_RETRY_INTERVAL_MS 2000

static volatile sig_atomic_t g_stop = 0;

static void sig_handler(int sig) {
    (void)sig;
    g_stop = 1;
}

typedef enum {
    MB_STATE_DISCONNECT = 0,
    MB_STATE_CONNECTING,
    MB_STATE_READY
} mb_state_t;

typedef struct {
    char device_id[64];
    char modbus_host[128];
    int  modbus_port;
    int  modbus_unit_id;
    char mqtt_host[128];
    int  mqtt_port;
    int  interval_ms;

    /* 动态生成的 MQTT 主题与客户端 ID */
    char client_id[96];
    char topic_telemetry[128];
    char topic_cmd[128];
    char topic_ack[128];
    char topic_status[128];
} gateway_config_t;

typedef struct {
    char request_id[MAX_REQUEST_ID_LEN + 1];
    char cmd[32];
    int value;
    struct timespec enqueue_ts;
} cmd_item_t;

typedef struct {
    cmd_item_t buf[CMD_QUEUE_CAP];
    int head;
    int tail;
    int count;
    pthread_mutex_t mtx;
    pthread_cond_t  cond;
} cmd_queue_t;

typedef struct {
    gateway_config_t cfg;
    modbus_t *ctx;
    struct mosquitto *mosq;
    cmd_queue_t queue;
    struct timespec start_ts;
    int interval_ms;
    mb_state_t mb_state;
    pthread_mutex_t cfg_mtx;

    uint64_t sample_ok;
    uint64_t sample_fail;
    uint64_t telemetry_drop;
    uint64_t cmd_applied;
    uint64_t cmd_rejected;
    uint64_t cmd_failed;
} gateway_ctx_t;

/* 去除字符串首尾空白字符（就地修改并返回新起始指针） */
static char *trim_whitespace(char *s) {
    while (*s != '\0' && isspace((unsigned char)*s)) {
        s++;
    }
    size_t len = strlen(s);
    while (len > 0 && isspace((unsigned char)s[len - 1])) {
        s[--len] = '\0';
    }
    return s;
}

/* 配置文件字符串转严格整数（拒绝小数、尾部杂字符、溢出） */
static bool parse_strict_int(const char *str, int *out_val) {
    if (str == NULL || str[0] == '\0') {
        return false;
    }
    errno = 0;
    char *endptr = NULL;
    long val = strtol(str, &endptr, 10);
    if (errno == ERANGE || endptr == str || *endptr != '\0') {
        return false;
    }
    if (val < INT_MIN || val > INT_MAX) {
        return false;
    }
    *out_val = (int)val;
    return true;
}

/* 加载并严格校验配置文件 */
static bool load_gateway_config(const char *path, gateway_config_t *cfg) {
    memset(cfg, 0, sizeof(*cfg));

    FILE *fp = fopen(path, "r");
    if (!fp) {
        fprintf(stderr, "[CONFIG] 无法打开配置文件 '%s': %s\n", path, strerror(errno));
        return false;
    }

    bool has_device_id      = false;
    bool has_modbus_host    = false;
    bool has_modbus_port    = false;
    bool has_modbus_unit_id = false;
    bool has_mqtt_host      = false;
    bool has_mqtt_port      = false;
    bool has_interval_ms    = false;

    char line[512];
    int line_no = 0;

    while (fgets(line, sizeof(line), fp) != NULL) {
        line_no++;
        char *trimmed = trim_whitespace(line);

        /* 跳过空行和 # 开头的注释行 */
        if (trimmed[0] == '\0' || trimmed[0] == '#') {
            continue;
        }

        /* 按第一个 '=' 切分 */
        char *eq = strchr(trimmed, '=');
        if (!eq) {
            fprintf(stderr, "[CONFIG] 第 %d 行格式错误(缺少 '='): %s\n", line_no, trimmed);
            fclose(fp);
            return false;
        }

        *eq = '\0';
        char *key = trim_whitespace(trimmed);
        char *val = trim_whitespace(eq + 1);

        if (strcmp(key, "device_id") == 0) {
            if (val[0] == '\0') {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: device_id 不能为空\n", line_no);
                fclose(fp);
                return false;
            }
            if (strlen(val) >= sizeof(cfg->device_id)) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: device_id 长度超过 %zu 字节\n",
                        line_no, sizeof(cfg->device_id) - 1);
                fclose(fp);
                return false;
            }
            snprintf(cfg->device_id, sizeof(cfg->device_id), "%s", val);
            has_device_id = true;

        } else if (strcmp(key, "modbus_host") == 0) {
            if (val[0] == '\0') {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: modbus_host 不能为空\n", line_no);
                fclose(fp);
                return false;
            }
            if (strlen(val) >= sizeof(cfg->modbus_host)) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: modbus_host 长度超限\n", line_no);
                fclose(fp);
                return false;
            }
            snprintf(cfg->modbus_host, sizeof(cfg->modbus_host), "%s", val);
            has_modbus_host = true;

        } else if (strcmp(key, "modbus_port") == 0) {
            int port = 0;
            if (!parse_strict_int(val, &port) || port < 1 || port > 65535) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: modbus_port='%s' 非法(必须为 1~65535 的整数)\n", line_no, val);
                fclose(fp);
                return false;
            }
            cfg->modbus_port = port;
            has_modbus_port = true;

        } else if (strcmp(key, "modbus_unit_id") == 0) {
            int unit = 0;
            if (!parse_strict_int(val, &unit) || unit < 0 || unit > 255) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: modbus_unit_id='%s' 非法(必须为 0~255 的整数)\n", line_no, val);
                fclose(fp);
                return false;
            }
            cfg->modbus_unit_id = unit;
            has_modbus_unit_id = true;

        } else if (strcmp(key, "mqtt_host") == 0) {
            if (val[0] == '\0') {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: mqtt_host 不能为空\n", line_no);
                fclose(fp);
                return false;
            }
            if (strlen(val) >= sizeof(cfg->mqtt_host)) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: mqtt_host 长度超限\n", line_no);
                fclose(fp);
                return false;
            }
            snprintf(cfg->mqtt_host, sizeof(cfg->mqtt_host), "%s", val);
            has_mqtt_host = true;

        } else if (strcmp(key, "mqtt_port") == 0) {
            int port = 0;
            if (!parse_strict_int(val, &port) || port < 1 || port > 65535) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: mqtt_port='%s' 非法(必须为 1~65535 的整数)\n", line_no, val);
                fclose(fp);
                return false;
            }
            cfg->mqtt_port = port;
            has_mqtt_port = true;

        } else if (strcmp(key, "interval_ms") == 0) {
            int intv = 0;
            if (!parse_strict_int(val, &intv) || intv < MIN_INTERVAL_MS || intv > MAX_INTERVAL_MS) {
                fprintf(stderr, "[CONFIG] 第 %d 行错误: interval_ms='%s' 非法(必须为 %d~%d 的整数)\n",
                        line_no, val, MIN_INTERVAL_MS, MAX_INTERVAL_MS);
                fclose(fp);
                return false;
            }
            cfg->interval_ms = intv;
            has_interval_ms = true;

        } else {
            fprintf(stderr, "[CONFIG] 警告: 第 %d 行发现未识别的配置项 '%s'，已忽略\n", line_no, key);
        }
    }

    fclose(fp);

    /* 检查 7 个必填项是否全部齐备 */
    bool all_present = true;
    if (!has_device_id) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'device_id'\n");
        all_present = false;
    }
    if (!has_modbus_host) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'modbus_host'\n");
        all_present = false;
    }
    if (!has_modbus_port) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'modbus_port'\n");
        all_present = false;
    }
    if (!has_modbus_unit_id) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'modbus_unit_id'\n");
        all_present = false;
    }
    if (!has_mqtt_host) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'mqtt_host'\n");
        all_present = false;
    }
    if (!has_mqtt_port) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'mqtt_port'\n");
        all_present = false;
    }
    if (!has_interval_ms) {
        fprintf(stderr, "[CONFIG] 错误: 缺少必填配置项 'interval_ms'\n");
        all_present = false;
    }

    if (!all_present) {
        return false;
    }

    /* 基于 device_id 生成客户端 ID 与 MQTT 主题 */
    snprintf(cfg->client_id,       sizeof(cfg->client_id),       "gateway-%s",          cfg->device_id);
    snprintf(cfg->topic_telemetry, sizeof(cfg->topic_telemetry), "edge/%s/telemetry",   cfg->device_id);
    snprintf(cfg->topic_cmd,       sizeof(cfg->topic_cmd),       "edge/%s/cmd",         cfg->device_id);
    snprintf(cfg->topic_ack,       sizeof(cfg->topic_ack),       "edge/%s/ack",         cfg->device_id);
    snprintf(cfg->topic_status,    sizeof(cfg->topic_status),    "edge/%s/status",      cfg->device_id);

    return true;
}

static const char *mb_state_str(mb_state_t st) {
    switch (st) {
        case MB_STATE_CONNECTING: return "connecting";
        case MB_STATE_READY:      return "ready";
        case MB_STATE_DISCONNECT:
        default:                  return "disconnected";
    }
}

static mb_state_t get_mb_state(gateway_ctx_t *gw) {
    pthread_mutex_lock(&gw->cfg_mtx);
    mb_state_t st = gw->mb_state;
    pthread_mutex_unlock(&gw->cfg_mtx);
    return st;
}

static void set_mb_state(gateway_ctx_t *gw, mb_state_t st) {
    pthread_mutex_lock(&gw->cfg_mtx);
    gw->mb_state = st;
    pthread_mutex_unlock(&gw->cfg_mtx);
}

static int64_t timespec_diff_ms(const struct timespec *end, const struct timespec *start) {
    return (int64_t)(end->tv_sec - start->tv_sec) * 1000LL +
           (int64_t)(end->tv_nsec - start->tv_nsec) / 1000000LL;
}

static void timespec_add_ms(struct timespec *ts, int ms) {
    ts->tv_sec += ms / 1000;
    ts->tv_nsec += (long)(ms % 1000) * 1000000L;
    if (ts->tv_nsec >= 1000000000L) {
        ts->tv_sec += 1;
        ts->tv_nsec -= 1000000000L;
    }
}

static int get_interval_ms(gateway_ctx_t *gw) {
    pthread_mutex_lock(&gw->cfg_mtx);
    int val = gw->interval_ms;
    pthread_mutex_unlock(&gw->cfg_mtx);
    return val;
}

static void set_interval_ms(gateway_ctx_t *gw, int val) {
    pthread_mutex_lock(&gw->cfg_mtx);
    gw->interval_ms = val;
    pthread_mutex_unlock(&gw->cfg_mtx);
}

static void cmd_queue_init(cmd_queue_t *q) {
    memset(q, 0, sizeof(*q));
    pthread_mutex_init(&q->mtx, NULL);

    pthread_condattr_t attr;
    pthread_condattr_init(&attr);
    pthread_condattr_setclock(&attr, CLOCK_MONOTONIC);
    pthread_cond_init(&q->cond, &attr);
    pthread_condattr_destroy(&attr);
}

static void cmd_queue_destroy(cmd_queue_t *q) {
    pthread_cond_destroy(&q->cond);
    pthread_mutex_destroy(&q->mtx);
}

static bool cmd_queue_push(cmd_queue_t *q, const cmd_item_t *item) {
    pthread_mutex_lock(&q->mtx);
    if (q->count >= CMD_QUEUE_CAP) {
        pthread_mutex_unlock(&q->mtx);
        return false;
    }
    q->buf[q->tail] = *item;
    q->tail = (q->tail + 1) % CMD_QUEUE_CAP;
    q->count++;
    pthread_cond_signal(&q->cond);
    pthread_mutex_unlock(&q->mtx);
    return true;
}

static bool cmd_queue_pop(cmd_queue_t *q, cmd_item_t *out) {
    pthread_mutex_lock(&q->mtx);
    if (q->count == 0) {
        pthread_mutex_unlock(&q->mtx);
        return false;
    }
    *out = q->buf[q->head];
    q->head = (q->head + 1) % CMD_QUEUE_CAP;
    q->count--;
    pthread_mutex_unlock(&q->mtx);
    return true;
}

static void publish_cmd_ack(gateway_ctx_t *gw,
                            const char *request_id,
                            const char *cmd,
                            const char *status,
                            const char *error_code,
                            const char *detail) {
    pthread_mutex_lock(&gw->cfg_mtx);
    if (strcmp(status, "applied") == 0) {
        gw->cmd_applied++;
    } else if (strcmp(status, "rejected") == 0) {
        gw->cmd_rejected++;
    } else if (strcmp(status, "failed") == 0) {
        gw->cmd_failed++;
    }
    pthread_mutex_unlock(&gw->cfg_mtx);

    cJSON *ack = cJSON_CreateObject();
    if (!ack) {
        fprintf(stderr, "[JSON] cJSON_CreateObject 失败,跳过ACK上报\n");
        return;
    }

    if (request_id != NULL && request_id[0] != '\0') {
        cJSON_AddStringToObject(ack, "request_id", request_id);
    } else {
        cJSON_AddNullToObject(ack, "request_id");
    }

    cJSON_AddStringToObject(ack, "cmd", cmd ? cmd : "");
    cJSON_AddStringToObject(ack, "status", status);
    cJSON_AddStringToObject(ack, "error_code", error_code);
    cJSON_AddStringToObject(ack, "detail", detail ? detail : "");

    char *str = cJSON_PrintUnformatted(ack);
    if (!str) {
        fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,跳过ACK上报\n");
        cJSON_Delete(ack);
        return;
    }

    int rc = mosquitto_publish(gw->mosq, NULL, gw->cfg.topic_ack, (int)strlen(str), str, 1, false);
    if (rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "[MQTT] 发布ACK失败:%s\n", mosquitto_strerror(rc));
    }
    free(str);
    cJSON_Delete(ack);
}

static void publish_gateway_status(gateway_ctx_t *gw, const char *gw_state, const char *mb_state, int interval_ms, bool wait_flush) {
    cJSON *status = cJSON_CreateObject();
    if (!status) {
        fprintf(stderr, "[JSON] cJSON_CreateObject 失败,跳过状态上报\n");
        return;
    }

    cJSON_AddStringToObject(status, "gateway", gw_state);
    cJSON_AddStringToObject(status, "modbus", mb_state);
    if (interval_ms > 0) {
        cJSON_AddNumberToObject(status, "interval_ms", interval_ms);
    }

    char *str = cJSON_PrintUnformatted(status);
    if (!str) {
        fprintf(stderr, "[JSON] cJSON_PrintUnformatted 失败,跳过状态上报\n");
        cJSON_Delete(status);
        return;
    }

    int rc = mosquitto_publish(gw->mosq, NULL, gw->cfg.topic_status, (int)strlen(str), str, 1, true);
    if (rc == MOSQ_ERR_SUCCESS) {
        if (wait_flush) {
            usleep(100000);
        }
    } else {
        fprintf(stderr, "[MQTT] 发布status失败:%s\n", mosquitto_strerror(rc));
    }

    free(str);
    cJSON_Delete(status);
}

void on_connect(struct mosquitto *mosq, void *obj, int rc) {
    gateway_ctx_t *gw = (gateway_ctx_t *)obj;
    if (rc == 0) {
        printf("[MQTT] 连接Broker成功 (%s:%d)\n", gw->cfg.mqtt_host, gw->cfg.mqtt_port);
        publish_gateway_status(gw, "online", mb_state_str(get_mb_state(gw)), get_interval_ms(gw), false);

        int sub_ret = mosquitto_subscribe(mosq, NULL, gw->cfg.topic_cmd, 1);
        if (sub_ret != MOSQ_ERR_SUCCESS) {
            fprintf(stderr, "[MQTT] 订阅失败:%s\n", mosquitto_strerror(sub_ret));
        }
    } else {
        fprintf(stderr, "[MQTT] 连接被拒绝:%s\n", mosquitto_connack_string(rc));
    }
}

static bool is_strict_integer(const cJSON *item, int *out_val) {
    if (!cJSON_IsNumber(item)) {
        return false;
    }
    double dval = item->valuedouble;
    if (!isfinite(dval) || floor(dval) != dval) {
        return false;
    }
    if (dval < -2147483648.0 || dval > 2147483647.0) {
        return false;
    }
    *out_val = (int)dval;
    return true;
}

void on_message(struct mosquitto *mosq, void *obj, const struct mosquitto_message *msg) {
    (void)mosq;
    gateway_ctx_t *gw = (gateway_ctx_t *)obj;

    if (!msg->payload || msg->payloadlen <= 0) {
        fprintf(stderr, "[CMD] 收到空指令,回复 INVALID_JSON\n");
        publish_cmd_ack(gw, NULL, "", "rejected", "INVALID_JSON", "empty payload");
        return;
    }
    if (msg->payloadlen > 1024) {
        fprintf(stderr, "[CMD] 指令长度超过1024字节(%d),回复 INVALID_JSON\n", msg->payloadlen);
        publish_cmd_ack(gw, NULL, "", "rejected", "INVALID_JSON", "payload exceeds 1024 bytes");
        return;
    }

    char buf[1025];
    memcpy(buf, msg->payload, (size_t)(msg->payloadlen));
    buf[msg->payloadlen] = '\0';

    cJSON *root = cJSON_Parse(buf);
    if (!root || !cJSON_IsObject(root)) {
        fprintf(stderr, "[CMD] JSON解析失败:%s\n", buf);
        publish_cmd_ack(gw, NULL, "", "rejected", "INVALID_JSON", "malformed json");
        if (root) cJSON_Delete(root);
        return;
    }

    cJSON *id_item  = cJSON_GetObjectItemCaseSensitive(root, "request_id");
    cJSON *cmd_item = cJSON_GetObjectItemCaseSensitive(root, "cmd");

    const char *cmd_str = (cJSON_IsString(cmd_item) && cmd_item->valuestring) ? cmd_item->valuestring : "";

    if (!cJSON_IsString(id_item) || !id_item->valuestring || id_item->valuestring[0] == '\0') {
        fprintf(stderr, "[CMD] 缺少有效的 request_id 字段\n");
        publish_cmd_ack(gw, NULL, cmd_str, "rejected", "INVALID_PARAM", "missing or invalid request_id");
        cJSON_Delete(root);
        return;
    }
    size_t req_id_len = strlen(id_item->valuestring);
    if (req_id_len > MAX_REQUEST_ID_LEN) {
        fprintf(stderr, "[CMD] request_id 长度超限(%zu 字节, 允许 1~64)\n", req_id_len);
        publish_cmd_ack(gw, NULL, cmd_str, "rejected", "INVALID_PARAM", "request_id length must be 1..64");
        cJSON_Delete(root);
        return;
    }
    const char *request_id_str = id_item->valuestring;

    if (!cJSON_IsString(cmd_item) || !cmd_item->valuestring || cmd_item->valuestring[0] == '\0') {
        fprintf(stderr, "[CMD] 缺少有效的 cmd 字段\n");
        publish_cmd_ack(gw, request_id_str, "", "rejected", "INVALID_PARAM", "missing or invalid cmd");
        cJSON_Delete(root);
        return;
    }

    int parsed_val = 0;

    if (strcmp(cmd_str, "set_relay") == 0) {
        cJSON *val_item = cJSON_GetObjectItemCaseSensitive(root, "value");
        int ival = 0;
        if (!is_strict_integer(val_item, &ival) || (ival != 0 && ival != 1)) {
            fprintf(stderr, "[CMD] set_relay 参数非法(非整数或非0/1)\n");
            publish_cmd_ack(gw, request_id_str, cmd_str, "rejected", "INVALID_PARAM", "value must be integer 0 or 1");
            cJSON_Delete(root);
            return;
        }
        parsed_val = ival;
    } else if (strcmp(cmd_str, "set_interval") == 0) {
        cJSON *intv_item = cJSON_GetObjectItemCaseSensitive(root, "interval_ms");
        int ival = 0;
        if (!is_strict_integer(intv_item, &ival) || ival < MIN_INTERVAL_MS || ival > MAX_INTERVAL_MS) {
            fprintf(stderr, "[CMD] set_interval 参数非法(非整数或超出200~60000)\n");
            publish_cmd_ack(gw, request_id_str, cmd_str, "rejected", "INVALID_PARAM", "interval_ms must be integer in 200..60000");
            cJSON_Delete(root);
            return;
        }
        parsed_val = ival;
    } else {
        fprintf(stderr, "[CMD] 未知命令: %s\n", cmd_str);
        publish_cmd_ack(gw, request_id_str, cmd_str, "rejected", "UNKNOWN_CMD", "unsupported command");
        cJSON_Delete(root);
        return;
    }

    cmd_item_t req;
    memset(&req, 0, sizeof(req));
    snprintf(req.request_id, sizeof(req.request_id), "%s", request_id_str);
    snprintf(req.cmd, sizeof(req.cmd), "%s", cmd_str);
    req.value = parsed_val;
    clock_gettime(CLOCK_MONOTONIC, &req.enqueue_ts);

    if (!cmd_queue_push(&gw->queue, &req)) {
        fprintf(stderr, "[CMD] 队列已满(32)，回复 BUSY\n");
        publish_cmd_ack(gw, req.request_id, req.cmd, "rejected", "BUSY", "command queue full");
    }
    cJSON_Delete(root);
}

static void print_gateway_stats(gateway_ctx_t *gw, const char *prefix) {
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    uint32_t total_elapsed = (uint32_t)(now.tv_sec - gw->start_ts.tv_sec);

    pthread_mutex_lock(&gw->cfg_mtx);
    uint64_t s_ok   = gw->sample_ok;
    uint64_t s_fail = gw->sample_fail;
    uint64_t t_drop = gw->telemetry_drop;
    uint64_t c_app  = gw->cmd_applied;
    uint64_t c_rej  = gw->cmd_rejected;
    uint64_t c_fail = gw->cmd_failed;
    pthread_mutex_unlock(&gw->cfg_mtx);

    printf("[%s] 运行时长: %us | 采样成功: %llu | 采样失败: %llu | 遥测丢弃: %llu | "
           "命令(applied=%llu, rejected=%llu, failed=%llu)\n",
           prefix,
           total_elapsed,
           (unsigned long long)s_ok,
           (unsigned long long)s_fail,
           (unsigned long long)t_drop,
           (unsigned long long)c_app,
           (unsigned long long)c_rej,
           (unsigned long long)c_fail);
}

void *device_worker_thread(void *arg) {
    gateway_ctx_t *gw = (gateway_ctx_t *)arg;
    struct timespec next, next_retry, now;
    uint32_t seq = 0;
    uint32_t last_status_bucket = 0;
    uint32_t last_stats_bucket = 0;

    next = gw->start_ts;
    next_retry = gw->start_ts;

    while (!g_stop) {
        cmd_item_t req;
        while (!g_stop && cmd_queue_pop(&gw->queue, &req)) {
            clock_gettime(CLOCK_MONOTONIC, &now);
            int64_t wait_ms = timespec_diff_ms(&now, &req.enqueue_ts);

            if (wait_ms > CMD_EXPIRE_MS) {
                fprintf(stderr, "[CMD] 指令等待 %lld ms (>3000ms)，回复 COMMAND_EXPIRED\n", (long long)wait_ms);
                publish_cmd_ack(gw, req.request_id, req.cmd, "failed", "COMMAND_EXPIRED", "queue wait timeout");
                continue;
            }

            if (strcmp(req.cmd, "set_relay") == 0) {
                if (get_mb_state(gw) != MB_STATE_READY) {
                    fprintf(stderr, "[CMD] Modbus未就绪(state=%s)，拒绝执行 set_relay\n",
                            mb_state_str(get_mb_state(gw)));
                    publish_cmd_ack(gw, req.request_id, req.cmd,
                                    "failed", "DEVICE_OFFLINE", "modbus device not ready");
                    continue;
                }
                if (req.value == 0 || req.value == 1) {
                    int w_rc = modbus_write_register(gw->ctx, 2, (uint16_t)req.value);
                    if (w_rc != 1) {
                        fprintf(stderr, "[CMD] Modbus写继电器失败: %s\n", modbus_strerror(errno));
                        publish_cmd_ack(gw, req.request_id, req.cmd, "failed", "MODBUS_TIMEOUT", modbus_strerror(errno));
                        continue;
                    }

                    uint16_t readback = 0xFFFF;
                    int r_rc = modbus_read_registers(gw->ctx, 2, 1, &readback);
                    if (r_rc != 1) {
                        fprintf(stderr, "[CMD] 写后读回失败: %s\n", modbus_strerror(errno));
                        publish_cmd_ack(gw, req.request_id, req.cmd, "failed", "MODBUS_TIMEOUT", "readback timeout");
                        continue;
                    }

                    if (readback != (uint16_t)req.value) {
                        fprintf(stderr, "[CMD] 写后读回不一致: 期望=%d, 实际=%u\n", req.value, readback);
                        publish_cmd_ack(gw, req.request_id, req.cmd, "failed", "VERIFY_FAILED", "readback value mismatch");
                        continue;
                    }

                    printf("[CMD] 执行并读回校验成功 set_relay=%d (排队 %lld ms)\n", req.value, (long long)wait_ms);
                    publish_cmd_ack(gw, req.request_id, req.cmd, "applied", "OK", "relay updated and verified");
                } else {
                    publish_cmd_ack(gw, req.request_id, req.cmd, "rejected", "INVALID_PARAM", "value must be integer 0 or 1");
                }
            } else if (strcmp(req.cmd, "set_interval") == 0) {
                if (req.value >= MIN_INTERVAL_MS && req.value <= MAX_INTERVAL_MS) {
                    set_interval_ms(gw, req.value);
                    clock_gettime(CLOCK_MONOTONIC, &next);
                    timespec_add_ms(&next, req.value);

                    printf("[CMD] 采样间隔已更新为 %d ms\n", req.value);
                    publish_gateway_status(gw, "online", mb_state_str(get_mb_state(gw)), req.value, false);
                    publish_cmd_ack(gw, req.request_id, req.cmd, "applied", "OK", "interval updated");
                } else {
                    publish_cmd_ack(gw, req.request_id, req.cmd, "rejected", "INVALID_PARAM", "interval_ms must be in 200..60000");
                }
            } else {
                publish_cmd_ack(gw, req.request_id, req.cmd, "rejected", "UNKNOWN_CMD", "unsupported command");
            }
        }
        if (g_stop) {
            break;
        }

        clock_gettime(CLOCK_MONOTONIC, &now);
        int cur_interval_ms = get_interval_ms(gw);

        if (get_mb_state(gw) != MB_STATE_READY) {
            if (timespec_diff_ms(&now, &next_retry) >= 0) {
                set_mb_state(gw, MB_STATE_CONNECTING);
                if (modbus_connect(gw->ctx) == 0) {
                    set_mb_state(gw, MB_STATE_READY);
                    printf("[Modbus] 连接/重连成功(%s:%d, unit=%d)\n",
                           gw->cfg.modbus_host, gw->cfg.modbus_port, gw->cfg.modbus_unit_id);

                    publish_gateway_status(gw, "online", "ready", cur_interval_ms, false);
                    clock_gettime(CLOCK_MONOTONIC, &next);
                    timespec_add_ms(&next, cur_interval_ms);
                } else {
                    modbus_close(gw->ctx);
                    set_mb_state(gw, MB_STATE_DISCONNECT);
                    fprintf(stderr, "[Modbus] 连接失败(%s)，2秒后重试...\n", modbus_strerror(errno));

                    clock_gettime(CLOCK_MONOTONIC, &next_retry);
                    timespec_add_ms(&next_retry, MB_RETRY_INTERVAL_MS);
                }
            }
        } else {
            if (timespec_diff_ms(&now, &next) >= 0) {
                timespec_add_ms(&next, cur_interval_ms);
                if (timespec_diff_ms(&now, &next) >= 0) {
                    next = now;
                    timespec_add_ms(&next, cur_interval_ms);
                }

                uint16_t regs[3] = {0};
                int rc = modbus_read_registers(gw->ctx, 0, 3, regs);
                if (rc != 3) {
                    pthread_mutex_lock(&gw->cfg_mtx);
                    gw->sample_fail++;
                    pthread_mutex_unlock(&gw->cfg_mtx);
                    fprintf(stderr, "[Modbus] 读取寄存器失败(rc=%d):%s,判定断线\n", rc, modbus_strerror(errno));

                    modbus_close(gw->ctx);
                    set_mb_state(gw, MB_STATE_DISCONNECT);
                    publish_gateway_status(gw, "online", "disconnected", cur_interval_ms, false);
                    clock_gettime(CLOCK_MONOTONIC, &next_retry);
                    timespec_add_ms(&next_retry, MB_RETRY_INTERVAL_MS);
                } else {
                    pthread_mutex_lock(&gw->cfg_mtx);
                    gw->sample_ok++;
                    pthread_mutex_unlock(&gw->cfg_mtx);
                    clock_gettime(CLOCK_MONOTONIC, &now);
                    int64_t uptime_ms = timespec_diff_ms(&now, &gw->start_ts);
                    seq++;
                    uint32_t elapsed = (uint32_t)(now.tv_sec - gw->start_ts.tv_sec);
                    int16_t temp_raw_signed = (int16_t)regs[0];
                    double temperature_c = temp_raw_signed / 10.0;
                    uint16_t light_lux = regs[1];
                    uint16_t relay_state = regs[2];

                    printf("采集成功%u次 运行时间%u秒 温度:%.1f 度 | 光照:%u lx | 继电器:%u\n",
                           seq, elapsed, temperature_c, light_lux, relay_state);

                    bool pub_ok = false;
                    cJSON *root = cJSON_CreateObject();
                    if (root != NULL) {
                        cJSON_AddStringToObject(root, "device_id", gw->cfg.device_id);
                        cJSON_AddNumberToObject(root, "seq", seq);
                        cJSON_AddNumberToObject(root, "uptime_ms", (double)uptime_ms);
                        cJSON_AddNumberToObject(root, "temperature_c", temperature_c);
                        cJSON_AddNumberToObject(root, "light_lux", light_lux);
                        cJSON_AddNumberToObject(root, "relay", relay_state);
                        char *payload = cJSON_PrintUnformatted(root);
                        if (payload != NULL) {
                            int pub_rc = mosquitto_publish(gw->mosq, NULL, gw->cfg.topic_telemetry,
                                                           (int)strlen(payload), payload, 0, false);
                            if (pub_rc == MOSQ_ERR_SUCCESS) {
                                pub_ok = true;
                            } else {
                                fprintf(stderr, "[MQTT] publish error:%s\n", mosquitto_strerror(pub_rc));
                            }
                            free(payload);
                        }
                        cJSON_Delete(root);
                    }
                    if (!pub_ok) {
                        pthread_mutex_lock(&gw->cfg_mtx);
                        gw->telemetry_drop++;
                        pthread_mutex_unlock(&gw->cfg_mtx);
                    }
                    uint32_t status_bucket = elapsed / 5;
                    if (status_bucket > last_status_bucket) {
                        last_status_bucket = status_bucket;
                        publish_gateway_status(gw, "online", "ready", cur_interval_ms, false);
                    }
                }
            }
        }

        clock_gettime(CLOCK_MONOTONIC, &now);
        uint32_t total_elapsed = (uint32_t)(now.tv_sec - gw->start_ts.tv_sec);
        uint32_t stats_bucket = total_elapsed / 60;
        if (stats_bucket > last_stats_bucket) {
            last_stats_bucket = stats_bucket;
            print_gateway_stats(gw, "STATS");
        }

        struct timespec *wake_ts = (get_mb_state(gw) == MB_STATE_READY) ? &next : &next_retry;
        pthread_mutex_lock(&gw->queue.mtx);
        if (gw->queue.count == 0 && !g_stop) {
            pthread_cond_timedwait(&gw->queue.cond, &gw->queue.mtx, wake_ts);
        }
        pthread_mutex_unlock(&gw->queue.mtx);
    }
    print_gateway_stats(gw, "FINAL STATS");
    printf("设备执行线程退出，共采集%u次\n", seq);
    return NULL;
}

int main(int argc, char *argv[]) {
    const char *config_path = "./gateway.conf";
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-c") == 0) {
            if (i + 1 >= argc || argv[i + 1][0] == '\0') {
                fprintf(stderr, "用法: %s [-c <config_file>]\n", argv[0]);
                exit(EXIT_FAILURE);
            }
            config_path = argv[++i];
        } else {
            fprintf(stderr, "未知参数 '%s'。用法: %s [-c <config_file>]\n", argv[i], argv[0]);
            exit(EXIT_FAILURE);
        }
    }

    gateway_ctx_t gw;
    memset(&gw, 0, sizeof(gw));

    /* 在建连之前加载并校验配置文件，失败则非零退出 */
    if (!load_gateway_config(config_path, &gw.cfg)) {
        fprintf(stderr, "[CONFIG] 配置文件 '%s' 校验失败，网关拒绝启动。\n", config_path);
        exit(EXIT_FAILURE);
    }

    printf("[CONFIG] 加载成功 (%s): device_id=%s, modbus=%s:%d(unit=%d), mqtt=%s:%d, interval_ms=%d\n",
           config_path,
           gw.cfg.device_id,
           gw.cfg.modbus_host, gw.cfg.modbus_port, gw.cfg.modbus_unit_id,
           gw.cfg.mqtt_host, gw.cfg.mqtt_port,
           gw.cfg.interval_ms);

    struct sigaction sig;
    memset(&sig, 0, sizeof(sig));
    sig.sa_flags = 0;
    sig.sa_handler = sig_handler;
    sigemptyset(&sig.sa_mask);
    if (sigaction(SIGINT, &sig, NULL) == -1 || sigaction(SIGTERM, &sig, NULL) == -1) {
        perror("sigaction error");
        exit(EXIT_FAILURE);
    }

    gw.interval_ms = gw.cfg.interval_ms;
    gw.mb_state = MB_STATE_DISCONNECT;
    pthread_mutex_init(&gw.cfg_mtx, NULL);
    cmd_queue_init(&gw.queue);
    clock_gettime(CLOCK_MONOTONIC, &gw.start_ts);

    gw.ctx = modbus_new_tcp(gw.cfg.modbus_host, gw.cfg.modbus_port);
    if (gw.ctx == NULL) {
        fprintf(stderr, "创建Modbus上下文失败:%s\n", modbus_strerror(errno));
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    if (modbus_set_slave(gw.ctx, gw.cfg.modbus_unit_id) == -1 ||
        modbus_set_response_timeout(gw.ctx, 1, 0) == -1) {
        fprintf(stderr, "Modbus参数配置失败:%s\n", modbus_strerror(errno));
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    if (mosquitto_lib_init() != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "mosquitto_lib_init error\n");
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    gw.mosq = mosquitto_new(gw.cfg.client_id, true, &gw);
    if (!gw.mosq) {
        fprintf(stderr, "mosquitto_new error\n");
        mosquitto_lib_cleanup();
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    cJSON *root_will = cJSON_CreateObject();
    if (root_will) {
        cJSON_AddStringToObject(root_will, "gateway", "offline");
        cJSON_AddStringToObject(root_will, "modbus", "unknown");
        char *willload = cJSON_PrintUnformatted(root_will);
        if (willload) {
            mosquitto_will_set(gw.mosq, gw.cfg.topic_status, (int)strlen(willload), willload, 1, true);
            free(willload);
        }
        cJSON_Delete(root_will);
    }

    mosquitto_connect_callback_set(gw.mosq, on_connect);
    mosquitto_message_callback_set(gw.mosq, on_message);

    int mqtt_rc = mosquitto_connect(gw.mosq, gw.cfg.mqtt_host, gw.cfg.mqtt_port, 15);
    if (mqtt_rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "connect error:%s\n", mosquitto_strerror(mqtt_rc));
        mosquitto_destroy(gw.mosq);
        mosquitto_lib_cleanup();
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    mqtt_rc = mosquitto_loop_start(gw.mosq);
    if (mqtt_rc != MOSQ_ERR_SUCCESS) {
        fprintf(stderr, "start error:%s\n", mosquitto_strerror(mqtt_rc));
        mosquitto_destroy(gw.mosq);
        mosquitto_lib_cleanup();
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    pthread_t dev_tid;
    int th_rc = pthread_create(&dev_tid, NULL, device_worker_thread, &gw);
    if (th_rc != 0) {
        fprintf(stderr, "创建设备执行线程失败: %s\n", strerror(th_rc));
        mosquitto_disconnect(gw.mosq);
        mosquitto_loop_stop(gw.mosq, false);
        mosquitto_destroy(gw.mosq);
        mosquitto_lib_cleanup();
        modbus_free(gw.ctx);
        cmd_queue_destroy(&gw.queue);
        pthread_mutex_destroy(&gw.cfg_mtx);
        exit(EXIT_FAILURE);
    }

    while (!g_stop) {
        pause();
    }

    printf("\n收到退出信号,正在停止设备线程...\n");
    pthread_mutex_lock(&gw.queue.mtx);
    pthread_cond_broadcast(&gw.queue.cond);
    pthread_mutex_unlock(&gw.queue.mtx);

    pthread_join(dev_tid, NULL);

    printf("正在发布离线状态并关闭MQTT客户端...\n");
    publish_gateway_status(&gw, "offline", "unknown", 0, true);

    mosquitto_disconnect(gw.mosq);
    mosquitto_loop_stop(gw.mosq, false);
    mosquitto_destroy(gw.mosq);
    mosquitto_lib_cleanup();

    modbus_close(gw.ctx);
    modbus_free(gw.ctx);
    cmd_queue_destroy(&gw.queue);
    pthread_mutex_destroy(&gw.cfg_mtx);

    printf("网关已安全退出。\n");
    exit(EXIT_SUCCESS);
}