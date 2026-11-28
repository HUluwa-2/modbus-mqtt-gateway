#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <mosquitto.h>

void on_connect(struct mosquitto *mosq,void *obj,int rc){
    (void)obj;
    if(rc==0){
        printf("[MQTT]连接Broker成功\n");
        int ret = mosquitto_subscribe(mosq,NULL,"edge/gw001/cmd",1);
        if(ret != MOSQ_ERR_SUCCESS){
            fprintf(stderr,"[MQTT]订阅失败:%s\n",mosquitto_strerror(ret));
        }
    }
    else{
        fprintf(stderr,"[MQTT] 连接被拒绝:%s\n",mosquitto_connack_string(rc));
    }
}

void on_message(struct mosquitto *mosq,void *obj,const struct mosquitto_message *msg){
    (void)mosq;
    (void)obj;
    if(msg->payloadlen > 0){
        printf("收到消息 主题:%s 内容: %.*s\n",msg->topic,msg->payloadlen,(char *)msg->payload);
    }
    else{
        printf("收到消息 主题:%s 内容为空\n",msg->topic);
    }
}

int main(void){
    struct mosquitto *mosq = NULL;
    int rc;
    if(mosquitto_lib_init()!=MOSQ_ERR_SUCCESS){
        fprintf(stderr,"mosquitto_lib_init error\n");
        exit(EXIT_FAILURE);
    }

    mosq=mosquitto_new("gateway-gw001",true,NULL);
    if(!mosq){
        fprintf(stderr,"mosquitto_new error\n");
        exit(EXIT_FAILURE);
    }

    mosquitto_connect_callback_set(mosq,on_connect);
    mosquitto_message_callback_set(mosq,on_message);

    rc=mosquitto_connect(mosq,"192.168.100.2",1883,15);
    if(rc!=MOSQ_ERR_SUCCESS)
    {
        fprintf(stderr,"connect error:%s\n",mosquitto_strerror(rc));
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        exit(EXIT_FAILURE);
    }

    rc=mosquitto_loop_start(mosq);
    if(rc!=MOSQ_ERR_SUCCESS){
        fprintf(stderr,"start error:%s\n",mosquitto_strerror(rc));
        mosquitto_destroy(mosq);
        mosquitto_lib_cleanup();
        exit(EXIT_FAILURE);
    }

    char payload[64];
    for(int i=0;i<5;i++){
        snprintf(payload,sizeof(payload),"hello %d",i);

        rc=mosquitto_publish(mosq,NULL,"edge/gw001/telemetry",strlen(payload),payload,0,false);
        if(rc!=MOSQ_ERR_SUCCESS){
            fprintf(stderr,"publish error:%s\n",mosquitto_strerror(rc));
        }
        else{
            printf("发送成功:%s\n",payload);
        }
        sleep(2);
    }
    printf("正在关闭MQTT客户端\n");
    mosquitto_disconnect(mosq);
    mosquitto_loop_stop(mosq,false);
    mosquitto_destroy(mosq);
    mosquitto_lib_cleanup();
    exit(EXIT_SUCCESS);
}
