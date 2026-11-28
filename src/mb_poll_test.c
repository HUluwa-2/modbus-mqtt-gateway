#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <errno.h>
#include <modbus.h>
#include <time.h>
#include <string.h>
#include <signal.h>

volatile sig_atomic_t g_stop=0;

static void sig_handler(int sig){
    (void) sig;
    g_stop=1;
}

int main(void)
{
    struct sigaction sig_int;
    memset(&sig_int,0,sizeof(sig_int));
    sig_int.sa_flags=0;
    sig_int.sa_handler=sig_handler;
    sigemptyset(&sig_int.sa_mask);
    int ret=sigaction(SIGINT,&sig_int,NULL);
    if(ret==-1){
        perror("sigaction error");
        exit(EXIT_FAILURE);
    }
    ret=sigaction(SIGTERM,&sig_int,NULL);
    if(ret==-1){
        perror("sigaction error");
        exit(EXIT_FAILURE);
    }
    modbus_t *ctx=modbus_new_tcp("192.168.100.2",1502);
    if(ctx==NULL)
    {
        fprintf(stderr,"创建上下文失败:%s\n",modbus_strerror(errno));
        exit(EXIT_FAILURE);
    }

    if(modbus_set_slave(ctx,1)==-1){
        fprintf(stderr,"设置从机ID失败:%s\n",modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    if(modbus_set_response_timeout(ctx,1,0)==-1){
        fprintf(stderr,"设置超时失败:%s\n",modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    if(modbus_connect(ctx)==-1)
    {
        fprintf(stderr,"连接模拟器失败:%s\n",modbus_strerror(errno));
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }
    printf("成功连接到 Ubuntu Modbus模拟器(192.168.100.2:1502)\n");
    uint16_t seq=0;
    uint16_t elapsed=0;
    struct timespec start,next;
    clock_gettime(CLOCK_MONOTONIC,&start);
    next=start;
    while(!g_stop){
        next.tv_sec +=1;
        clock_nanosleep(CLOCK_MONOTONIC,TIMER_ABSTIME,&next,NULL);
        if(g_stop){
            break;
        }
        uint16_t regs[3]={0};
        int rc=modbus_read_registers(ctx,0,3,regs);
        if(rc != 3){
            fprintf(stderr,"读取寄存器失败(rc=%d):%s\n",rc,modbus_strerror(errno));
            continue;
        }
        seq++;
        elapsed = next.tv_sec-start.tv_sec;
        int16_t temp_raw_signed = (int16_t)regs[0];
        double temperature_c = temp_raw_signed / 10.0;
        uint16_t light_lux = regs[1];
        uint16_t relay_state = regs[2];

        printf("采集成功%u次 运行时间%u秒 温度:%.1f 度 | 光照:%u lx | 继电器:%u\n",seq,elapsed,temperature_c,light_lux,relay_state);
    }
    printf("共采集%d次\n",seq);
    modbus_close(ctx);
    modbus_free(ctx);
    exit(EXIT_SUCCESS);
}