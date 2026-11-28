#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <errno.h>
#include <modbus.h>

int main(void)
{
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

    uint16_t regs[3]={0};
    int rc=modbus_read_registers(ctx,0,3,regs);
    if(rc != 3){
        fprintf(stderr,"读取寄存器失败(rc=%d):%s\n",rc,modbus_strerror(errno));
        modbus_close(ctx);
        modbus_free(ctx);
        exit(EXIT_FAILURE);
    }

    int16_t temp_raw_signed = (int16_t)regs[0];
    double temperature_c = temp_raw_signed / 10.0;
    uint16_t light_lux = regs[1];
    uint16_t relay_state = regs[2];

    printf("采集成功 温度:%.1f 度 | 光照:%u lx | 继电器:%u\n",temperature_c,light_lux,relay_state);

    int target_relay = 1;
    if(modbus_write_register(ctx,2,target_relay)!=1){
        fprintf(stderr,"写入继电器失败%s\n",modbus_strerror(errno));
    }
    else{
        uint16_t verify_val=0xFFFF;
        if(modbus_read_registers(ctx,2,1,&verify_val)==1 && verify_val==target_relay){
            printf("控制成功,继电器已写入%d并读回检验一致\n",target_relay);
        }
        else{
            fprintf(stderr,"控制失败,继电器读回校验不一致\n");
        }
    }

    modbus_close(ctx);
    modbus_free(ctx);
    exit(EXIT_SUCCESS);
}