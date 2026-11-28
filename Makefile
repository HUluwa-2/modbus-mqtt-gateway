CC := arm-linux-gnueabihf-gcc
ARM_LIBS := $(HOME)/arm_libs

CFLAGS := -Wall -Wextra -std=gnu99 -I$(ARM_LIBS)/include -I$(ARM_LIBS)/include/modbus -I$(ARM_LIBS)/include/cjson
LDFLAGS := -L$(ARM_LIBS)/lib -pthread
LDLIBS := -lmodbus -lmosquitto -lcjson -pthread -lm

#mb_read_test: src/mb_read_test.c
#	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS) $(LDLIBS)

#mb_poll_test: src/mb_poll_test.c
#	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS) $(LDLIBS)

#mqtt_test: src/mqtt_test.c 
#	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS) $(LDLIBS)

#poll_mqtt_test: src/poll_mqtt_test.c 
#	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS) $(LDLIBS)

gateway: src/gateway.c 
	$(CC) $(CFLAGS) $< -o $@ $(LDFLAGS) $(LDLIBS)

.PHONY: clean
clean:
	rm -f mb_read_test mb_poll_test mqtt_test poll_mqtt_test gateway