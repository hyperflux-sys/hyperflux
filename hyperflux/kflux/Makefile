# SPDX-License-Identifier: GPL-2.0-only
KDIR ?= /lib/modules/$(shell uname -r)/build
PWD := $(shell pwd)
EXTRA_CFLAGS :=

ifeq ($(TEST_MODE),1)
EXTRA_CFLAGS += -DKFLUX_TEST_MODE
endif

all:
	$(MAKE) -C $(KDIR) M=$(PWD) EXTRA_CFLAGS="$(EXTRA_CFLAGS)" modules

clean:
	$(MAKE) -C $(KDIR) M=$(PWD) clean

install:
	sudo insmod kflux.ko

uninstall:
	sudo rmmod kflux

.PHONY: all clean install uninstall
