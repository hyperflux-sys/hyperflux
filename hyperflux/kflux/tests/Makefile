# SPDX-License-Identifier: GPL-2.0-only
# Optional HLT-only cpuidle fixture for disposable debug VMs.
obj-m += idle_test.o
KDIR ?= /lib/modules/$(shell uname -r)/build

all:
	$(MAKE) -C $(KDIR) M=$(CURDIR) modules

clean:
	$(MAKE) -C $(KDIR) M=$(CURDIR) clean
