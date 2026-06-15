PYTHON ?= python3
RUNNER := scripts/run-matrix.py
OUT ?= results/latest
TARGETS ?= all
ITERATIONS ?= 10
WARMUP ?= 2
PRIME ?= 3
BOOT_TIMEOUT ?= 60
GUEST_MEM_MIB ?= 128
VCPUS ?= 1
COOLDOWN ?= 0.2
CH_RESTORE_MODE ?= copy

.PHONY: list build run smoke clean

list:
	$(PYTHON) $(RUNNER) --list-targets

build:
	$(PYTHON) $(RUNNER) --targets $(TARGETS) --out $(OUT) --build --iterations 2 --warmup 1 --prime $(PRIME) --boot-timeout $(BOOT_TIMEOUT)

run:
	$(PYTHON) $(RUNNER) --targets $(TARGETS) --out $(OUT) --iterations $(ITERATIONS) --warmup $(WARMUP) --prime $(PRIME) --boot-timeout $(BOOT_TIMEOUT) --guest-mem-mib $(GUEST_MEM_MIB) --vcpus $(VCPUS) --cooldown $(COOLDOWN) --ch-restore-mode $(CH_RESTORE_MODE)

smoke:
	$(PYTHON) $(RUNNER) --targets hyperlight,dandelion,firecracker,cloud-hypervisor --out results/smoke --build --iterations 3 --warmup 1 --prime 1 --boot-timeout 60 --cooldown 0.1 --require-all

clean:
	rm -rf results scripts/__pycache__
