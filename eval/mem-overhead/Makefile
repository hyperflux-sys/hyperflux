PYTHON ?= python3
RUNNER := scripts/run-matrix.py
OUT ?= results/latest
TARGETS ?= all
SAMPLES ?= 7
INTERVAL ?= 0.5
STEADY_WAIT ?= 1.0
BOOT_TIMEOUT ?= 30
GUEST_MEM_MIB ?= 128
VCPUS ?= 1

.PHONY: list build run smoke clean

list:
	$(PYTHON) $(RUNNER) --list-targets

build:
	$(PYTHON) $(RUNNER) --targets $(TARGETS) --out $(OUT) --build --samples 1 --interval 0.1 --steady-wait 0.1

run:
	$(PYTHON) $(RUNNER) --targets $(TARGETS) --out $(OUT) --samples $(SAMPLES) --interval $(INTERVAL) --steady-wait $(STEADY_WAIT) --boot-timeout $(BOOT_TIMEOUT) --guest-mem-mib $(GUEST_MEM_MIB) --vcpus $(VCPUS)

smoke:
	$(PYTHON) $(RUNNER) --targets cloud-hypervisor,firecracker,hyperflux,unikraft-kvm,unikraft-firecracker --out results/smoke --build --samples 2 --interval 0.2 --steady-wait 0.3 --boot-timeout 20 --require-all

clean:
	rm -rf results scripts/__pycache__
