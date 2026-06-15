PYTHON ?= python3
RUNNER := scripts/run-matrix.py
OUT ?= results/latest
TARGETS ?= all
ITERATIONS ?= 10
WARMUP ?= 2
BOOT_TIMEOUT ?= 60
GUEST_MEM_MIB ?= 128
VCPUS ?= 1
COOLDOWN ?= 0.2

.PHONY: list run smoke clean

list:
	$(PYTHON) $(RUNNER) --list-targets

run:
	$(PYTHON) $(RUNNER) --targets $(TARGETS) --out $(OUT) --iterations $(ITERATIONS) --warmup $(WARMUP) --boot-timeout $(BOOT_TIMEOUT) --guest-mem-mib $(GUEST_MEM_MIB) --vcpus $(VCPUS) --cooldown $(COOLDOWN)

smoke:
	$(PYTHON) $(RUNNER) --targets cloud-hypervisor,firecracker,unikraft-kvm,unikraft-firecracker --out results/smoke --iterations 2 --warmup 0 --boot-timeout 30 --cooldown 0.1 --require-all

clean:
	rm -rf results scripts/__pycache__
