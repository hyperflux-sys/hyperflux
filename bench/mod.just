# The larger experiments have scripts of their own; see README.md here and
# ../eval/README.md.

set shell := ["bash", "-euo", "pipefail", "-c"]
set positional-arguments

# Networking; `just bench packet --help` lists the variants
packet *args:
  @../eval/packet-net/run.sh "$@"

# Take a core from a VM and give it back (kFlux)
core-realloc:
  core-realloc/hyperflux-core-alloc.sh

# Move a core from one VM to another (kFlux)
core-transfer:
  core-realloc/hyperflux-cross-vm.sh

# CPU hotplug in Cloud Hypervisor, for comparison
hotplug-cloud-hypervisor:
  core-realloc/cloud-hypervisor-hotplug.sh

# CPU hotplug in Kata, for comparison; KATA_BACKEND selects the hypervisor
hotplug-kata:
  core-realloc/kata-hotplug.sh

# Install Cloud Hypervisor in /opt
install-cloud-hypervisor:
  core-realloc/install-cloud-hypervisor.sh

# Install Kata in /opt; INSTALL_KATA_RS=1 adds its Rust runtime
install-kata:
  core-realloc/install-kata.sh
