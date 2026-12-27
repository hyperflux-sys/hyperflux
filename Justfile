# `just` lists the groups, `just --list GROUP` the commands in one, and
# `just GROUP` runs its first command. Needs just 1.31 or newer.
#
# Each group is a file next to what it runs. Add a command only if people run it
# often and it has few options; otherwise document the script itself.

[private]
default:
  @just --list --unsorted

# Check what this machine lacks, or install it
mod setup 'hyperflux/setup.just'

# Host programs, example guests, kernel module, DPDK
mod build 'hyperflux/build.just'

# `just test` runs everything that needs only /dev/kvm
mod test 'hyperflux/test.just'

# Load and unload a test build of the kernel module
mod kflux 'hyperflux/kflux/mod.just'

# Core moves, networking, CPU hotplug
mod bench 'bench/mod.just'
