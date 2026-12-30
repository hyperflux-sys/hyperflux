#!/bin/sh
# Compiles C for x86_64-unknown-fluxos. The build scripts of packages with C code use
# it as their compiler, if the variable CC_x86_64_unknown_fluxos names it.
#
# Usage: cc.sh ARGS...
set -eu

include=$(cd "$(dirname "$0")" && pwd)/include

# Nothing from the host's C library, which is for another system. Interrupts use the
# stack of the code that they interrupt, so there must be no red zone below it.
exec cc "$@" -ffreestanding -nostdinc -isystem "$include" \
    -isystem "$(cc -print-file-name=include)" \
    -mno-red-zone -fno-pic -fno-stack-protector -fcf-protection=none
