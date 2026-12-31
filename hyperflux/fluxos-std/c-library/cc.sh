#!/bin/sh
# Compiles C for x86_64-unknown-fluxos. The build scripts of packages with C code use
# it as their compiler, if the variable CC_x86_64_unknown_fluxos names it.
#
# Usage: cc.sh ARGS...
set -eu

include=$(cd "$(dirname "$0")" && pwd)/include

# Nothing from the host's C library, which is for another system. The host's compiler
# also says that it compiles for Linux, and packages then use what only Linux has.
# HAVE_ENDIAN_H is for packages that otherwise look for <endian.h> on systems that they
# know. Interrupts use the stack of the code that they interrupt, so there must be no
# red zone below it.
exec cc "$@" -ffreestanding -nostdinc -isystem "$include" \
    -isystem "$(cc -print-file-name=include)" \
    -U__linux__ -U__linux -Ulinux -U__gnu_linux__ -U__unix__ -U__unix -Uunix \
    -D__fluxos__ -DHAVE_ENDIAN_H \
    -mno-red-zone -fno-pic -fno-stack-protector -fcf-protection=none
