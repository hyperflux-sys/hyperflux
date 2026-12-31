#ifndef FLUXOS_UNISTD_H
#define FLUXOS_UNISTD_H

#include <sys/types.h>

int dup(int descriptor);
int getentropy(void *data, size_t size);

#endif
