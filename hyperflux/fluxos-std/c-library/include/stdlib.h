#ifndef FLUXOS_STDLIB_H
#define FLUXOS_STDLIB_H

#include <stddef.h>

_Noreturn void abort(void);
void *calloc(size_t count, size_t size);
void free(void *pointer);
void *malloc(size_t size);
void *realloc(void *pointer, size_t size);

#endif
