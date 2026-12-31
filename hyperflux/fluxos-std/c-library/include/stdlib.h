#ifndef FLUXOS_STDLIB_H
#define FLUXOS_STDLIB_H

#include <stddef.h>

_Noreturn void abort(void);
void *calloc(size_t count, size_t size);
void free(void *pointer);
void *malloc(size_t size);
void *realloc(void *pointer, size_t size);
#define EXIT_SUCCESS 0
#define EXIT_FAILURE 1

void *bsearch(const void *key, const void *items, size_t count, size_t size,
              int (*compare)(const void *, const void *));
char *getenv(const char *name);
void qsort(void *items, size_t count, size_t size, int (*compare)(const void *, const void *));
long strtol(const char *text, char **end, int base);
unsigned long strtoul(const char *text, char **end, int base);

#endif
