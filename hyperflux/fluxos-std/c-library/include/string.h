#ifndef FLUXOS_STRING_H
#define FLUXOS_STRING_H

#include <stddef.h>

int memcmp(const void *a, const void *b, size_t size);
void *memcpy(void *restrict target, const void *restrict source, size_t size);
void *memmove(void *target, const void *source, size_t size);
void *memset(void *target, int c, size_t size);
size_t strlen(const char *text);
int strncmp(const char *a, const char *b, size_t size);
void *memchr(const void *data, int c, size_t size);
char *strchr(const char *text, int c);
int strcmp(const char *a, const char *b);
char *strerror(int error);
char *strrchr(const char *text, int c);
char *strstr(const char *text, const char *part);

#endif
