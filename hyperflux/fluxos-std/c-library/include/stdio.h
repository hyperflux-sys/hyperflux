#ifndef FLUXOS_STDIO_H
#define FLUXOS_STDIO_H

#include <stdarg.h>
#include <stddef.h>

typedef struct FILE FILE;
extern FILE *const stderr;

int fclose(FILE *stream);
FILE *fdopen(int descriptor, const char *mode);
int fprintf(FILE *stream, const char *format, ...);
int fputc(int c, FILE *stream);
int fputs(const char *text, FILE *stream);
int snprintf(char *buffer, size_t size, const char *format, ...);
int vsnprintf(char *buffer, size_t size, const char *format, va_list arguments);
int feof(FILE *stream);
int ferror(FILE *stream);
int fflush(FILE *stream);
char *fgets(char *buffer, int size, FILE *stream);
FILE *fopen(const char *path, const char *mode);
size_t fread(void *data, size_t size, size_t count, FILE *stream);
size_t fwrite(const void *data, size_t size, size_t count, FILE *stream);
int sscanf(const char *text, const char *format, ...);

#endif
