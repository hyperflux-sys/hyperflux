#ifndef FLUXOS_SYS_TYPES_H
#define FLUXOS_SYS_TYPES_H

#include <stddef.h>
#include <stdint.h>

typedef long off_t;
typedef ptrdiff_t ssize_t;
typedef int64_t time_t;

/* `src/pthread.rs` allocates what they stand for. */
typedef struct { void *object; } pthread_mutex_t;
typedef struct { void *object; } pthread_rwlock_t;
typedef struct { void *object; } pthread_once_t;
typedef unsigned int pthread_key_t;

#endif
