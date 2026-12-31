#include <errno.h>
#include <pthread.h>
#include <stdbool.h>
#include <stdlib.h>

#define CHECK(condition) \
  if (!(condition)) return __LINE__

static pthread_once_t once = PTHREAD_ONCE_INIT;
static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
static pthread_rwlock_t rwlock = PTHREAD_RWLOCK_INITIALIZER;
static pthread_key_t key, deleted_key;

static int initializations, freed_values;
static volatile long count, left, right;

static void free_value(void *value) {
  pthread_mutex_lock(&mutex);
  freed_values += *(int *)value;
  pthread_mutex_unlock(&mutex);
  free(value);
}

static void free_deleted(void *value) {
  (void)value;
  abort();
}

static void initialize(void) {
  initializations++;
  if (pthread_key_create(&key, free_value) != 0) abort();
  if (pthread_key_create(&deleted_key, free_deleted) != 0) abort();
}

/* For one thread alone. */
int check_locks(void) {
  pthread_mutex_t m;
  CHECK(pthread_mutex_init(&m, NULL) == 0);
  CHECK(pthread_mutex_trylock(&m) == 0 && pthread_mutex_trylock(&m) == EBUSY);
  CHECK(pthread_mutex_unlock(&m) == 0 && pthread_mutex_lock(&m) == 0);
  CHECK(pthread_mutex_unlock(&m) == 0 && pthread_mutex_destroy(&m) == 0);

  pthread_rwlock_t rw;
  CHECK(pthread_rwlock_init(&rw, NULL) == 0);
  CHECK(pthread_rwlock_rdlock(&rw) == 0 && pthread_rwlock_tryrdlock(&rw) == 0);
  CHECK(pthread_rwlock_trywrlock(&rw) == EBUSY && pthread_rwlock_unlock(&rw) == 0);
  CHECK(pthread_rwlock_trywrlock(&rw) == EBUSY && pthread_rwlock_unlock(&rw) == 0);
  CHECK(pthread_rwlock_trywrlock(&rw) == 0 && pthread_rwlock_tryrdlock(&rw) == EBUSY);
  CHECK(pthread_rwlock_unlock(&rw) == 0 && pthread_rwlock_destroy(&rw) == 0);
  return 0;
}

/* For many threads at once. `yield` lets others run while this one holds a lock. */
int use_locks(int rounds, void (*yield)(void)) {
  CHECK(pthread_once(&once, initialize) == 0);

  CHECK(pthread_getspecific(key) == NULL);
  int *value = malloc(sizeof *value);
  CHECK(value);
  *value = 1;
  CHECK(pthread_setspecific(key, value) == 0);
  CHECK(pthread_setspecific(deleted_key, value) == 0);
  CHECK(pthread_setspecific(1000, value) == EINVAL);

  for (int round = 0; round < rounds; round++) {
    CHECK(pthread_mutex_lock(&mutex) == 0);
    long before = count;
    if (round % 8 == 0) yield();
    count = before + 1;
    CHECK(pthread_mutex_unlock(&mutex) == 0);

    CHECK(pthread_rwlock_wrlock(&rwlock) == 0);
    left++;
    if (round % 8 == 1) yield();
    right++;
    CHECK(pthread_rwlock_unlock(&rwlock) == 0);

    CHECK(pthread_rwlock_rdlock(&rwlock) == 0);
    long seen = left;
    if (round % 8 == 2) yield();
    CHECK(seen == left && seen == right);
    CHECK(pthread_rwlock_unlock(&rwlock) == 0);

    errno = round;
    if (round % 8 == 3) yield();
    CHECK(errno == round && pthread_getspecific(key) == value);
  }
  return 0;
}

/* Between the start and the end of all threads. */
int delete_key(void) { return pthread_key_delete(deleted_key); }

/* After all threads have ended. */
int check_results(int threads, int rounds) {
  CHECK(initializations == 1);
  CHECK(freed_values == threads);
  CHECK(count == (long)threads * rounds);
  CHECK(left == count && right == count);
  return 0;
}
