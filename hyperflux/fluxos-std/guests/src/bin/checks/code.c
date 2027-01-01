#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <wctype.h>

#if !defined(__fluxos__) || defined(__linux__) || defined(__unix__)
#error "the compiler does not say that it compiles for FluxOS"
#endif

#define CHECK(condition) \
  if (!(condition)) return __LINE__

/* Of `before_and_after_main.rs`. The functions are not in the order in which they must run. */
void ran_before_main(int priority);

__attribute__((constructor)) static void run_last(void) { ran_before_main(0); }
__attribute__((constructor(200))) static void run_second(void) { ran_before_main(200); }
__attribute__((constructor(101))) static void run_first(void) { ran_before_main(101); }

/* Also of `before_and_after_main.rs`. They run in the opposite order. */
void ran_after_main(int priority);

__attribute__((destructor(101))) static void end_last(void) { ran_after_main(101); }
__attribute__((destructor)) static void end_first(void) { ran_after_main(0); }
__attribute__((destructor(200))) static void end_second(void) { ran_after_main(200); }

static bool is_filled(const uint8_t *block, uint8_t value, size_t size) {
  for (size_t i = 0; i < size; i++) {
    if (block[i] != value) return false;
  }
  return true;
}

static int check_memory(void) {
  uint8_t *blocks[100];
  for (size_t i = 0; i < 100; i++) {
    blocks[i] = i % 2 ? calloc(i, 7) : malloc(i * 7);
    CHECK(blocks[i] && (uintptr_t)blocks[i] % 16 == 0);
    CHECK(i % 2 == 0 || is_filled(blocks[i], 0, i * 7));
    memset(blocks[i], (int)i, i * 7);
  }
  for (size_t i = 0; i < 100; i++) {
    blocks[i] = realloc(blocks[i], i * 1000 + 1);
    CHECK(blocks[i] && is_filled(blocks[i], (uint8_t)i, i * 7));
    memset(blocks[i], (int)i + 1, i * 1000 + 1);
  }
  for (size_t i = 0; i < 100; i++) {
    CHECK(is_filled(blocks[i], (uint8_t)(i + 1), i * 1000 + 1));
    free(blocks[i]);
  }

  uint8_t *block = realloc(NULL, 8);
  CHECK(block);
  memset(block, 1, 8);
  CHECK(!realloc(block, SIZE_MAX) && !malloc(SIZE_MAX / 2) && !calloc(SIZE_MAX / 2, 4));
  CHECK(is_filled(block, 1, 8));
  free(block);
  free(NULL);
  return 0;
}

static int check_text(void) {
  const char *text = "abcabc";
  CHECK(strcmp("abc", "abc") == 0 && strcmp("abc", "abd") < 0 && strcmp("abc", "ab") > 0);
  CHECK(strcmp("\xff", "a") > 0);
  CHECK(strchr(text, 'c') == text + 2 && !strchr(text, 'x') && strchr(text, 0) == text + 6);
  CHECK(strchr("\xff", '\xff'));
  CHECK(memchr(text, 'b', 6) == text + 1 && !memchr(text, 'b', 1) && !memchr(text, 0, 6));
  return 0;
}

static int check_numbers(void) {
  char *end;
  CHECK(strtol("42", NULL, 10) == 42);
  CHECK(strtol(" \t-42x", &end, 10) == -42 && strcmp(end, "x") == 0);
  CHECK(strtol("+0x1fg", &end, 0) == 31 && strcmp(end, "g") == 0);
  CHECK(strtol("0x", &end, 16) == 0 && strcmp(end, "x") == 0);
  CHECK(strtol("018", &end, 0) == 1 && strcmp(end, "8") == 0);
  CHECK(strtol("Zz", NULL, 36) == 35 * 36 + 35);
  const char *none = " -x";
  CHECK(strtol(none, &end, 10) == 0 && end == none);

  errno = 0;
  CHECK(strtol("9223372036854775807", NULL, 10) == LONG_MAX);
  CHECK(strtol("-9223372036854775808", NULL, 10) == LONG_MIN && errno == 0);
  CHECK(strtol("9223372036854775808", &end, 10) == LONG_MAX && errno == ERANGE && !*end);
  errno = 0;
  CHECK(strtol("-9223372036854775809", NULL, 10) == LONG_MIN && errno == ERANGE);
  return 0;
}

static int compare_ints(const void *a, const void *b) {
  return *(const int *)a - *(const int *)b;
}

static int check_search(void) {
  const int items[] = {1, 3, 5, 7, 9};
  for (size_t count = 0; count <= 5; count++) {
    for (int key = 0; key <= 10; key++) {
      const int *found = bsearch(&key, items, count, sizeof(int), compare_ints);
      bool is_there = key % 2 == 1 && (size_t)key / 2 < count;
      CHECK(is_there ? found == &items[key / 2] : !found);
    }
  }
  return 0;
}

static int check_system(void) {
  const char *greeting = getenv("GREETING");
  CHECK(greeting && strcmp(greeting, "hello world") == 0);
  CHECK(getenv("GREETING") == greeting);
  CHECK(getenv("EMPTY") && !*getenv("EMPTY") && !getenv("MISSING") && !getenv("GREET"));

  uint8_t bytes[2][300] = {0};
  CHECK(getentropy(bytes[0], 299) == 0 && getentropy(bytes[1], 299) == 0);
  CHECK(memcmp(bytes[0], bytes[1], 299) != 0 && !bytes[0][299] && !bytes[1][299]);
  return 0;
}

int check_library(void) {
  assert(CHAR_BIT == 8);

  CHECK(strncmp("abc", "abd", 2) == 0);
  CHECK(strncmp("abc", "abd", 3) < 0);
  CHECK(strncmp("abc", "ab", 9) > 0);
  CHECK(strncmp("a\0b", "a\0c", 3) == 0);
  CHECK(strncmp("\xff", "a", 1) > 0);
  CHECK(strlen("four") == 4);

  CHECK(iswalpha('x') && iswalpha(0xe9) && !iswalpha('1') && !iswalpha(WINT_MAX));
  CHECK(iswalnum('x') && iswalnum('1') && !iswalnum('_'));
  CHECK(iswdigit('9') && !iswdigit('a'));
  CHECK(iswspace(' ') && iswspace('\n') && !iswspace(0) && !iswspace('x'));

  int (*const checks[])(void) = {
      check_memory, check_text, check_numbers, check_search, check_system,
  };
  for (size_t i = 0; i < sizeof(checks) / sizeof(*checks); i++) {
    int line = checks[i]();
    if (line) return line;
  }
  return 0;
}

/* Calls nothing, so a compiler that knows a red zone keeps `variables` there. */
bool keeps_variables(uint32_t rounds) {
  volatile uint32_t variables[24];
  for (uint32_t round = 0; round < rounds; round++) {
    for (uint32_t i = 0; i < 24; i++) variables[i] = round + i;
    for (uint32_t i = 0; i < 24; i++) {
      if (variables[i] != round + i) return false;
    }
  }
  return true;
}
