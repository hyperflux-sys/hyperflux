#include <assert.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <wctype.h>

#if !defined(__fluxos__) || defined(__linux__) || defined(__unix__)
#error "the compiler does not say that it compiles for FluxOS"
#endif

#define CHECK(condition) \
  if (!(condition)) return __LINE__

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

  return check_memory();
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
