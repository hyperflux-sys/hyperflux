#undef assert
#ifdef NDEBUG
#define assert(condition) ((void)0)
#else
#define assert(condition) \
  ((condition) ? (void)0 : fluxos_assertion_failed(#condition, __FILE__, __LINE__))
#endif

#ifndef FLUXOS_ASSERT_H
#define FLUXOS_ASSERT_H

_Noreturn void fluxos_assertion_failed(const char *condition, const char *file, int line);

#ifndef static_assert
#define static_assert _Static_assert
#endif

#endif
