#ifndef FLUXOS_WCTYPE_H
#define FLUXOS_WCTYPE_H

typedef unsigned int wint_t;

/* Of Unicode characters, whatever the locale. */
int iswalnum(wint_t c);
int iswalpha(wint_t c);
int iswdigit(wint_t c);
int iswspace(wint_t c);

#endif
