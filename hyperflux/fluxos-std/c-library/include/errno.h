#ifndef FLUXOS_ERRNO_H
#define FLUXOS_ERRNO_H

int *fluxos_errno(void);
#define errno (*fluxos_errno())

/* The numbers of Linux. */
#define EINTR 4
#define ENOMEM 12
#define EBUSY 16
#define EINVAL 22
#define ERANGE 34
#define EDEADLK 35

#endif
