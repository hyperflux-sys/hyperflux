#ifndef FLUXOS_ENDIAN_H
#define FLUXOS_ENDIAN_H

#define le16toh(x) (x)
#define be16toh(x) __builtin_bswap16(x)

#endif
