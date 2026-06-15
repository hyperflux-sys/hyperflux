#include <stdio.h>

int main(int argc, char *argv[])
{
	(void)argc;
	(void)argv;

	puts("MEM_OVERHEAD_HELLO unikraft");
	fflush(stdout);

	for (;;) {
		__asm__ __volatile__("pause");
	}

	return 0;
}
