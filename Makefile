all: central tarifador estafeta

central: central.c central.h util.h
	gcc -pthread -o central central.c

tarifador: tarifador.c
	gcc -o tarifador tarifador.c
	
estafeta: estafeta.c
	gcc -o estafeta estafeta.c

clean:
	rm -f *.o central tarifador estafeta

