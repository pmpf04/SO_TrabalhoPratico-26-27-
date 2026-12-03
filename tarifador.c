#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static int write_all(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t w = write(fd, buf + sent, len - sent);
        if (w < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        sent += (size_t)w;
    }
    return 0;
}

int main(void) {
    FILE *in = fdopen(0, "r");
    if (!in) {
        perror("fdopen");
        return 1;
    }

    char linha[256];
    char origem[64];
    char destino[64];
    double peso;
    char resposta[128];

    while (fgets(linha, sizeof(linha), in) != NULL) {
        linha[strcspn(linha, "\r\n")] = '\0';

        if (sscanf(linha, "%63s %63s %lf", origem, destino, &peso) == 3) {
            double distancia = 100.0;
            double valor = peso * 2.0;
            int n = snprintf(resposta, sizeof(resposta), "%.1f %.2f\n", distancia, valor);
            if (n < 0 || write_all(1, resposta, (size_t)n) < 0) {
                perror("write");
                break;
            }
        } else {
            fprintf(stderr, "tarifador: linha ignorada (\"%s\")\n", linha);
        }
    }

    fclose(in);
    return 0;
}
