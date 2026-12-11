#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "util.h"

#define INTMIN_DEFAULT 2
#define INTMAX_DEFAULT 10

static volatile sig_atomic_t gerador_ativo = 1;

static const char *LOCAIS[] = {
    "parque_manuel",
    "hospital_covoes",
    "estadio",
    "farmacia_lopes",
    "talho_central",
    "av_dias_silva",
    "mercado_d_pedro",
    "praca_republica"
};

static const int NUM_LOCAIS = sizeof(LOCAIS) / sizeof(LOCAIS[0]);

static void tratador_sinal_gerador(int sig) {
    (void)sig;
    gerador_ativo = 0;
}

static int parse_int_positivo(const char *str, long *out) {
    if (str == NULL || str[0] == '\0') {
        return -1;
    }
    char *endptr = NULL;
    errno = 0;
    long val = strtol(str, &endptr, 10);
    if (errno != 0 || endptr == str || *endptr != '\0' || val <= 0) {
        return -1;
    }
    *out = val;
    return 0;
}

static int write_all(int fd, const char *buf, size_t len) {
    size_t sent = 0;
    while (sent < len && gerador_ativo) {
        ssize_t w = write(fd, buf + sent, len - sent);
        if (w < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        sent += (size_t)w;
    }
    return gerador_ativo ? 0 : -1;
}

int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "uso: %s <o-meu-id>\n", argv[0]);
        return 1;
    }

    long id_gerador = 0;
    if (parse_int_positivo(argv[1], &id_gerador) != 0) {
        fprintf(stderr, "gerador: o-meu-id tem de ser um inteiro positivo\n");
        return 1;
    }

    const char *central_pipe = getenv("CENTRAL_PIPE");
    if (central_pipe == NULL || central_pipe[0] == '\0') {
        fprintf(stderr, "gerador: a variavel de ambiente CENTRAL_PIPE nao esta definida\n");
        return 1;
    }

    long int_min = INTMIN_DEFAULT;
    long int_max = INTMAX_DEFAULT;

    const char *env_min = getenv("INTMIN");
    if (env_min != NULL && env_min[0] != '\0') {
        if (parse_int_positivo(env_min, &int_min) != 0) {
            fprintf(stderr, "gerador: INTMIN invalido\n");
            return 1;
        }
    }

    const char *env_max = getenv("INTMAX");
    if (env_max != NULL && env_max[0] != '\0') {
        if (parse_int_positivo(env_max, &int_max) != 0) {
            fprintf(stderr, "gerador: INTMAX invalido\n");
            return 1;
        }
    }

    if (int_max < int_min) {
        fprintf(stderr, "gerador: INTMAX (%ld) nao pode ser menor que INTMIN (%ld)\n",
                int_max, int_min);
        return 1;
    }

    int fd_teste = open(central_pipe, O_WRONLY | O_NONBLOCK);
    if (fd_teste < 0) {
        if (errno == ENXIO) {
            fprintf(stderr, "gerador: a central nao esta a correr\n");
        } else {
            fprintf(stderr, "gerador: nao consegui abrir %s: %s\n",
                    central_pipe, strerror(errno));
        }
        return 1;
    }
    close(fd_teste);

    pid_t pid = fork();
    if (pid < 0) {
        fprintf(stderr, "gerador: fork falhou: %s\n", strerror(errno));
        return 1;
    }

    if (pid > 0) {
        printf("gerador %ld a correr em background, pid %ld (intervalo %ld-%lds, pipe %s)\n",
               id_gerador, (long)pid, int_min, int_max, central_pipe);
        return 0;
    }

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = tratador_sinal_gerador;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    srand((unsigned int)(time(NULL) ^ (unsigned int)getpid()));

    long seq = 1;
    long amplitude = int_max - int_min + 1;

    while (gerador_ativo) {
        long espera = int_min + (rand() % amplitude);
        unsigned int restante = (unsigned int)espera;
        while (restante > 0 && gerador_ativo) {
            restante = sleep(restante);
        }
        if (!gerador_ativo) {
            break;
        }

        int idx_origem = rand() % NUM_LOCAIS;
        int idx_destino = rand() % NUM_LOCAIS;
        if (idx_destino == idx_origem) {
            idx_destino = (idx_origem + 1) % NUM_LOCAIS;
        }

        const char *origem = LOCAIS[idx_origem];
        const char *destino = LOCAIS[idx_destino];

        if (strlen(origem) >= TAM_LOCAL || strlen(destino) >= TAM_LOCAL) {
            continue;
        }

        double peso = (double)(1 + rand() % 80) / 10.0;
        long id_pedido = id_gerador * 1000 + seq;
        seq++;

        char linha[256];
        int n = snprintf(linha, sizeof(linha), "pedido|%ld %s %s %.1f\n",
                         id_pedido, origem, destino, peso);
        if (n < 0 || (size_t)n >= sizeof(linha)) {
            continue;
        }

        int fd = open(central_pipe, O_WRONLY);
        if (fd < 0) {
            if (gerador_ativo) {
                fprintf(stderr, "gerador: a central desapareceu; a terminar\n");
            }
            break;
        }

        if (write_all(fd, linha, (size_t)n) < 0) {
            if (!gerador_ativo) {
                close(fd);
                break;
            }
            if (errno == EPIPE) {
                fprintf(stderr, "gerador: a central desapareceu; a terminar\n");
            } else {
                fprintf(stderr, "gerador: erro ao escrever: %s\n", strerror(errno));
            }
            close(fd);
            break;
        }

        close(fd);
    }

    return 0;
}

