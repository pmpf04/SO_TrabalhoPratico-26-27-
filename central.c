#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/wait.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <pthread.h>
#include <errno.h>

#include "central.h"
typedef struct {
    int fd_pipe;
    int stop;
    Estatisticas *stats;
    pthread_mutex_t mutex;
} TDADOS;

int central_ativa = 1;

void acorda_thread(int sig) {
    (void)sig;
}
//funcao thread
void *tarefa_ler_pipe(void *dados) {
    TDADOS *pdados = (TDADOS *) dados;
    char buffer[256];

    while (1) {
        pthread_mutex_lock(&pdados->mutex);
        int parar = (pdados->stop == 0 || !central_ativa);
        pthread_mutex_unlock(&pdados->mutex);

        if (parar) {
            break;
        }

        ssize_t n = read(pdados->fd_pipe, buffer, sizeof(buffer) - 1);
        if (n > 0) {
            buffer[n] = '\0';

            pthread_mutex_lock(&pdados->mutex);
            printf("\n[CENTRAL_PIPE] Recebido: %s\n", buffer);
            fflush(stdout);
            pthread_mutex_unlock(&pdados->mutex);
        } else if (n == 0) {
            break;
        } else {
            if (errno == EINTR) {
                continue;
            }
            perror("Erro ao ler do CENTRAL_PIPE");
            break;
        }
    }

    pthread_exit(NULL);
}


void tratador_sinais(int sig) {
    if (sig == SIGINT) {
        write(STDOUT_FILENO, "\nEncerramento do programa.\n", 27);
        central_ativa = 0;
    }
}

int carregar_config_central(int argc, char *argv[], ConfigCentral *config){
    char *valor;
    int i;

    /* Valores por omissao */
    config->max_estafetas = MAXESTAFETAS_DEFAULT;
    config->prazo_aceitacao = PRAZOACEITA_DEFAULT;
    strcpy(config->bindir, BINDIR_DEFAULT);

    /* Variaveis de ambiente */
    valor = getenv("MAXESTAFETAS");
    if (valor != NULL)
        config->max_estafetas = atoi(valor);

    valor = getenv("PRAZOACEITA");
    if (valor != NULL)
        config->prazo_aceitacao = atoi(valor);

    valor = getenv("BINDIR");
    if (valor != NULL)
        strcpy(config->bindir, valor);

    valor = getenv("CENTRAL_PIPE");
    if (valor == NULL || valor[0] == '\0') {
        printf("Erro: CENTRAL_PIPE nao definida!\n");
        return -1;
    }

    strcpy(config->central_pipe, valor);

    /* Argumentos opcionais */
    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-m") == 0 && i + 1 < argc) {
            config->max_estafetas = atoi(argv[i + 1]);
            i++;
        }
        else if (strcmp(argv[i], "-p") == 0 && i + 1 < argc) {
            config->prazo_aceitacao = atoi(argv[i + 1]);
            i++;
        }
        else {
            printf("Argumento invalido: %s\n", argv[i]);
            return -1;
        }
    }

    /* Validacao dos valores */
    if (config->max_estafetas <= 0 ||
        config->max_estafetas > MAX_ESTAFETAS ||
        config->prazo_aceitacao <= 0) {
        printf("Erro: parametros invalidos!\n");
        return -1;
    }
    return 0;
}

void mostrar_stats(Estatisticas *stats) {
    printf("\n--- Estatisticas ---\n");
    printf("Pedidos recebidos: %d\n", stats->pedidos_recebidos);
    printf("Pedidos atribuidos: %d\n", stats->pedidos_atribuidos);
    printf("Pedidos concluidos: %d\n", stats->pedidos_concluidos);
    printf("Pedidos expirados: %d\n", stats->pedidos_expirados);
    printf("Pedidos perdidos: %d\n", stats->pedidos_perdidos);
    printf("Valor total: %.2f euros\n", stats->valor_total);
}

void consultar_tarifador(Pedido *pedido, int canal_ct[2], int canal_tc[2]) {
    char str[100];
    int tamanho = sprintf(str, "%s %s %.2f\n",
                          pedido->origem,
                          pedido->destino,
                          pedido->peso);

    int nbytes = write(canal_ct[1], str, tamanho);
    if (nbytes == -1) {
        perror("Erro na escrita");
        return;
    }
    int n = read(canal_tc[0], str, sizeof(str) - 1);
    if (n <= 0) {
        perror("Erro na leitura do tarifador");
        return;
    }
    str[n] = '\0';
    sscanf(str, "%f %f", &pedido->distancia, &pedido->valor);
    printf("Distancia: %.2f km\n", pedido->distancia);
    printf("Valor: %.2f euros\n", pedido->valor);
}

void ler_comandos(Estatisticas *stats, int canal_ct[2], int canal_tc[2]) {
    char linha[128];
    char comando[20];
    char origem[16];
    char destino[16];
    float peso;

    while (central_ativa) {
        printf("\ncentral> ");
        if (fgets(linha, sizeof(linha), stdin) == NULL) {
            break;
        }
        comando[0] = '\0';
        int args_lidos = sscanf(linha, "%19s %15s %15s %f",
                                comando, origem, destino, &peso);

        if (args_lidos <= 0) {
            continue;
        }
        
        if (strcmp(comando, "pedido") == 0) {
            if (args_lidos == 4) {
                Pedido pedido;
                strcpy(pedido.origem, origem);
                strcpy(pedido.destino, destino);
                pedido.peso = peso;
                consultar_tarifador(&pedido, canal_ct, canal_tc);

            } else {
                printf("Erro: Argumentos invalidos.\n");
                printf("Uso: pedido <origem> <destino> <peso>\n");
            }
        }
        else if (strcmp(comando, "stats") == 0) {
            if (args_lidos == 1) {
                mostrar_stats(stats);
            } else {
                printf("Erro: O comando 'stats' nao recebe parametros.\n");
            }
        }
	else if (strcmp(comando, "pedidos") == 0) {
            if (args_lidos == 1) {
                printf("Validação correta. A listar pedidos por atribuir e em curso...\n");
            } else {
                printf("Erro: O comando 'pedidos' nao recebe parametros.\n");
            }
        }
        else if (strcmp(comando, "encerra") == 0) {
            if (args_lidos == 1) {
                printf("A iniciar encerramento da central...\n");
                central_ativa = 0;
            } else {
                printf("Erro: O comando 'encerra' nao recebe parametros.\n");
            }
        }
        else if (strcmp(comando, "estafetas") == 0) {
            if (args_lidos == 1) {
                printf("Validação OK: A listar estafetas...\n");
            } else {
                printf("Erro: O comando 'estafetas' nao recebe parametros.\n");
            }
        }
        else if (strcmp(comando, "prazo") == 0) {
            if (args_lidos == 2) {
                int novo_prazo = atoi(origem); 
                if (novo_prazo > 0) {
                    printf("Validação OK: Prazo alterado para %d segundos.\n", novo_prazo);
                    
                } else {
                    printf("Erro: O prazo tem de ser um numero inteiro positivo.\n");
                }
            } else {
                printf("Erro: Argumentos invalidos.\nUso: prazo <n>\n");
            }
        }
        else {
            printf("Erro: Comando desconhecido ('%s').\n", comando);
        }
    }
}

int main(int argc, char *argv[]) {
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    sa.sa_handler = tratador_sinais;
    sa.sa_flags = 0;
    sigemptyset(&sa.sa_mask);

    if (sigaction(SIGINT, &sa, NULL) == -1) {
        perror("Erro ao configurar sinais");
        return 1;
    }

    /* Handler para acordar a thread bloqueada em read() no encerramento */
    struct sigaction sa_usr;
    sa_usr.sa_handler = acorda_thread;
    sa_usr.sa_flags = 0;
    sigemptyset(&sa_usr.sa_mask);
    if (sigaction(SIGUSR1, &sa_usr, NULL) == -1) {
        perror("Erro ao configurar SIGUSR1");
        return 1;
    }

    // ficheiro tmp
    if (access("/tmp/central_so.lock", F_OK) == 0) {
        printf("Erro: A Central já se encontra em execução!\n");
        return 1; // Sai imediatamente se o ficheiro já existir
    }

    // Como não existe, cria o ficheiro (assinalando que a central está ativa)
    int fd_lock = open("/tmp/central_so.lock", O_CREAT | O_WRONLY, 0600);
    if (fd_lock == -1) {
        perror("Erro ao criar ficheiro de lock");
        return 1;
    }

    ConfigCentral config;
    Estatisticas stats = {0};
    if (carregar_config_central(argc, argv, &config) == -1) {
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    /* Criacao e abertura do named pipe principal */
    if (mkfifo(config.central_pipe, 0666) == -1) {
        perror("Erro ao criar CENTRAL_PIPE");
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    int fd_central_pipe = open(config.central_pipe, O_RDWR);
    if (fd_central_pipe == -1) {
        perror("Erro ao abrir CENTRAL_PIPE");
        unlink(config.central_pipe);
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    printf("Maximo estafetas: %d\n", config.max_estafetas);
    printf("Prazo aceitacao: %d\n", config.prazo_aceitacao);
    printf("BINDIR: %s\n", config.bindir);
    printf("CENTRAL_PIPE: %s\n", config.central_pipe);

    int canal_ct[2];
    if (pipe(canal_ct) == -1) {
        perror("Erro na criacao do pipe");
        close(fd_central_pipe);
        unlink(config.central_pipe);
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    int canal_tc[2];
    if (pipe(canal_tc) == -1) {
        perror("Erro na criacao do pipe");
        close(canal_ct[0]);
        close(canal_ct[1]);
        close(fd_central_pipe);
        unlink(config.central_pipe);
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    pid_t pid = fork();

    if (pid == -1) {
        perror("Erro no fork");
        close(canal_ct[0]);
        close(canal_ct[1]);
        close(canal_tc[0]);
        close(canal_tc[1]);
        close(fd_central_pipe);
        unlink(config.central_pipe);
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    if (pid == 0) {
        close(canal_ct[1]);
        close(canal_tc[0]);
        close(fd_central_pipe);
        close(fd_lock);

        dup2(canal_ct[0], STDIN_FILENO);
        dup2(canal_tc[1], STDOUT_FILENO);

        close(canal_ct[0]);
        close(canal_tc[1]);

        char caminho_tarifador[512];
        strcpy(caminho_tarifador, config.bindir);
        strcat(caminho_tarifador, "/tarifador");
        execl(caminho_tarifador, "tarifador", NULL);

        perror("Erro no exec");
        exit(1);
    }

    close(canal_ct[0]);
    close(canal_tc[1]);

    /* Inicializacao dos dados e criacao da thread de leitura do CENTRAL_PIPE */
    TDADOS dados_pipe;
    dados_pipe.fd_pipe = fd_central_pipe;
    dados_pipe.stop = 1;
    dados_pipe.stats = &stats;
    pthread_mutex_init(&dados_pipe.mutex, NULL);

    pthread_t t_pipe;
    if (pthread_create(&t_pipe, NULL, tarefa_ler_pipe, &dados_pipe) != 0) {
        perror("Erro ao criar thread");
        pthread_mutex_destroy(&dados_pipe.mutex);
        close(canal_ct[1]);
        close(canal_tc[0]);
        waitpid(pid, NULL, 0);
        close(fd_central_pipe);
        unlink(config.central_pipe);
        close(fd_lock);
        unlink("/tmp/central_so.lock");
        return 1;
    }

    ler_comandos(&stats, canal_ct, canal_tc);

    /* Encerramento ordenado da thread de leitura */
    pthread_mutex_lock(&dados_pipe.mutex);
    dados_pipe.stop = 0;
    pthread_mutex_unlock(&dados_pipe.mutex);

    pthread_kill(t_pipe, SIGUSR1);
    pthread_join(t_pipe, NULL);
    pthread_mutex_destroy(&dados_pipe.mutex);

    close(canal_ct[1]);
    close(canal_tc[0]);

    int retProc;
    waitpid(pid, &retProc, 0);

    /* Remover o named pipe principal */
    close(fd_central_pipe);
    unlink(config.central_pipe);

    // apagar o ficheiro tmp
    close(fd_lock);
    unlink("/tmp/central_so.lock");

    printf("Central encerrada.\n");

    return 0;
} // export CENTRAL_PIPE="/tmp/central_pipe" para testar








