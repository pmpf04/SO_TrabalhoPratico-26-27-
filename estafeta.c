
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "estafeta.h"
#include <unistd.h>
#include <fcntl.h>
#include "util.h"
#include <sys/stat.h>
#include <errno.h>
#include <sys/select.h>

int ler_exatamente(int fd, void *buffer, int tamanho) {
    int total = 0;
    int n;

    while (total < tamanho) {
        n = read(fd, (char *)buffer + total, tamanho - total);

        if (n <= 0) {
            if (n == -1 && errno == EINTR)
                continue;

            return -1;
        }

        total += n;
    }

    return total;
}

int carregar_config_estafeta(int argc, char *argv[], ConfigEstafeta *config) {

    if (argc != 2) {
        printf("Utilizacao: ./estafeta <username>\n");
        return -1;
    }

    if (strlen(argv[1]) >= TAM_USERNAME) {
        printf("Erro: username demasiado comprido!\n");
        return -1;
    }

    strcpy(config->username, argv[1]);

    return 0;
}

int registar_estafeta(ConfigEstafeta *config,
                      int *fd_central_para_estafeta,
                      int *fd_estafeta_para_central) {

    int fd;
    char *central_pipe;
    MensagemRegistoEst mensagem = {0};
    MensagemResposta resposta;

    *fd_central_para_estafeta = -1;
    *fd_estafeta_para_central = -1;

    central_pipe = getenv("CENTRAL_PIPE");

    if (central_pipe == NULL || strlen(central_pipe) == 0) {
        printf("Erro: CENTRAL_PIPE nao definida!\n");
        return -1;
    }

    strcpy(mensagem.tipo, MSG_REGISTO_EST);
    strcpy(mensagem.username, config->username);

    snprintf(mensagem.pipe_central_para_estafeta,
             TAM_NOME_PIPE, "/tmp/estafeta_%d_c", getpid());

    snprintf(mensagem.pipe_estafeta_para_central,
             TAM_NOME_PIPE, "/tmp/estafeta_%d_e", getpid());

    if (mkfifo(mensagem.pipe_central_para_estafeta, 0666) == -1) {
        perror("Erro ao criar FIFO central-estafeta");
        return -1;
    }

    if (mkfifo(mensagem.pipe_estafeta_para_central, 0666) == -1) {
        perror("Erro ao criar FIFO estafeta-central");
        unlink(mensagem.pipe_central_para_estafeta);
        return -1;
    }

    /* Enviar mensagem de registo para a central */
    fd = open(central_pipe, O_WRONLY);

    if (fd == -1) {
        perror("Erro ao abrir CENTRAL_PIPE");
        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);
        return -1;
    }

    if (write(fd, &mensagem, sizeof(mensagem)) != sizeof(mensagem)) {
        perror("Erro ao enviar registo");
        close(fd);
        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);
        return -1;
    }

    close(fd);

    printf("Pedido de registo enviado ao central.\n");

    /* Abrir FIFO estafeta-central */
    *fd_estafeta_para_central =
        open(mensagem.pipe_estafeta_para_central, O_WRONLY);

    if (*fd_estafeta_para_central == -1) {
        perror("Erro ao abrir FIFO estafeta-central");
        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);
        return -1;
    }

    /* Abrir FIFO central-estafeta */
    *fd_central_para_estafeta =
        open(mensagem.pipe_central_para_estafeta, O_RDONLY);

    if (*fd_central_para_estafeta == -1) {
        perror("Erro ao abrir FIFO central-estafeta");
        close(*fd_estafeta_para_central);
        *fd_estafeta_para_central = -1;
        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);
        return -1;
    }

    /* Receber resposta do central */
    if (ler_exatamente(*fd_central_para_estafeta,
                       &resposta, sizeof(resposta)) == -1) {

        printf("Erro ao receber resposta do central!\n");

        close(*fd_central_para_estafeta);
        close(*fd_estafeta_para_central);

        *fd_central_para_estafeta = -1;
        *fd_estafeta_para_central = -1;

        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);

        return -1;
    }

    if (strcmp(resposta.tipo, MSG_RES_REGISTO) != 0) {
        printf("Resposta desconhecida do central!\n");

        close(*fd_central_para_estafeta);
        close(*fd_estafeta_para_central);

        *fd_central_para_estafeta = -1;
        *fd_estafeta_para_central = -1;

        unlink(mensagem.pipe_central_para_estafeta);
        unlink(mensagem.pipe_estafeta_para_central);

        return -1;
    }

    if (resposta.resultado == REGISTO_ACEITE) {
        printf("Registo aceite!\n");
        return 0;
    }

    if (resposta.resultado == REGISTO_NOME_EXISTENTE) {
        printf("Erro: username ja existente!\n");
    }
    else if (resposta.resultado == REGISTO_SEM_VAGAS) {
        printf("Erro: limite de estafetas atingido!\n");
    }

    close(*fd_central_para_estafeta);
    close(*fd_estafeta_para_central);

    *fd_central_para_estafeta = -1;
    *fd_estafeta_para_central = -1;

    unlink(mensagem.pipe_central_para_estafeta);
    unlink(mensagem.pipe_estafeta_para_central);

    return -1;
}

int enviar_mensagem(int fd, void *mensagem, int tamanho) {

    if (write(fd, mensagem, tamanho) != tamanho) {
        perror("Erro ao enviar mensagem para a central");
        return -1;
    }

    return 0;
}

int tratar_comando(char *linha, int fd_estafeta_para_central) {

    int id_pedido;
    char extra;

    if (strncmp(linha, "aceita", 6) == 0 &&
        (linha[6] == ' ' || linha[6] == '\t' || linha[6] == '\0')) {

        if (sscanf(linha, "aceita %d %c", &id_pedido, &extra) != 1 ||
            id_pedido <= 0) {

            printf("Utilizacao: aceita <id>\n");
            return 1;
        }

        MensagemAceita mensagem = {0};

        strcpy(mensagem.tipo, MSG_ACEITA);
        mensagem.id_pedido = id_pedido;

        if (enviar_mensagem(fd_estafeta_para_central,
                            &mensagem, sizeof(mensagem)) == -1) {
            return 0;
        }

        printf("Pedido de aceitacao enviado para a central.\n");
        return 1;
    }

    if (strcmp(linha, "entregue") == 0) {

        MensagemSimples mensagem = {0};
        strcpy(mensagem.tipo, MSG_ENTREGUE);

        if (enviar_mensagem(fd_estafeta_para_central,
                            &mensagem, sizeof(mensagem)) == -1) {
            return 0;
        }

        printf("Comando entregue enviado para a central.\n");
        return 1;
    }

    if (strcmp(linha, "estado") == 0) {

        MensagemSimples mensagem = {0};
        strcpy(mensagem.tipo, MSG_ESTADO);

        if (enviar_mensagem(fd_estafeta_para_central,
                            &mensagem, sizeof(mensagem)) == -1) {
            return 0;
        }

        return 1;
    }

    if (strcmp(linha, "ganhos") == 0) {

        MensagemSimples mensagem = {0};
        strcpy(mensagem.tipo, MSG_GANHOS);

        if (enviar_mensagem(fd_estafeta_para_central,
                            &mensagem, sizeof(mensagem)) == -1) {
            return 0;
        }

        return 1;
    }

    if (strcmp(linha, "sai") == 0) {

        MensagemSimples mensagem = {0};
        strcpy(mensagem.tipo, MSG_SAI);

        if (enviar_mensagem(fd_estafeta_para_central,
                            &mensagem, sizeof(mensagem)) == -1) {
            return 0;
        }

        printf("A terminar o programa estafeta...\n");
        return 0;
    }

    printf("Comando desconhecido!\n");
    printf("Comandos disponiveis: aceita <id>, entregue, estado, ganhos, sai\n");

    return 1;
}
int receber_mensagem_central(int fd) {

    char tipo[TAM_TIPO];

    if (ler_exatamente(fd, tipo, TAM_TIPO) == -1) {
        printf("\nA central terminou a comunicacao.\n");
        return 0;
    }

    if (strcmp(tipo, MSG_ANUNCIO) == 0) {

        MensagemAnuncio msg;

        strcpy(msg.tipo, tipo);

        if (ler_exatamente(fd, (char *)&msg + TAM_TIPO,
                           sizeof(MensagemAnuncio) - TAM_TIPO) == -1) {
            printf("Erro ao receber anuncio.\n");
            return 0;
        }

        printf("\nNovo pedido disponivel!\n");
        printf("ID: %d\n", msg.id_pedido);
        printf("Origem: %s\n", msg.origem);
        printf("Destino: %s\n", msg.destino);
        printf("Peso: %.2f\n", msg.peso);
        printf("Valor: %.2f\n", msg.valor);
        printf("Tempo restante: %d segundos\n", msg.tempo_restante);
    }
    else if (strcmp(tipo, MSG_RES_ACEITA) == 0 ||
             strcmp(tipo, MSG_RES_ENTREGA) == 0) {

        MensagemResposta msg;

        strcpy(msg.tipo, tipo);

        if (ler_exatamente(fd, (char *)&msg + TAM_TIPO,
                           sizeof(MensagemResposta) - TAM_TIPO) == -1) {
            printf("Erro ao receber resposta.\n");
            return 0;
        }

        printf("\nResposta da central: %s - Codigo: %d\n",
               msg.tipo, msg.resultado);
    }
    else if (strcmp(tipo, MSG_RES_ESTADO) == 0) {

        MensagemRespostaEstado msg;

        strcpy(msg.tipo, tipo);

        if (ler_exatamente(fd, (char *)&msg + TAM_TIPO,
                           sizeof(MensagemRespostaEstado) - TAM_TIPO) == -1) {
            printf("Erro ao receber estado.\n");
            return 0;
        }

        printf("\nEstado recebido da central.\n");
    }
    else if (strcmp(tipo, MSG_RES_GANHOS) == 0) {

        MensagemRespostaGanhos msg;

        strcpy(msg.tipo, tipo);

        if (ler_exatamente(fd, (char *)&msg + TAM_TIPO,
                           sizeof(MensagemRespostaGanhos) - TAM_TIPO) == -1) {
            printf("Erro ao receber ganhos.\n");
            return 0;
        }

        printf("\nEntregas concluidas: %d\n", msg.entregas_concluidas);
        printf("Total ganho: %.2f euros\n", msg.total_ganho);
    }
    else if (strcmp(tipo, MSG_ENCERRAR) == 0) {

        printf("\nA central vai encerrar. A terminar estafeta...\n");
        return 0;
    }
    else {
        printf("\nMensagem desconhecida recebida da central: %s\n", tipo);
    }

    return 1;
}

int main(int argc, char *argv[]) {

    ConfigEstafeta config;
    char linha[100];
    int continuar = 1;
    int resultado;

    int fd_central_para_estafeta;
    int fd_estafeta_para_central;

    fd_set conjunto;

    if (carregar_config_estafeta(argc, argv, &config) == -1) {
        return 1;
    }

    if (registar_estafeta(&config,
                          &fd_central_para_estafeta,
                          &fd_estafeta_para_central) == -1) {
        return 1;
    }

    printf("\nEstafeta iniciado.\n");
    printf("Username: %s\n", config.username);
    printf("Escreve um comando (ou 'sai' para terminar).\n\n");

    while (continuar) {

        printf("estafeta> ");
        fflush(stdout);

        FD_ZERO(&conjunto);

        FD_SET(STDIN_FILENO, &conjunto);
        FD_SET(fd_central_para_estafeta, &conjunto);

        resultado = select(fd_central_para_estafeta + 1,
                           &conjunto, NULL, NULL, NULL);

        if (resultado == -1) {
            if (errno == EINTR)
                continue;

            perror("Erro no select");
            break;
        }

        /* Verificar se existe um comando escrito pelo utilizador */
        if (FD_ISSET(STDIN_FILENO, &conjunto)) {

            if (fgets(linha, sizeof(linha), stdin) == NULL) {
                printf("\nFim da entrada.\n");
                break;
            }

            linha[strcspn(linha, "\n")] = '\0';

            if (strlen(linha) == 0) {
                continue;
            }

            continuar = tratar_comando(linha, fd_estafeta_para_central);
        }

        /* Verificar se chegou uma mensagem da central */
        if (continuar && FD_ISSET(fd_central_para_estafeta, &conjunto)) {

            if (receber_mensagem_central(fd_central_para_estafeta) == 0) {
                continuar = 0;
            }
        }
    }

    close(fd_central_para_estafeta);
    close(fd_estafeta_para_central);

    printf("Programa estafeta terminado.\n");

    return 0;
}
