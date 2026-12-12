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

typedef struct TDADOS TDADOS;
typedef struct {
    TDADOS *dados;
    int indice_estafeta;
} DadosThreadEstafeta;

struct TDADOS {
    int fd_pipe;
    int stop;
    Estatisticas *stats;
    ConfigCentral *config;

    int canal_ct[2];
    int canal_tc[2];
    pthread_mutex_t mutex_tarifador;

    Estafeta estafetas[MAX_ESTAFETAS];
    int num_estafetas;
    pthread_t threads_estafetas[MAX_ESTAFETAS];
    int threads_ativas[MAX_ESTAFETAS];
    Pedido pedidos[MAX_PEDIDOS_PENDENTES];
    int num_pedidos;
    pthread_mutex_t mutex;
    DadosThreadEstafeta dados_threads[MAX_ESTAFETAS];
};

volatile sig_atomic_t central_ativa = 1;
volatile sig_atomic_t parar_leitura = 0;

void acorda_thread(int sig) {
    (void)sig;
}

void *tarefa_ler_estafeta(void *dados);

static int adquirir_instancia_unica_pipe(const char *pipe_path) {
    if (access(pipe_path, F_OK) == 0) {
        struct stat st;
        if (stat(pipe_path, &st) == -1) {
            perror("Erro ao verificar CENTRAL_PIPE");
            return -1;
        }
        if (!S_ISFIFO(st.st_mode)) {
            fprintf(stderr, "Erro: %s existe mas nao e um FIFO.\n", pipe_path);
            return -1;
        }

        int fd_teste = open(pipe_path, O_WRONLY | O_NONBLOCK);
        if (fd_teste != -1) {
            close(fd_teste);
            fprintf(stderr, "Erro: Ja existe outra instancia da Central em execucao!\n");
            return -1;
        }

        if (errno != ENXIO) {
            perror("Erro ao verificar CENTRAL_PIPE existente");
            return -1;
        }

        /* FIFO residual sem leitor ativo (ex.: terminacao forcada anterior) */
        unlink(pipe_path);
    }

    if (mkfifo(pipe_path, 0666) == -1) {
        if (errno == EEXIST) {
            fprintf(stderr, "Erro: Ja existe outra instancia da Central em execucao!\n");
        } else {
            perror("Erro ao criar CENTRAL_PIPE");
        }
        return -1;
    }

    int fd = open(pipe_path, O_RDWR);
    if (fd == -1) {
        perror("Erro ao abrir CENTRAL_PIPE");
        unlink(pipe_path);
        return -1;
    }

    return fd;
}
static void libertar_instancia_unica_pipe(int fd, const char *pipe_path) {
    if (fd != -1) {
        close(fd);
    }
    if (pipe_path != NULL && pipe_path[0] != '\0') {
        unlink(pipe_path);
    }
}

int consultar_tarifador_silencioso(Pedido *pedido, int canal_ct[2], int canal_tc[2]) {
    char str[128];
    int tamanho = snprintf(str, sizeof(str), "%s %s %.2f\n",
                           pedido->origem,
                           pedido->destino,
                           pedido->peso);
    if (tamanho < 0 || (size_t)tamanho >= sizeof(str)) {
        return -1;
    }

    int nbytes = write(canal_ct[1], str, (size_t)tamanho);
    if (nbytes != tamanho) {
        perror("Erro na escrita para o tarifador");
        return -1;
    }

    int n = read(canal_tc[0], str, sizeof(str) - 1);
    if (n <= 0) {
        perror("Erro na leitura do tarifador");
        return -1;
    }

    str[n] = '\0';

    if (sscanf(str, "%f %f", &pedido->distancia, &pedido->valor) != 2) {
        printf("Erro: resposta invalida do tarifador.\n");
        return -1;
    }

    return 1;
}

int consultar_tarifador(Pedido *pedido, int canal_ct[2], int canal_tc[2]) {
    if (consultar_tarifador_silencioso(pedido, canal_ct, canal_tc) == -1) {
        return -1;
    }

    printf("Distancia: %.2f km\n", pedido->distancia);
    printf("Valor: %.2f euros\n", pedido->valor);

    return 1;
}

void anunciar_pedido(TDADOS *pdados, Pedido *pedido) {
    int i;
    int fds[MAX_ESTAFETAS];
    int num_fds = 0;

    MensagemAnuncio anuncio = {0};

    strcpy(anuncio.tipo, MSG_ANUNCIO);
    anuncio.id_pedido = pedido->id;
    strcpy(anuncio.origem, pedido->origem);
    strcpy(anuncio.destino, pedido->destino);
    anuncio.peso = pedido->peso;
    anuncio.valor = pedido->valor;

    anuncio.tempo_restante =
        (int)(pedido->instante_expiracao - time(NULL));

    if (anuncio.tempo_restante < 0) {
        anuncio.tempo_restante = 0;
    }

    pthread_mutex_lock(&pdados->mutex);

    for (i = 0; i < pdados->num_estafetas; i++) {
        if (pdados->estafetas[i].estado == ESTAFETA_LIVRE &&
            pdados->estafetas[i].fd_central_para_estafeta != -1 &&
            pdados->estafetas[i].ativo == 1) {

            fds[num_fds] = pdados->estafetas[i].fd_central_para_estafeta;
            num_fds++;
        }
    }

    pthread_mutex_unlock(&pdados->mutex);

    for (i = 0; i < num_fds; i++) {
        if (write(fds[i], &anuncio, sizeof(anuncio)) != sizeof(anuncio)) {
            perror("Erro ao enviar anuncio");
        }
    }

    printf("Anuncio do pedido %d enviado a %d estafeta(s).\n",
           pedido->id, num_fds);
}

void anunciar_pedidos_pendentes(TDADOS *pdados, int indice_estafeta) {
    MensagemAnuncio anuncios[MAX_PEDIDOS_PENDENTES];
    int num_anuncios = 0;
    int fd;
    int i;
    time_t agora = time(NULL);

    pthread_mutex_lock(&pdados->mutex);

    fd = pdados->estafetas[indice_estafeta].fd_central_para_estafeta;

    if (pdados->estafetas[indice_estafeta].estado == ESTAFETA_LIVRE) {
        for (i = 0; i < pdados->num_pedidos; i++) {
            if (pdados->pedidos[i].estado == PEDIDO_PENDENTE &&
                agora < pdados->pedidos[i].instante_expiracao) {

                MensagemAnuncio *anuncio = &anuncios[num_anuncios];
                memset(anuncio, 0, sizeof(MensagemAnuncio));

                strcpy(anuncio->tipo, MSG_ANUNCIO);
                anuncio->id_pedido = pdados->pedidos[i].id;
                strcpy(anuncio->origem, pdados->pedidos[i].origem);
                strcpy(anuncio->destino, pdados->pedidos[i].destino);
                anuncio->peso = pdados->pedidos[i].peso;
                anuncio->valor = pdados->pedidos[i].valor;

                anuncio->tempo_restante =
                    (int)(pdados->pedidos[i].instante_expiracao - agora);

                num_anuncios++;
            }
        }
    }

    pthread_mutex_unlock(&pdados->mutex);

    for (i = 0; i < num_anuncios; i++) {
        if (write(fd, &anuncios[i], sizeof(MensagemAnuncio))
            != sizeof(MensagemAnuncio)) {
            perror("Erro ao anunciar pedido pendente");
            break;
        }

        printf("Pedido %d anunciado ao novo estafeta.\n",
               anuncios[i].id_pedido);
    }
}

void registar_estafeta(TDADOS *pdados, MensagemRegistoEst *mensagem) {
    int i;
    int resultado = REGISTO_ACEITE;
    int fd_estafeta_para_central;
    int fd_central_para_estafeta;

    MensagemResposta resposta;

    mensagem->username[TAM_USERNAME - 1] = '\0';
    mensagem->pipe_central_para_estafeta[TAM_NOME_PIPE - 1] = '\0';
    mensagem->pipe_estafeta_para_central[TAM_NOME_PIPE - 1] = '\0';

    pthread_mutex_lock(&pdados->mutex);

    for (i = 0; i < pdados->num_estafetas; i++) {
        if (pdados->estafetas[i].ativo == 1 &&
            strcmp(pdados->estafetas[i].username, mensagem->username) == 0) {
            resultado = REGISTO_NOME_EXISTENTE;
            break;
        }
    }

    if (resultado == REGISTO_ACEITE) {
        int ativos = 0;
        for (i = 0; i < pdados->num_estafetas; i++) {
            if (pdados->estafetas[i].ativo == 1) {
                ativos++;
            }
        }
        if (ativos >= pdados->config->max_estafetas ||
            pdados->num_estafetas >= MAX_ESTAFETAS) {
            resultado = REGISTO_SEM_VAGAS;
        }
    }

    pthread_mutex_unlock(&pdados->mutex);

    fd_estafeta_para_central =
        open(mensagem->pipe_estafeta_para_central, O_RDONLY);

    if (fd_estafeta_para_central == -1) {
        perror("Erro ao abrir FIFO do estafeta para a central");
        return;
    }

    fd_central_para_estafeta =
        open(mensagem->pipe_central_para_estafeta, O_WRONLY);

    if (fd_central_para_estafeta == -1) {
        perror("Erro ao abrir FIFO da central para o estafeta");
        close(fd_estafeta_para_central);
        return;
    }

    strcpy(resposta.tipo, MSG_RES_REGISTO);
    resposta.resultado = resultado;

    if (write(fd_central_para_estafeta,
              &resposta, sizeof(resposta)) != sizeof(resposta)) {
        perror("Erro ao enviar resposta do registo");
        close(fd_estafeta_para_central);
        close(fd_central_para_estafeta);
        return;
    }

    if (resultado == REGISTO_ACEITE) {
        pthread_mutex_lock(&pdados->mutex);

        i = pdados->num_estafetas;

        pdados->estafetas[i].id = i + 1;
        strcpy(pdados->estafetas[i].username, mensagem->username);

        pdados->estafetas[i].estado = ESTAFETA_LIVRE;
        pdados->estafetas[i].id_pedido_atual = -1;
        pdados->estafetas[i].entregas_concluidas = 0;
        pdados->estafetas[i].total_ganho = 0;
        pdados->estafetas[i].ativo = 1;

        pdados->estafetas[i].fd_estafeta_para_central =
            fd_estafeta_para_central;

        pdados->estafetas[i].fd_central_para_estafeta =
            fd_central_para_estafeta;

        strcpy(pdados->estafetas[i].pipe_central_para_estafeta,
               mensagem->pipe_central_para_estafeta);

        strcpy(pdados->estafetas[i].pipe_estafeta_para_central,
               mensagem->pipe_estafeta_para_central);

        pdados->num_estafetas++;

        pthread_mutex_unlock(&pdados->mutex);

        pdados->dados_threads[i].dados = pdados;
        pdados->dados_threads[i].indice_estafeta = i;
        if (pthread_create(&pdados->threads_estafetas[i],
                           NULL,
                           tarefa_ler_estafeta,
                           &pdados->dados_threads[i]) != 0) {
            perror("Erro ao criar thread do estafeta");
        } else {
            pdados->threads_ativas[i] = 1;
            anunciar_pedidos_pendentes(pdados, i);
        }

        printf("\nEstafeta %s registado com sucesso! ID: %d\n",
               mensagem->username, i + 1);
    } else {
        printf("\nRegisto recusado para %s. Codigo: %d\n",
               mensagem->username, resultado);

        close(fd_estafeta_para_central);
        close(fd_central_para_estafeta);
    }
}

int ler_exatamente(int fd, void *buffer, int tamanho) {
    int total = 0;
    int n;

    while (total < tamanho) {
        n = read(fd, (char *)buffer + total, tamanho - total);

        if (n <= 0) {
            if (n == -1 && errno == EINTR) {
                if (!central_ativa || parar_leitura)
                    return -1;
                continue;
            }
            return -1;
        }

        total += n;
    }

    return total;
}

void *tarefa_ler_estafeta(void *dados) {
    DadosThreadEstafeta *dados_thread = (DadosThreadEstafeta *)dados;

    TDADOS *pdados = dados_thread->dados;
    int indice = dados_thread->indice_estafeta;
    Estafeta *estafeta = &pdados->estafetas[indice];
    char tipo[TAM_TIPO];

    while (central_ativa) {
        if (ler_exatamente(estafeta->fd_estafeta_para_central,
                           tipo, TAM_TIPO) == -1) {

            if (central_ativa) {
                int i;
                int fd_central;
                int fd_estafeta;
                char pipe_central[TAM_NOME_PIPE];
                char pipe_estafeta[TAM_NOME_PIPE];

                pthread_mutex_lock(&pdados->mutex);

                printf("\nEstafeta %s desligou-se.\n",
                       estafeta->username);

                if (estafeta->estado == ESTAFETA_OCUPADO &&
                    estafeta->id_pedido_atual != -1) {

                    for (i = 0; i < pdados->num_pedidos; i++) {
                        if (pdados->pedidos[i].id == estafeta->id_pedido_atual &&
                            pdados->pedidos[i].estado == PEDIDO_EM_CURSO &&
                            pdados->pedidos[i].id_estafeta == estafeta->id) {

                            pdados->pedidos[i].estado = PEDIDO_PERDIDO;
                            pdados->stats->pedidos_perdidos++;

                            printf("Pedido %d marcado como perdido.\n",
                                   pdados->pedidos[i].id);
                            break;
                        }
                    }
                }

                estafeta->estado = ESTAFETA_LIVRE;
                estafeta->id_pedido_atual = -1;
                estafeta->ativo = 0;

                fd_central = estafeta->fd_central_para_estafeta;
                fd_estafeta = estafeta->fd_estafeta_para_central;

                strcpy(pipe_central, estafeta->pipe_central_para_estafeta);
                strcpy(pipe_estafeta, estafeta->pipe_estafeta_para_central);

                estafeta->fd_central_para_estafeta = -1;
                estafeta->fd_estafeta_para_central = -1;

                pthread_mutex_unlock(&pdados->mutex);

                if (fd_central != -1)
                    close(fd_central);

                if (fd_estafeta != -1)
                    close(fd_estafeta);

                unlink(pipe_central);
                unlink(pipe_estafeta);
            }

            break;
        }

        if (strcmp(tipo, MSG_ACEITA) == 0) {
            MensagemAceita mensagem;
            MensagemResposta resposta = {0};
            int i;
            int encontrado = 0;
            int resultado = 0;

            memcpy(mensagem.tipo, tipo, TAM_TIPO);

            if (ler_exatamente(estafeta->fd_estafeta_para_central,
                               (char *)&mensagem + TAM_TIPO,
                               sizeof(mensagem) - TAM_TIPO) == -1) {
                break;
            }

            pthread_mutex_lock(&pdados->mutex);

            for (i = 0; i < pdados->num_pedidos; i++) {
                if (pdados->pedidos[i].id == mensagem.id_pedido) {
                    encontrado = 1;
                    if (pdados->pedidos[i].estado == PEDIDO_PENDENTE) {
                        if (time(NULL) >= pdados->pedidos[i].instante_expiracao) {
                            pdados->pedidos[i].estado = PEDIDO_EXPIRADO;
                            pdados->stats->pedidos_expirados++;
                        } else if (estafeta->estado == ESTAFETA_LIVRE) {
                            pdados->pedidos[i].tempo_restante =
                                (int)(pdados->pedidos[i].instante_expiracao - time(NULL));
                            pdados->pedidos[i].estado = PEDIDO_EM_CURSO;
                            pdados->pedidos[i].id_estafeta = estafeta->id;
                            estafeta->estado = ESTAFETA_OCUPADO;
                            estafeta->id_pedido_atual = mensagem.id_pedido;
                            pdados->stats->pedidos_atribuidos++;
                            resultado = 1;
                        }
                    }
                    break;
                }
            }

            pthread_mutex_unlock(&pdados->mutex);

            strcpy(resposta.tipo, MSG_RES_ACEITA);
            resposta.resultado = resultado;

            if (write(estafeta->fd_central_para_estafeta,
                      &resposta, sizeof(resposta)) != sizeof(resposta)) {
                perror("Erro ao responder a aceitacao");
                break;
            }

            if (resultado == 1) {
                printf("\nPedido %d atribuido ao estafeta %s.\n",
                       mensagem.id_pedido, estafeta->username);
            } else if (encontrado) {
                printf("\nPedido %d nao pode ser aceite pelo estafeta %s.\n",
                       mensagem.id_pedido, estafeta->username);
            } else {
                printf("\nPedido %d nao existe.\n", mensagem.id_pedido);
            }
        } else if (strcmp(tipo, MSG_ENTREGUE) == 0) {
            MensagemResposta resposta = {0};
            int i;
            int resultado = 0;

            pthread_mutex_lock(&pdados->mutex);

            if (estafeta->estado == ESTAFETA_OCUPADO &&
                estafeta->id_pedido_atual != -1) {

                for (i = 0; i < pdados->num_pedidos; i++) {
                    if (pdados->pedidos[i].id == estafeta->id_pedido_atual) {
                        if (pdados->pedidos[i].estado == PEDIDO_EM_CURSO &&
                            pdados->pedidos[i].id_estafeta == estafeta->id) {

                            pdados->pedidos[i].estado = PEDIDO_CONCLUIDO;

                            estafeta->entregas_concluidas++;
                            estafeta->total_ganho += pdados->pedidos[i].valor;

                            estafeta->estado = ESTAFETA_LIVRE;
                            estafeta->id_pedido_atual = -1;

                            pdados->stats->pedidos_concluidos++;
                            pdados->stats->valor_total += pdados->pedidos[i].valor;

                            resultado = 1;
                        }
                        break;
                    }
                }
            }

            pthread_mutex_unlock(&pdados->mutex);

            strcpy(resposta.tipo, MSG_RES_ENTREGA);
            resposta.resultado = resultado;

            if (write(estafeta->fd_central_para_estafeta,
                      &resposta, sizeof(resposta)) != sizeof(resposta)) {
                perror("Erro ao responder a entrega");
                break;
            }

            if (resultado == 1) {
                printf("\nEntrega concluida pelo estafeta %s.\n",
                       estafeta->username);
            } else {
                printf("\nO estafeta %s nao tem nenhum pedido para concluir.\n",
                       estafeta->username);
            }
        } else if (strcmp(tipo, MSG_ESTADO) == 0) {
            MensagemRespostaEstado resposta = {0};

            pthread_mutex_lock(&pdados->mutex);

            strcpy(resposta.tipo, MSG_RES_ESTADO);
            resposta.estado = estafeta->estado;
            resposta.id_pedido = estafeta->id_pedido_atual;

            if (estafeta->estado == ESTAFETA_OCUPADO) {
                int i;
                for (i = 0; i < pdados->num_pedidos; i++) {
                    if (pdados->pedidos[i].id == estafeta->id_pedido_atual) {
                        strcpy(resposta.origem, pdados->pedidos[i].origem);
                        strcpy(resposta.destino, pdados->pedidos[i].destino);
                        resposta.peso = pdados->pedidos[i].peso;
                        resposta.valor = pdados->pedidos[i].valor;
                        break;
                    }
                }
            }

            pthread_mutex_unlock(&pdados->mutex);

            if (write(estafeta->fd_central_para_estafeta,
                      &resposta, sizeof(resposta)) != sizeof(resposta)) {
                perror("Erro ao enviar estado ao estafeta");
                break;
            }

            printf("\nEstado enviado ao estafeta %s.\n", estafeta->username);
        } else if (strcmp(tipo, MSG_GANHOS) == 0) {
            MensagemRespostaGanhos resposta = {0};

            pthread_mutex_lock(&pdados->mutex);

            strcpy(resposta.tipo, MSG_RES_GANHOS);
            resposta.entregas_concluidas = estafeta->entregas_concluidas;
            resposta.total_ganho = estafeta->total_ganho;

            pthread_mutex_unlock(&pdados->mutex);

            if (write(estafeta->fd_central_para_estafeta,
                      &resposta, sizeof(resposta)) != sizeof(resposta)) {
                perror("Erro ao enviar ganhos ao estafeta");
                break;
            }

            printf("\nGanhos enviados ao estafeta %s.\n", estafeta->username);
        } else if (strcmp(tipo, MSG_SAI) == 0) {
            int i;
            int fd_central;
            int fd_estafeta;
            char pipe_central[TAM_NOME_PIPE];
            char pipe_estafeta[TAM_NOME_PIPE];
            Pedido *pedido_para_anunciar = NULL;

            pthread_mutex_lock(&pdados->mutex);

            if (estafeta->estado == ESTAFETA_OCUPADO &&
                estafeta->id_pedido_atual != -1) {
                for (i = 0; i < pdados->num_pedidos; i++) {
                    if (pdados->pedidos[i].id == estafeta->id_pedido_atual &&
                        pdados->pedidos[i].estado == PEDIDO_EM_CURSO &&
                        pdados->pedidos[i].id_estafeta == estafeta->id) {
                        pdados->pedidos[i].estado = PEDIDO_PENDENTE;
                        pdados->pedidos[i].id_estafeta = -1;
                        pdados->pedidos[i].instante_expiracao =
                            time(NULL) + pdados->pedidos[i].tempo_restante;
                        pedido_para_anunciar = &pdados->pedidos[i];
                        break;
                    }
                }
            }

            estafeta->estado = ESTAFETA_LIVRE;
            estafeta->id_pedido_atual = -1;
            estafeta->ativo = 0;

            fd_central = estafeta->fd_central_para_estafeta;
            fd_estafeta = estafeta->fd_estafeta_para_central;

            strcpy(pipe_central, estafeta->pipe_central_para_estafeta);
            strcpy(pipe_estafeta, estafeta->pipe_estafeta_para_central);

            estafeta->fd_central_para_estafeta = -1;
            estafeta->fd_estafeta_para_central = -1;

            pthread_mutex_unlock(&pdados->mutex);

            if (pedido_para_anunciar != NULL) {
                anunciar_pedido(pdados, pedido_para_anunciar);
            }

            close(fd_central);
            close(fd_estafeta);

            unlink(pipe_central);
            unlink(pipe_estafeta);

            printf("\nEstafeta %s saiu da Central.\n", estafeta->username);
            break;
        } else {
            printf("\nMensagem desconhecida do estafeta %s: %s\n",
                   estafeta->username, tipo);
        }
    }

    return NULL;
}

static void processar_linha_pipe(TDADOS *pdados, char *linha) {
    size_t len = strlen(linha);
    while (len > 0 && (linha[len - 1] == '\n' || linha[len - 1] == '\r')) {
        linha[--len] = '\0';
    }

    if (len == 0) {
        return;
    }

    if (strncmp(linha, "pedido|", 7) == 0) {
        int id = 0;
        char origem[TAM_LOCAL] = {0};
        char destino[TAM_LOCAL] = {0};
        float peso = 0.0f;

        if (sscanf(linha + 7, "%d %15s %15s %f",
                   &id, origem, destino, &peso) == 4 &&
            id > 0 && peso > 0.0f) {

            Pedido novo_pedido = {0};
            novo_pedido.id = id;
            strncpy(novo_pedido.origem, origem, TAM_LOCAL - 1);
            novo_pedido.origem[TAM_LOCAL - 1] = '\0';
            strncpy(novo_pedido.destino, destino, TAM_LOCAL - 1);
            novo_pedido.destino[TAM_LOCAL - 1] = '\0';
            novo_pedido.peso = peso;

            pthread_mutex_lock(&pdados->mutex_tarifador);
            int ok_tarifa = consultar_tarifador_silencioso(
                &novo_pedido, pdados->canal_ct, pdados->canal_tc);
            pthread_mutex_unlock(&pdados->mutex_tarifador);

            if (ok_tarifa == -1) {
                printf("\n[CENTRAL_PIPE] Falha ao tarifar pedido %d\n", id);
                return;
            }

            pthread_mutex_lock(&pdados->mutex);
            if (pdados->num_pedidos < MAX_PEDIDOS_PENDENTES) {
                novo_pedido.estado = PEDIDO_PENDENTE;
                novo_pedido.id_estafeta = -1;
                novo_pedido.instante_expiracao =
                    time(NULL) + pdados->config->prazo_aceitacao;
                novo_pedido.tempo_restante = pdados->config->prazo_aceitacao;

                pdados->pedidos[pdados->num_pedidos] = novo_pedido;
                pdados->num_pedidos++;

                if (pdados->stats != NULL) {
                    pdados->stats->pedidos_recebidos++;
                }

                Pedido pedido_anuncio = novo_pedido;
                pthread_mutex_unlock(&pdados->mutex);

                printf("\n[CENTRAL_PIPE] Pedido guardado: id=%d, origem=%s, destino=%s, peso=%.1f, dist=%.1f km, valor=%.2f EUR\n",
                       pedido_anuncio.id, pedido_anuncio.origem, pedido_anuncio.destino,
                       pedido_anuncio.peso, pedido_anuncio.distancia, pedido_anuncio.valor);

                anunciar_pedido(pdados, &pedido_anuncio);
            } else {
                pthread_mutex_unlock(&pdados->mutex);
                printf("\n[CENTRAL_PIPE] Lista de pedidos cheia (max %d), pedido %d nao guardado\n",
                       MAX_PEDIDOS_PENDENTES, id);
            }
        } else {
            printf("\n[CENTRAL_PIPE] Pedido invalido: %s\n", linha);
        }
    } else {
        printf("\n[CENTRAL_PIPE] Mensagem desconhecida no pipe: %s\n", linha);
    }
}

static int completar_linha_pipe(int fd, char *buf, size_t cap, size_t inicio_len) {
    size_t pos = inicio_len;
    if (pos >= cap - 1) {
        pos = cap - 1;
    }
    buf[pos] = '\0';

    if (strchr(buf, '\n') != NULL) {
        return 0;
    }

    while (pos < cap - 1) {
        char c;
        ssize_t n = read(fd, &c, 1);
        if (n > 0) {
            buf[pos++] = c;
            buf[pos] = '\0';
            if (c == '\n') {
                return 0;
            }
        } else if (n == 0) {
            if (!central_ativa) {
                return -1;
            }
        } else {
            if (errno == EINTR) {
                if (!central_ativa) {
                    return -1;
                }
                continue;
            }
            if (!central_ativa) {
                return -1;
            }
            perror("read CENTRAL_PIPE linha");
            return -1;
        }
    }

    return 0;
}

void *tarefa_ler_pipe(void *dados) {
    TDADOS *pdados = (TDADOS *)dados;
    char cabecalho[TAM_TIPO];

    while (1) {
        pthread_mutex_lock(&pdados->mutex);
        int parar = (pdados->stop == 0 || !central_ativa);
        pthread_mutex_unlock(&pdados->mutex);

        if (parar) {
            break;
        }

        memset(cabecalho, 0, sizeof(cabecalho));
        if (ler_exatamente(pdados->fd_pipe, cabecalho, TAM_TIPO) == -1) {
            if (!central_ativa) {
                break;
            }
            perror("Erro ao ler cabecalho do CENTRAL_PIPE");
            break;
        }

        if (strcmp(cabecalho, MSG_REGISTO_EST) == 0) {
            MensagemRegistoEst mensagem;
            memset(&mensagem, 0, sizeof(mensagem));
            memcpy(mensagem.tipo, cabecalho, TAM_TIPO);

            if (ler_exatamente(pdados->fd_pipe,
                               (char *)&mensagem + TAM_TIPO,
                               sizeof(mensagem) - TAM_TIPO) == -1) {
                perror("Erro ao ler mensagem de registo");
                break;
            }

            registar_estafeta(pdados, &mensagem);
        } else if (strncmp(cabecalho, "pedido|", 7) == 0) {
            char linha[256];
            memcpy(linha, cabecalho, TAM_TIPO);
            if (completar_linha_pipe(pdados->fd_pipe, linha, sizeof(linha), TAM_TIPO) == -1) {
                break;
            }
            processar_linha_pipe(pdados, linha);
        } else {
            char linha[256];
            memcpy(linha, cabecalho, TAM_TIPO);
            if (completar_linha_pipe(pdados->fd_pipe, linha, sizeof(linha), TAM_TIPO) == -1) {
                break;
            }
            printf("\n[CENTRAL_PIPE] Mensagem desconhecida no pipe: %s\n", linha);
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

int carregar_config_central(int argc, char *argv[], ConfigCentral *config) {
    char *valor;
    int i;

    config->max_estafetas = MAXESTAFETAS_DEFAULT;
    config->prazo_aceitacao = PRAZOACEITA_DEFAULT;
    strcpy(config->bindir, BINDIR_DEFAULT);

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

    for (i = 1; i < argc; i++) {
        if (strcmp(argv[i], "-m") == 0 && i + 1 < argc) {
            config->max_estafetas = atoi(argv[i + 1]);
            i++;
        } else if (strcmp(argv[i], "-p") == 0 && i + 1 < argc) {
            config->prazo_aceitacao = atoi(argv[i + 1]);
            i++;
        } else {
            printf("Argumento invalido: %s\n", argv[i]);
            return -1;
        }
    }

    if (config->max_estafetas <= 0 ||
        config->max_estafetas > MAX_ESTAFETAS ||
        config->prazo_aceitacao <= 0) {
        printf("Erro: parametros invalidos!\n");
        return -1;
    }
    return 0;
}

void mostrar_stats(TDADOS *pdados) {
    pthread_mutex_lock(&pdados->mutex);

    printf("\n--- Estatisticas ---\n");
    printf("Pedidos recebidos: %d\n", pdados->stats->pedidos_recebidos);
    printf("Pedidos atribuidos: %d\n", pdados->stats->pedidos_atribuidos);
    printf("Pedidos concluidos: %d\n", pdados->stats->pedidos_concluidos);
    printf("Pedidos expirados: %d\n", pdados->stats->pedidos_expirados);
    printf("Pedidos perdidos: %d\n", pdados->stats->pedidos_perdidos);
    printf("Valor total: %.2f euros\n", pdados->stats->valor_total);

    pthread_mutex_unlock(&pdados->mutex);
}

void mostrar_estafetas(TDADOS *pdados) {
    int i;
    int encontrados = 0;

    pthread_mutex_lock(&pdados->mutex);

    printf("\n--- Estafetas ativos ---\n");

    for (i = 0; i < pdados->num_estafetas; i++) {
        if (pdados->estafetas[i].ativo == 1) {
            encontrados++;

            printf("\nID: %d\n", pdados->estafetas[i].id);
            printf("Username: %s\n", pdados->estafetas[i].username);

            if (pdados->estafetas[i].estado == ESTAFETA_LIVRE) {
                printf("Estado: Livre\n");
            } else {
                printf("Estado: Ocupado\n");
            }

            printf("Pedido atual: %d\n", pdados->estafetas[i].id_pedido_atual);
            printf("Entregas concluidas: %d\n", pdados->estafetas[i].entregas_concluidas);
            printf("Total ganho: %.2f euros\n", pdados->estafetas[i].total_ganho);
        }
    }

    if (encontrados == 0) {
        printf("Nao existem estafetas ativos.\n");
    }

    printf("------------------------\n");

    pthread_mutex_unlock(&pdados->mutex);
}

void mostrar_pedidos(TDADOS *pdados) {
    int i;

    pthread_mutex_lock(&pdados->mutex);

    printf("\n--- Lista de pedidos ---\n");

    if (pdados->num_pedidos == 0) {
        printf("Ainda nao existem pedidos.\n");
    }

    for (i = 0; i < pdados->num_pedidos; i++) {
        printf("\nID: %d\n", pdados->pedidos[i].id);
        printf("Origem: %s\n", pdados->pedidos[i].origem);
        printf("Destino: %s\n", pdados->pedidos[i].destino);
        printf("Peso: %.2f kg\n", pdados->pedidos[i].peso);
        printf("Distancia: %.2f km\n", pdados->pedidos[i].distancia);
        printf("Valor: %.2f euros\n", pdados->pedidos[i].valor);

        printf("Estado: ");
        if (pdados->pedidos[i].estado == PEDIDO_PENDENTE) {
            printf("Pendente\n");
        } else if (pdados->pedidos[i].estado == PEDIDO_EM_CURSO) {
            printf("Em curso\n");
        } else if (pdados->pedidos[i].estado == PEDIDO_CONCLUIDO) {
            printf("Concluido\n");
        } else if (pdados->pedidos[i].estado == PEDIDO_EXPIRADO) {
            printf("Expirado\n");
        } else if (pdados->pedidos[i].estado == PEDIDO_PERDIDO) {
            printf("Perdido\n");
        }

        printf("ID do estafeta: %d\n", pdados->pedidos[i].id_estafeta);
    }

    printf("------------------------\n");

    pthread_mutex_unlock(&pdados->mutex);
}

void ler_comandos(TDADOS *pdados) {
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
                Pedido pedido = {0};

                strncpy(pedido.origem, origem, TAM_LOCAL - 1);
                pedido.origem[TAM_LOCAL - 1] = '\0';
                strncpy(pedido.destino, destino, TAM_LOCAL - 1);
                pedido.destino[TAM_LOCAL - 1] = '\0';
                pedido.peso = peso;

                pthread_mutex_lock(&pdados->mutex_tarifador);
                int ok = consultar_tarifador(&pedido, pdados->canal_ct, pdados->canal_tc);
                pthread_mutex_unlock(&pdados->mutex_tarifador);
                if (ok == -1) {
                    continue;
                }

                pthread_mutex_lock(&pdados->mutex);

                if (pdados->num_pedidos >= MAX_PEDIDOS_PENDENTES) {
                    pthread_mutex_unlock(&pdados->mutex);
                    printf("Erro: limite de pedidos pendentes atingido.\n");
                    continue;
                }

                pedido.id = pdados->num_pedidos + 1;
                pedido.estado = PEDIDO_PENDENTE;
                pedido.id_estafeta = -1;
                pedido.instante_expiracao =
                    time(NULL) + pdados->config->prazo_aceitacao;
                pedido.tempo_restante = pdados->config->prazo_aceitacao;

                pdados->pedidos[pdados->num_pedidos] = pedido;
                pdados->num_pedidos++;

                pdados->stats->pedidos_recebidos++;
                pthread_mutex_unlock(&pdados->mutex);

                printf("Pedido registado com sucesso! ID: %d\n", pedido.id);
                anunciar_pedido(pdados, &pedido);
            } else {
                printf("Erro: Argumentos invalidos.\n");
                printf("Uso: pedido <origem> <destino> <peso>\n");
            }
        } else if (strcmp(comando, "stats") == 0) {
            if (args_lidos == 1) {
                mostrar_stats(pdados);
            } else {
                printf("Erro: O comando 'stats' nao recebe parametros.\n");
            }
        } else if (strcmp(comando, "pedidos") == 0) {
            if (args_lidos == 1) {
                mostrar_pedidos(pdados);
            } else {
                printf("Comando invalido.\n");
            }
        } else if (strcmp(comando, "encerra") == 0) {
            if (args_lidos == 1) {
                printf("A iniciar encerramento da central...\n");
                central_ativa = 0;
            } else {
                printf("Erro: O comando 'encerra' nao recebe parametros.\n");
            }
        } else if (strcmp(comando, "estafetas") == 0) {
            if (args_lidos == 1) {
                mostrar_estafetas(pdados);
            } else {
                printf("Comando invalido.\n");
            }
        } else if (strcmp(comando, "prazo") == 0) {
            if (args_lidos == 2) {
                int valido = 1;

                for (int i = 0; origem[i] != '\0'; i++) {
                    if (origem[i] < '0' || origem[i] > '9') {
                        valido = 0;
                        break;
                    }
                }

                int novo_prazo = atoi(origem);

                if (valido && novo_prazo > 0) {
                    pthread_mutex_lock(&pdados->mutex);
                    pdados->config->prazo_aceitacao = novo_prazo;
                    pthread_mutex_unlock(&pdados->mutex);

                    printf("Prazo alterado para %d segundos.\n", novo_prazo);
                } else {
                    printf("Erro: O prazo tem de ser um numero inteiro positivo.\n");
                }
            } else {
                printf("Erro: Argumentos invalidos.\nUso: prazo <n>\n");
            }
        } else {
            printf("Erro: Comando desconhecido ('%s').\n", comando);
        }
    }
}

void *tarefa_verificar_prazos(void *dados) {
    TDADOS *pdados = (TDADOS *)dados;
    int i;

    while (central_ativa) {
        sleep(1);

        pthread_mutex_lock(&pdados->mutex);

        for (i = 0; i < pdados->num_pedidos; i++) {
            if (pdados->pedidos[i].estado == PEDIDO_PENDENTE &&
                time(NULL) >= pdados->pedidos[i].instante_expiracao) {

                pdados->pedidos[i].estado = PEDIDO_EXPIRADO;
                pdados->stats->pedidos_expirados++;

                printf("\nPedido %d expirou.\n", pdados->pedidos[i].id);
            }
        }

        pthread_mutex_unlock(&pdados->mutex);
    }

    return NULL;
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

    struct sigaction sa_usr;
    sa_usr.sa_handler = acorda_thread;
    sa_usr.sa_flags = 0;
    sigemptyset(&sa_usr.sa_mask);
    if (sigaction(SIGUSR1, &sa_usr, NULL) == -1) {
        perror("Erro ao configurar SIGUSR1");
        return 1;
    }

    ConfigCentral config;
    Estatisticas stats = {0};
    if (carregar_config_central(argc, argv, &config) == -1) {
        return 1;
    }

    int fd_central_pipe = adquirir_instancia_unica_pipe(config.central_pipe);
    if (fd_central_pipe == -1) {
        return 1;
    }

    printf("Maximo estafetas: %d\n", config.max_estafetas);
    printf("Prazo aceitacao: %d\n", config.prazo_aceitacao);
    printf("BINDIR: %s\n", config.bindir);
    printf("CENTRAL_PIPE: %s\n", config.central_pipe);

    int canal_ct[2];
    if (pipe(canal_ct) == -1) {
        perror("Erro na criacao do pipe");
        libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);
        return 1;
    }

    int canal_tc[2];
    if (pipe(canal_tc) == -1) {
        perror("Erro na criacao do pipe");
        close(canal_ct[0]);
        close(canal_ct[1]);
        libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);
        return 1;
    }

    pid_t pid = fork();
    if (pid == -1) {
        perror("Erro no fork");
        close(canal_ct[0]);
        close(canal_ct[1]);
        close(canal_tc[0]);
        close(canal_tc[1]);
        libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);
        return 1;
    }

    if (pid == 0) {
        close(canal_ct[1]);
        close(canal_tc[0]);
        close(fd_central_pipe);

        dup2(canal_ct[0], STDIN_FILENO);
        dup2(canal_tc[1], STDOUT_FILENO);

        close(canal_ct[0]);
        close(canal_tc[1]);

        char caminho_tarifador[512];
        snprintf(caminho_tarifador, sizeof(caminho_tarifador),
                 "%s/tarifador", config.bindir);
        execl(caminho_tarifador, "tarifador", NULL);

        perror("Erro no exec");
        exit(1);
    }

    close(canal_ct[0]);
    close(canal_tc[1]);

    TDADOS dados_pipe;
    dados_pipe.fd_pipe = fd_central_pipe;
    dados_pipe.stop = 1;
    dados_pipe.stats = &stats;
    dados_pipe.config = &config;
    dados_pipe.canal_ct[0] = canal_ct[0];
    dados_pipe.canal_ct[1] = canal_ct[1];
    dados_pipe.canal_tc[0] = canal_tc[0];
    dados_pipe.canal_tc[1] = canal_tc[1];
    dados_pipe.num_estafetas = 0;
    dados_pipe.num_pedidos = 0;
    for (int i = 0; i < MAX_ESTAFETAS; i++) {
        dados_pipe.threads_ativas[i] = 0;
    }
    pthread_mutex_init(&dados_pipe.mutex, NULL);
    pthread_mutex_init(&dados_pipe.mutex_tarifador, NULL);

    pthread_t t_pipe;
    if (pthread_create(&t_pipe, NULL, tarefa_ler_pipe, &dados_pipe) != 0) {
        perror("Erro ao criar thread");
        pthread_mutex_destroy(&dados_pipe.mutex_tarifador);
        pthread_mutex_destroy(&dados_pipe.mutex);
        close(canal_ct[1]);
        close(canal_tc[0]);
        kill(pid, SIGTERM);
        waitpid(pid, NULL, 0);
        libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);
        return 1;
    }

    pthread_t t_prazos;
    if (pthread_create(&t_prazos, NULL,
                       tarefa_verificar_prazos, &dados_pipe) != 0) {
        perror("Erro ao criar thread de verificacao de prazos");
        central_ativa = 0;
        pthread_mutex_lock(&dados_pipe.mutex);
        dados_pipe.stop = 0;
        pthread_mutex_unlock(&dados_pipe.mutex);
        pthread_kill(t_pipe, SIGUSR1);
        pthread_join(t_pipe, NULL);
        pthread_mutex_destroy(&dados_pipe.mutex_tarifador);
        pthread_mutex_destroy(&dados_pipe.mutex);
        close(canal_ct[1]);
        close(canal_tc[0]);
        kill(pid, SIGTERM);
        waitpid(pid, NULL, 0);
        libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);
        return 1;
    }

    ler_comandos(&dados_pipe);
    central_ativa = 0;

    pthread_mutex_lock(&dados_pipe.mutex);
    dados_pipe.stop = 0;
    pthread_mutex_unlock(&dados_pipe.mutex);

    pthread_kill(t_pipe, SIGUSR1);
    pthread_join(t_pipe, NULL);
    pthread_join(t_prazos, NULL);

    pthread_mutex_destroy(&dados_pipe.mutex_tarifador);
    pthread_mutex_destroy(&dados_pipe.mutex);

    close(canal_ct[1]);
    close(canal_tc[0]);

    int retProc;
    waitpid(pid, &retProc, 0);

    libertar_instancia_unica_pipe(fd_central_pipe, config.central_pipe);

    printf("Central encerrada.\n");

    return 0;
}
