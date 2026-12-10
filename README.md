# vms-scheduler

Serviço Go que executa os jobs periódicos do VMS: aciona gravações agendadas, enfileira gravações por período, reconcilia conversões pendentes e remove mídia expirada. Também captura snapshots de saúde dos dispositivos e analisa a distribuição de leases dos Engines. Os contratos gRPC são publicados em [vms-proto-go v0.1.0](https://github.com/macielcr7/vms-proto-go/tree/v0.1.0).

## Dependências

- [vms-database v0.1.0](https://github.com/macielcr7/vms-database/tree/v0.1.0), com MySQL e migrations aplicadas.
- Um Engine compatível com o contrato gRPC, para atender às solicitações de gravação e replay.
- RabbitMQ acessível pelo Scheduler e pelo consumidor de conversão, como [vms-convert](https://github.com/macielcr7/vms-convert).
- O mesmo armazenamento de mídia usado pelo Engine e pelo Convert, localmente compartilhado ou em object storage compatível com S3.

Os endereços gRPC e do broker devem ser alcançáveis **de dentro do container**. `localhost` no container aponta para ele próprio. Use DNS ou IP de rede apropriado; no Docker Desktop, `host.docker.internal` pode ser usado para serviços publicados em uma interface alcançável do host. O Compose deste repositório inicia apenas o Scheduler; as demais dependências devem existir antes da execução.

## Execução com Docker Compose

Requer Docker com Compose. Copie `.env.example` para `.env` e informe `DATABASE_GRPC_ADDR`, `ENGINE_GRPC_ADDR` e `RABBITMQ_URL`; a URL do broker deve conter as credenciais provisionadas para o seu ambiente. Ajuste `MEDIA_HOST_PATH` para o mesmo diretório compartilhado com os serviços de mídia. A imagem executa como usuário não privilegiado, UID/GID `65532`; esse usuário precisa conseguir ler e apagar os arquivos e escrever no diretório de mídia.

```sh
cp .env.example .env
# Edite .env e prepare o diretório compartilhado de mídia.
docker compose up --build -d
curl --fail http://127.0.0.1:8091/readyz
```

`/healthz` indica que o processo está ativo. `/readyz` verifica disponibilidade das dependências configuradas e do diretório local; `/metrics` expõe métricas Prometheus. O HTTP é publicado em loopback, na porta escolhida por `SCHEDULER_HTTP_HOST_PORT`. Consulte [ENVIRONMENT.md](ENVIRONMENT.md) para as variáveis, inclusive opções de S3, coordenação e tracing.

Para compilar diretamente, use Go 1.25 ou superior e exporte as variáveis necessárias no ambiente:

```sh
go build -o vms-scheduler ./cmd/vms-scheduler
./vms-scheduler
```

`RABBITMQ_URL` é obrigatória e o processo não inicia se ela estiver vazia. Ajuste `MEDIA_BASE_PATH` para o diretório compartilhado ao executar fora do container.

## Funcionamento dos jobs

- **Gravação agendada:** busca schedules vencidos no Database e usa idempotência antes de criar o registro e enviar `StartRecord` ao Engine. Uma ocorrência em andamento usa o tempo restante; uma janela já encerrada é marcada como perdida. O Scheduler atualiza o próximo horário; o Engine executa a captura.
- **Gravação por período:** os pedidos pendentes são publicados para a topologia de atraso/liberação em `vms.jobs.delay` e `vms.jobs.release`; o consumidor do Scheduler chama `DownloadReplay` após a liberação.
- **Reconciliação de conversão:** procura gravações e replays concluídos elegíveis e verifica se a mídia existe. Publica mensagens persistentes no exchange direto `vms.convert`, com routing keys `convert.recording` ou `convert.replay`, e marca o item como `queued`. A fila `vms.convert` recebe essas duas chaves. Esse job republica pedidos; a conversão real é feita pelo consumidor.
- **Retenção:** quando `recording.auto_cleanup` está habilitado no Database, remove os arquivos original e convertido e depois o registro expirado. A política padrão usa `recording.retention_days`, salvo retenção específica do item. O cleanup remoto em S3 exige também `SCHEDULER_OBJECT_STORAGE_CLEANUP_ENABLED=true`.

Os intervalos têm defaults configuráveis, como `SCHEDULER_DUE_SCAN_SCHEDULE=@every 30s` e `SCHEDULER_RECONCILE_SCHEDULE=@every 5m`. O cron de retenção usa seis campos, incluindo segundos. Em `SCHEDULER_COORDINATION_MODE=standalone`, execute uma única réplica; os modos Kubernetes de lease fornecem coordenação para múltiplas réplicas e exigem as permissões de cluster adequadas.

## Verificação

```sh
go test ./...
go test -race ./...
go vet ./...
bash scripts/smoke.sh
```

O smoke requer Bash, Docker Compose e acesso às imagens e ao repositório público do Database. Ele cria uma stack isolada com MySQL, migrations e Database na revisão de `v0.1.0`, RabbitMQ real e um Engine gRPC de teste. Confere a criação da gravação e a chamada ao Engine, a mensagem de reconciliação no broker e o estado no banco, além da remoção de um registro e seus arquivos expirados. O stub não se conecta a DVR nem produz vídeo; a execução do Convert e a captura de vídeo não são verificadas. Cada execução gera credenciais temporárias, usa volumes próprios, não publica portas e remove apenas os recursos do projeto descartável ao terminar.
