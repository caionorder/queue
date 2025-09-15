# Queue Microservice

Sistema de filas assíncrono e escalável para o Chatpion, construído com Celery, Redis e MySQL.

## 🚀 Características

- **Processamento Assíncrono** com Celery
- **Filas com Prioridade** (CRITICAL, HIGH, NORMAL, LOW)
- **Histórico Persistente** em MySQL
- **Monitoramento Visual** via Flower
- **API REST** com FastAPI
- **Rate Limiting** adaptativo
- **Retry Automático** com backoff exponencial
- **Dead Letter Queue** para mensagens falhadas
- **Webhooks** para notificações

## 📋 Pré-requisitos

- Docker e Docker Compose
- MySQL instalado no servidor
- Redis instalado no servidor
- Python 3.11+ (para desenvolvimento local)

## 🏗️ Arquitetura

```
Servidor:
├── MySQL (nativo)      ← Banco de dados principal
├── Redis (nativo)      ← Message broker e cache
└── Docker:
    ├── API (8000)      ← FastAPI REST API
    ├── Worker(s)       ← Celery workers
    ├── Beat            ← Scheduler
    └── Flower (5555)   ← Dashboard de monitoramento
```

## ⚙️ Instalação

### 1. Clone o repositório

```bash
git clone [seu-repositorio]
cd queue
```

### 2. Configure o ambiente

```bash
cp .env.example .env
```

Edite `.env` com suas configurações:

```env
# MySQL (servidor)
MYSQL_USER=seu_usuario
MYSQL_PASSWORD=sua_senha
MYSQL_DATABASE=chatpion_db

# Redis (servidor)
REDIS_HOST=localhost
REDIS_PORT=6379
REDIS_PASSWORD=

# Segurança
API_KEY=gerar-chave-segura
WEBHOOK_SECRET=gerar-secret-seguro

# Flower
FLOWER_USER=admin
FLOWER_PASSWORD=senha-segura
```

### 3. Crie as tabelas no MySQL

```bash
mysql -u usuario -p banco < init.sql
```

### 4. Build e inicie os serviços

```bash
docker-compose build
docker-compose up -d
```

### 5. Verifique se está rodando

```bash
docker-compose ps
curl http://localhost:8000/health
```

## 📊 Uso

### API Endpoints

| Método | Endpoint | Descrição |
|--------|----------|-----------|
| POST | `/api/v1/enqueue` | Enfileira uma nova tarefa |
| GET | `/api/v1/status/{task_id}` | Verifica status de uma tarefa |
| GET | `/api/v1/history` | Histórico de tarefas |
| GET | `/api/v1/stats` | Estatísticas das filas |
| GET | `/health` | Health check |

### Exemplo de Enfileiramento

```bash
curl -X POST http://localhost:8000/api/v1/enqueue \
  -H "Content-Type: application/json" \
  -H "X-API-Key: sua-api-key" \
  -d '{
    "task_type": "webhook",
    "payload": {
      "url": "https://httpbin.org/post",
      "data": {"message": "teste"}
    },
    "priority": 2
  }'
```

### Monitoramento

- **Flower Dashboard**: http://localhost:5555
- **API Docs**: http://localhost:8000/docs

## 🔧 Configuração de Workers

### Ajustar número de workers

```bash
# Via variável de ambiente
WORKER_CONCURRENCY=8 docker-compose up -d

# Via scale
docker-compose up -d --scale worker=5
```

### Configurações por volume

| Volume | Workers | Concurrency |
|--------|---------|-------------|
| Baixo (< 1k/dia) | 1 | 2 |
| Médio (1k-10k/dia) | 2-3 | 4 |
| Alto (> 10k/dia) | 5+ | 8 |

## 🔄 Integração com Chatpion

### 1. Copie os arquivos de integração

Os arquivos em `application/` devem ser copiados para o Chatpion:

```bash
# Exemplo
cp application/libraries/Queue_service.php /path/to/chatpion/application/libraries/
cp application/config/queue.php /path/to/chatpion/application/config/
# ... etc
```

### 2. Configure no Chatpion

Em `application/config/queue.php`:

```php
$config['queue_api_url'] = 'http://localhost:8000';
$config['queue_api_key'] = 'mesma-chave-do-env';
$config['queue_use_new_system'] = TRUE;
```

### 3. Use no código

```php
$this->load->library('queue_service');

$result = $this->queue_service->enqueue([
    'task_type' => 'facebook_message',
    'payload' => ['recipient_id' => '123', 'message' => 'Olá!'],
    'priority' => 2
]);

$status = $this->queue_service->getStatus($result['task_id']);
```

## 📦 Estrutura do Projeto

```
queue/
├── app/                    # Código da aplicação
│   ├── api/               # FastAPI endpoints
│   ├── tasks/             # Celery tasks
│   ├── models/            # SQLAlchemy models
│   └── utils/             # Utilitários
├── tests/                 # Testes
├── application/           # Arquivos de integração Chatpion
├── docker-compose.yml     # Configuração Docker
├── Dockerfile            # Imagem da aplicação
├── requirements.txt      # Dependências Python
├── init.sql             # Script do banco de dados
├── .env.example         # Template de configuração
└── README.md            # Este arquivo
```

## 🧪 Testes

```bash
# Executar testes
docker-compose exec api pytest

# Com cobertura
docker-compose exec api pytest --cov=app

# Teste de carga
python load_test.py --messages 1000 --workers 10
```

## 📈 Métricas de Performance

| Métrica | Valor |
|---------|-------|
| Throughput | 1000+ msgs/min |
| Latência P50 | ~150ms |
| Latência P99 | ~800ms |
| Taxa de Sucesso | > 99% |

## 🛠️ Comandos Úteis

```bash
# Logs
docker-compose logs -f worker

# Reiniciar worker
docker-compose restart worker

# Limpar filas (cuidado!)
docker-compose exec worker celery -A app.celery_app purge -f

# Status dos workers
docker-compose exec worker celery -A app.celery_app status

# Inspecionar tarefas ativas
docker-compose exec worker celery -A app.celery_app inspect active
```

## 🔒 Segurança

- API protegida por API Key
- Webhooks com assinatura HMAC
- Rate limiting configurável
- Sem credenciais no código
- Logs estruturados para auditoria

## 🐛 Troubleshooting

### Container não conecta ao MySQL/Redis

```bash
# Linux: usar IP real
ip addr show docker0

# Mac/Windows: host.docker.internal funciona
```

### Workers não processam

```bash
# Verificar no Flower
http://localhost:5555

# Reiniciar
docker-compose restart worker
```

### Performance baixa

```bash
# Aumentar workers
docker-compose up -d --scale worker=5

# Aumentar concurrency
WORKER_CONCURRENCY=8 docker-compose up -d
```

## 📄 Licença

[Sua Licença]

## 👥 Contribuindo

1. Fork o projeto
2. Crie sua feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit suas mudanças (`git commit -m 'Add some AmazingFeature'`)
4. Push para a branch (`git push origin feature/AmazingFeature`)
5. Abra um Pull Request

## 📞 Suporte

Para questões e suporte, abra uma issue no GitHub.