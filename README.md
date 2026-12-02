# Приложение для обработки вычислений с RabbitMQ

Проект демонстрирует обмен сообщениями между Producer и Consumer через RabbitMQ. Producer периодически генерирует задания на выполнение математических операций и отправляет их в брокер сообщений. Consumer получает задания, выполняет вычисления и записывает результаты в журнал.

Если обработать сообщение не удаётся (например, при делении на ноль или неизвестной операции), Consumer отклоняет его без повторной постановки в рабочую очередь. RabbitMQ автоматически перенаправляет такое сообщение в очередь ошибочных сообщений — Dead Letter Queue (DLQ).

## 1. Архитектура

В проекте используются следующие компоненты:

- **Producer** — каждые 5 секунд создаёт задание и публикует его в RabbitMQ.
- **RabbitMQ** — брокер сообщений, маршрутизирующий задания по ключам маршрутизации.
- **Consumer** — получает задания, выполняет вычисления и выводит результат в журнал.
- **DLQ (Dead Letter Queue)** — очередь для сообщений, которые Consumer не смог обработать.

### Маршрутизация сообщений

Producer отправляет сообщения в обменник `calculations` типа `topic`. Используются ключи маршрутизации:

| Ключ | Операция |
|---|---|
| `calc.add` | Сложение |
| `calc.subtract` | Вычитание |
| `calc.multiply` | Умножение |
| `calc.divide` | Деление |

Рабочая очередь `calculations.queue` привязана к шаблону `calc.*` и получает все четыре вида заданий.

### Обработка ошибок и DLQ

- При успешном вычислении Consumer подтверждает сообщение (`ACK`).
- При ошибке Consumer отклоняет сообщение без повторной постановки в очередь (`NACK` с `requeue=False`).
- RabbitMQ перенаправляет отклонённое сообщение через обменник `calculations.dlx` в очередь `calculations.dlq`.

Producer иногда генерирует деление на ноль специально, чтобы можно было проверить работу DLQ.

## 2. Структура проекта

```text
rabbitmq-kubernetes-app/
├── app/
│   ├── producer.py
│   ├── consumer.py
│   ├── requirements.txt
│   └── Dockerfile
├── k8s/
│   ├── rabbitmq.yaml
│   ├── app-config.yaml
│   ├── producer.yaml
│   └── consumer.yaml
├── docker-compose.yml
├── README.md
└── .gitignore
```

## 3. Требования

Для запуска через Docker Compose необходимы:

- Docker Desktop;
- Docker Compose.

Для запуска в Kubernetes дополнительно необходимы:

- Minikube;
- kubectl.

## 4. Запуск с помощью Docker Compose

Рекомендуется сначала запустить проект через Docker Compose.

Откройте PowerShell в корневой папке проекта и выполните:

```powershell
docker compose up --build -d
```

Команда соберёт образ приложения и запустит RabbitMQ, Producer и Consumer в фоновом режиме.

Проверьте состояние контейнеров:

```powershell
docker compose ps
```

Посмотрите журналы Producer и Consumer:

```powershell
docker compose logs -f producer consumer
```

В журнале Producer должны появляться сообщения о публикации заданий. Consumer будет выводить результаты вычислений или информацию об ошибках.

Чтобы остановить приложение:

```powershell
docker compose down
```

Чтобы также удалить сохранённые данные RabbitMQ:

```powershell
docker compose down -v
```

**Внимание:** команда `docker compose down -v` удаляет том с данными RabbitMQ.

## 5. Веб-интерфейс RabbitMQ

После запуска Docker Compose откройте в браузере:

http://localhost:15672

Данные для входа:

- **Логин:** `app`
- **Пароль:** `appsecret`

В интерфейсе RabbitMQ откройте раздел **Queues and Streams**. Там должны отображаться очереди:

- `calculations.queue` — очередь заданий на вычисление;
- `calculations.dlq` — очередь сообщений, обработка которых завершилась ошибкой.

Сообщения с ошибками деления на ноль должны попадать в `calculations.dlq`.

## 6. Проверка DLQ

Producer автоматически создаёт задания на деление, в том числе с нулевым делителем. Через некоторое время в журнале Consumer должна появиться ошибка деления на ноль, а сообщение должно попасть в `calculations.dlq`.

Для ручной проверки можно опубликовать сообщение с ошибкой:

```powershell
docker compose exec rabbitmq rabbitmqadmin --username=app --password=appsecret publish exchange=calculations routing_key=calc.divide payload='{"id":"manual-test","operation":"divide","a":10,"b":0}'
```

После обработки Consumer должен вывести сообщение об ошибке. Проверьте появление сообщения в DLQ через веб-интерфейс RabbitMQ.

## 7. Запуск в Kubernetes (Minikube)

Убедитесь, что Docker Desktop запущен. Все команды выполняйте в PowerShell из корневой папки проекта.

### Шаг 1. Запустите Minikube

```powershell
minikube start --driver=docker
```

### Шаг 2. Соберите и загрузите образ приложения

```powershell
docker build -t rabbitmq-demo-app:1.0 ./app
```

Загрузите образ в Minikube:

```powershell
minikube image load rabbitmq-demo-app:1.0
```

### Шаг 3. Примените Kubernetes-манифесты

```powershell
kubectl apply -f k8s/
```

### Шаг 4. Проверьте состояние ресурсов

```powershell
kubectl get pods
kubectl get deployments
kubectl get services
```

Дождитесь, пока Pod-ы RabbitMQ, Producer и Consumer перейдут в состояние `Running`.

### Шаг 5. Посмотрите журналы приложения

Журнал Producer:

```powershell
kubectl logs deployment/producer -f
```

Журнал Consumer:

```powershell
kubectl logs deployment/consumer -f
```

Остановить просмотр журнала можно сочетанием `Ctrl + C`. Это не останавливает сам Pod.

### Шаг 6. Откройте веб-интерфейс RabbitMQ

В отдельном терминале запустите перенаправление порта:

```powershell
kubectl port-forward service/rabbitmq 15672:15672
```

Не закрывайте этот терминал, пока используете веб-интерфейс.

Откройте в браузере:

http://localhost:15672

Используйте логин `app` и пароль `appsecret`.

### Шаг 7. Остановите Kubernetes-приложение

Чтобы удалить созданные ресурсы:

```powershell
kubectl delete -f k8s/
```

Чтобы остановить Minikube, сохранив кластер:

```powershell
minikube stop
```