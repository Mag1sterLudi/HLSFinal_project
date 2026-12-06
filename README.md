# Высоконагруженный сервис обработки и анализа IoT-метрик
**Стек:** Go, Redis, Kubernetes, Prometheus и Grafana

Учебный сервис на Go 1.22 для приёма потоковых метрик, кэширования в Redis и статистического анализа нагрузки. Для каждого события вычисляются rolling average RPS и CPU по 50 последним значениям. Аномалия определяется по RPS: модуль z-score текущего значения относительно предыдущего окна должен быть больше 2. При нулевом стандартном отклонении аномалией считается любое отличие от среднего значения.

HTTP-реплики передают события через Redis List одному `analytics-worker`. Поэтому все реплики используют общее окно аналитики, а `/analyze` читает последний общий результат из Redis. Воркер по-прежнему вычисляет статистику на Go через goroutine и channel.

## Структура

- `cmd/server` — HTTP-сервис и режим аналитического воркера, Redis, Prometheus, pprof.
- `internal/analytics` — потокобезопасное sliding window и z-score.
- `cmd/synthetic` — генератор размеченных данных и оценка accuracy/FPR/recall.
- `k8s` — Deployment, Service, ConfigMap, Ingress, HPA и дашборды Grafana.
- `deploy`, `monitoring` — values для Helm-чартов.
- `loadtest` — профили Locust на 500 и 1000 RPS.

## Endpoints

| Метод | Путь | Назначение |
|---|---|---|
| POST | `/ingest` | Принять JSON с `timestamp`, `CPU`, `RPS`; ответ `202` |
| GET | `/analyze` | Текущее окно, средние, z-score и признак аномалии |
| GET | `/healthz` | Liveness |
| GET | `/readyz` | Готовность сервиса и соединения с Redis |
| GET | `/metrics` | Метрики Prometheus |

Время передаётся в RFC3339, CPU — от 0 до 100, RPS — неотрицательное число. Последние метрика и аналитика сохраняются в Redis с TTL.

## Настройки

| Переменная | По умолчанию |
|---|---|
| `PORT` | `8080` |
| `REDIS_ADDR` | `localhost:6379` |
| `REDIS_PASSWORD` | пусто |
| `REDIS_DB` | `0` |
| `REDIS_QUEUE` | `iot:events` |
| `CACHE_TTL` | `10m` |
| `CHANNEL_SIZE` | `2048` |

## Локальные проверки кода

```bash
go vet ./...
go test ./...
go run ./cmd/synthetic -output synthetic.csv
```

Генератор завершается с ненулевым кодом, если accuracy не выше 70% или false positive rate не ниже 10%. Recall выводится дополнительно, чтобы высокая accuracy не скрывала пропущенные аномалии.

## Требования

- Go 1.22 или новее;
- Docker Desktop;
- Minikube, kubectl и Helm;
- Python 3 для Locust.

## Запуск в Minikube

Команды выполняются из корня проекта. Загрузка образа через `minikube image load` работает и с single-node, и с multi-node кластером.

```bash
minikube start --driver=docker --cpus=4 --memory=6g
minikube addons enable metrics-server
minikube addons enable ingress

docker build -t go-service:latest .
minikube image load go-service:latest
```

Установите Redis и примените манифесты приложения:

```bash
kubectl apply -f k8s/namespace.yaml
helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo update
helm upgrade --install redis bitnami/redis \
  --namespace iot --values deploy/redis-values.yaml --wait --timeout 5m

kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/service.yaml
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/analytics-worker.yaml
kubectl apply -f k8s/ingress.yaml
kubectl apply -f k8s/hpa.yaml

kubectl rollout status deployment/go-service -n iot --timeout=180s
kubectl rollout status deployment/analytics-worker -n iot --timeout=180s
kubectl get pods,service,ingress,hpa -n iot
```

Для HTTP-доступа запустите в служебном терминале port-forward в фоне:

```bash
kubectl port-forward -n ingress-nginx svc/ingress-nginx-controller 18080:80 &
```

В основном терминале задайте адрес:

```bash
export BASE_URL=http://127.0.0.1:18080
```

## Проверка endpoint’ов через curl

### GET `/healthz`

```bash
curl -i "$BASE_URL/healthz"
```

Ожидается HTTP 200 и `{"status":"ok"}`.

### GET `/readyz`

```bash
curl -i "$BASE_URL/readyz"
```

Ожидается HTTP 200 и `{"status":"ready"}`. Если Redis недоступен, endpoint возвращает 503.

### POST `/ingest`

```bash
curl -i -X POST "$BASE_URL/ingest" \
  -H 'Content-Type: application/json' \
  -d '{"timestamp":"2026-01-01T00:00:00Z","CPU":35.5,"RPS":120}'
```

Ожидается HTTP 202 и `{"status":"accepted"}`. Обработка выполняется асинхронно через Redis-очередь.

Проверка валидации — этот запрос должен вернуть HTTP 400:

```bash
curl -i -X POST "$BASE_URL/ingest" \
  -H 'Content-Type: application/json' \
  -d '{"timestamp":"2026-01-01T00:00:00Z","CPU":101,"RPS":120}'
```

### GET `/analyze`

```bash
sleep 1
curl -sS "$BASE_URL/analyze"
```

Ответ содержит количество событий, размер окна, rolling RPS/CPU, параметры baseline, z-score, признак и общее число аномалий.

Для проверки детектора сформируйте окно из одинаковых событий:

```bash
for i in $(seq 1 55); do
  curl -fsS -X POST "$BASE_URL/ingest" \
    -H 'Content-Type: application/json' \
    -d '{"timestamp":"2026-01-01T00:00:00Z","CPU":35,"RPS":100}' >/dev/null
done
sleep 1

curl -fsS -X POST "$BASE_URL/ingest" \
  -H 'Content-Type: application/json' \
  -d '{"timestamp":"2026-01-01T00:01:00Z","CPU":35,"RPS":400}'
sleep 1
curl -sS "$BASE_URL/analyze"
```

После 55 событий с RPS=100 отклонение RPS=400 должно дать `"anomaly":true`. При нулевой дисперсии baseline поле `z_score` равно `null`.

### GET `/metrics`

```bash
curl -sS "$BASE_URL/metrics" | grep '^iot_'
```

HTTP-реплики экспортируют ingest counter, HTTP latency и ошибки. Общие метрики rolling RPS и аномалий экспортирует `analytics-worker`; Prometheus собирает их с отдельного pod’а.

Полезные проверки обработчика и очереди:

```bash
kubectl logs -n iot deployment/analytics-worker --tail=50
kubectl exec -n iot redis-master-0 -- redis-cli LLEN iot:events
kubectl exec -n iot redis-master-0 -- redis-cli GET iot:latest_analysis
```

## Prometheus, Grafana и Alertmanager

```bash
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm repo add grafana https://grafana.github.io/helm-charts
helm repo update

helm upgrade --install prometheus prometheus-community/prometheus \
  --namespace iot --values monitoring/prometheus-values.yaml --wait --timeout 8m
helm upgrade --install grafana grafana/grafana \
  --namespace iot --values monitoring/grafana-values.yaml --wait --timeout 5m
kubectl apply -f k8s/grafana-dashboards.yaml
```

В том же служебном терминале можно запустить остальные port-forward в фоне:

```bash
kubectl port-forward -n iot svc/prometheus-server 9090:80 &
kubectl port-forward -n iot svc/grafana 3000:80 &
kubectl port-forward -n iot svc/prometheus-alertmanager 9093:9093 &
```

Адреса в браузере:

- Prometheus: `http://127.0.0.1:9090`;
- Grafana: `http://127.0.0.1:3000`, логин `admin`, пароль `iot-admin`;
- Alertmanager: `http://127.0.0.1:9093/#/alerts`.

В Grafana доступны дашборды **IoT service overview** и **IoT rolling analytics**.

## Нагрузочный тест

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r loadtest/requirements.txt

LOAD_PROFILE=smoke locust -f loadtest/locustfile.py \
  --host="$BASE_URL" --headless \
  --csv=artifacts/smoke/locust --html=artifacts/smoke/report.html
```

Обязательный профиль на 1000 RPS и 5 минут:

```bash
LOAD_PROFILE=required locust -f loadtest/locustfile.py \
  --host="$BASE_URL" --headless \
  --csv=artifacts/required/locust --html=artifacts/required/report.html
```

После теста проверьте `artifacts/<профиль>/summary.json`, HTML-отчёт, HPA и длину Redis-очереди:

```bash
kubectl get hpa,pods -n iot
kubectl exec -n iot redis-master-0 -- redis-cli LLEN iot:events
```

## Проверка в GoLand / IntelliJ IDEA

1. Откройте корень проекта как Go Modules project и выберите Go SDK 1.22 или новее.
2. Для unit-тестов откройте `internal/analytics/analytics_test.go` или `cmd/synthetic/main_test.go` и используйте зелёный значок запуска рядом с тестом. Для всех пакетов можно выполнить `go test ./...` во встроенном терминале IDE.
3. Для генератора создайте Run Configuration типа **Go Build** с package `simple-service/cmd/synthetic` и аргументом `-output synthetic.csv`.
4. Для запуска сервера из IDE при работающем Minikube пробросьте Redis:

   ```bash
   kubectl port-forward -n iot svc/redis-master 6379:6379
   ```

5. Создай Run Configuration для `simple-service/cmd/server` с environment:

   ```text
   PORT=8080
   REDIS_ADDR=localhost:6379
   REDIS_QUEUE=iot:events
   ```

   Затем используйте те же curl-запросы, но с `BASE_URL=http://127.0.0.1:8080`. Общий `analytics-worker` при этом продолжает работать в кластере.

6. Для HTTP-запросов без терминала создайте scratch-файл с расширением `.http` и вставьте, например:

   ```http
   GET http://127.0.0.1:18080/healthz
   ###
   GET http://127.0.0.1:18080/readyz
   ###
   POST http://127.0.0.1:18080/ingest
   Content-Type: application/json

   {"timestamp":"2026-01-01T00:00:00Z","CPU":35.5,"RPS":120}
   ###
   GET http://127.0.0.1:18080/analyze
   ###
   GET http://127.0.0.1:18080/metrics
   ```

   Каждый блок запускается зелёным значком слева от метода. Ответы появятся во вкладке **Services/HTTP Client** IDE.
