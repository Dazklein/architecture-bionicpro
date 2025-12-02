
### Как проверить

1. Запустить Apache Airflow (http://localhost:8080):
```bash
docker-compose -f .\airflow\docker-compose.yaml up -d
```

2. Запустить DAG.

3. Остановить Apache Airflow:
```bash
docker-compose -f .\airflow\docker-compose.yaml down
```

4. Запустить фронтенд с Keycloak и апи:
```bash
docker-compose up -d
```

Ссылочки:
- http://localhost:3000 - фронт
- http://localhost:8080 - KC
- http://localhost:8000 - апи бэк
