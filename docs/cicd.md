\# CI/CD — MoodLog Microservices



\## 1. Общая информация



Для автоматизации сборки, тестирования и публикации Docker-образа используется GitHub Actions.



Workflow находится в `.github/workflows/ci-cd.yml`.



\## 2. Запуск pipeline



Pipeline автоматически запускается при:

\- Push в ветку `main`.

\- Создании Pull Request в ветку `main`.



\## 3. Этапы CI



1\. \*\*Checkout\*\* — получение исходного кода репозитория.

2\. \*\*Python Setup\*\* — установка Python 3.12.

3\. \*\*Dependencies\*\* — установка зависимостей из `services/requirements.txt`.

4\. \*\*Docker Compose\*\* — сборка и запуск микросервисной системы.

5\. \*\*Health Check\*\* — ожидание готовности API Gateway.

6\. \*\*Integration Tests\*\* — запуск интеграционных тестов командой `python -m unittest discover -s tests -v`.

7\. \*\*Cleanup\*\* — остановка контейнеров после выполнения тестов.



\## 4. Этап CD



После успешного выполнения тестов при Push в `main`:

\- Настраивается Docker Buildx.

\- Выполняется авторизация в GitHub Container Registry.

\- Собирается Docker-образ из `services/Dockerfile`.

\- Образ публикуется в GHCR.



Адрес опубликованного образа:



`ghcr.io/romasha18/moodlog-microservices:latest`



Дополнительно образ получает тег с SHA коммита.



\## 5. Безопасность



Для авторизации используется автоматически предоставляемый GitHub Actions секрет `GITHUB\_TOKEN`.



В workflow настроены разрешения:

\- `contents: read`

\- `packages: write`



Пароли и токены не хранятся в исходном коде.



\## 6. Локальный запуск тестов



Сначала запустить систему:



```bash

docker compose up --build -d

```



Затем выполнить тесты:



```bash

python -m unittest discover -s tests -v

```



Остановить систему:



```bash

docker compose down

```



\## 7. Проверка результата



Результаты выполнения pipeline доступны во вкладке \*\*Actions\*\* GitHub-репозитория.



Опубликованный Docker-образ доступен во вкладке Packages репозитория или профиля GitHub.

