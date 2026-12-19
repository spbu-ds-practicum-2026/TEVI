# TEVI

TEVI ограничивает число запросов каждого пользователя к HTTP-сервису. В стандартной конфигурации лимит составляет **100 допусков за скользящее окно 5 секунд**. В счёт идут все допуски, включая повторные попытки после потери ответа.

## Как проходит запрос

1. Распределитель получает `POST /v1/check` и выбирает узел по Round Robin. Из свежих таблиц gossip он строит граф взаимных подтверждений Alive. Арбитр выбирает связную группу с сохранением преемственности. Новые участники проходят карантин 13 секунд.
2. Узел проверяет поколение процесса и возраст снимка, затем применяет локальную квоту пользователя `floor(L / n)`. При четырёх здоровых узлах это 25 допусков на каждом. Узлы обнаруживают отказы через SWIM и восстанавливают связи через re-probe. Для каждого соседа выдержка перед исключением из расчёта квоты начинается с локального перехода в Dead.
3. После допуска узел передаёт запрос целевому сервису. Распределитель возвращает ответ клиенту. При таймауте, ошибке соединения или HTTP 503 он может попробовать ещё до двух других узлов.

## Карта проекта

| Путь | Содержимое |
| --- | --- |
| [docs](docs/) | [Техническое решение](docs/tr.md) и [план испытаний](docs/test_plan.md) |
| [services](services/README.md) | [Docker Compose](services/docker-compose.yml) и [общая конфигурация](services/config/cluster.json) |
| [services/distributor](services/distributor/README.md) | Приём gossip, арбитраж, карантин и маршрутизация |
| [services/node](services/node/README.md) | Членство, контроль версий и ограничение запросов |
| [services/generator/services/target](services/generator/services/target/) | Целевой HTTP-сервис и его тесты |
| [services/generator/services/new_generator](services/generator/services/new_generator/README.md) | Генератор, [тестовый фреймворк](services/generator/services/new_generator/framework/README.md) и сценарии Т02–Т06 |
| [services/scripts](services/scripts/) | Скрипты запуска и интеграционные проверки |

## Подготовка

Выполняйте команды из корня репозитория в Bash. Для стенда нужны Docker Engine, Docker Compose с поддержкой `--wait`, свободный порт 8080 и curl для ручной проверки. Зависимости сервисов устанавливаются при сборке образов.

Для генератора, сценариев и автоматических тестов нужен Python 3.11+ с `venv`. Создайте окружение один раз и активируйте его в каждом новом терминале.

```bash
python3 -m venv services/.venv
source services/.venv/bin/activate
python -m pip install -r services/node/requirements.txt \
  -r services/distributor/requirements.txt \
  -r services/generator/services/new_generator/requirements.txt
```

Для тестов целевого сервиса ниже приведена отдельная установка. Узел и целевой сервис фиксируют разные версии FastAPI, Uvicorn и HTTPX.

## Запуск стенда

```bash
docker compose -f services/docker-compose.yml config --quiet
docker compose -f services/docker-compose.yml build
docker compose -f services/docker-compose.yml up -d --wait --wait-timeout 90
docker compose -f services/docker-compose.yml ps
curl -i http://127.0.0.1:8080/health
```

Проверьте статус `healthy` у шести контейнеров. После запуска процессов распределитель ждёт окончания карантина. Дождитесь события `routing_changed` со всеми четырьмя узлами в журнале распределителя. Это ожидание и контрольный запрос можно выполнить автоматически через Т01.

```bash
curl -i http://127.0.0.1:8080/v1/check \
  -H 'X-User-Id: 1' -H 'X-Request-Id: demo-1' \
  -H 'Content-Type: application/json' --data '{"message":"demo"}'
```

Штатный ответ цели — HTTP 200 с пустым телом. HTTP 429 означает исчерпание квоты, 502 — ошибку связи узла с целью, 503 — отсутствие доступного узла или исчерпание попыток.

## Генератор нагрузки

После стабилизации отправляйте запросы от двух пользователей с интервалом 0,1 секунды для каждого. Генератор печатает идентификаторы и статусы ответов. Остановите его через Ctrl+C перед запуском сценариев.

```bash
python -m services.generator.services.new_generator http://127.0.0.1:8080/v1/check --interval 0.1 --users 1 2
```

## Сценарии Т01–Т08

Запускайте по одному сценарию. Т01 и Т03–Т06 перезапускают стандартный стенд, прерывая текущий трафик. Контейнеры и тома сохраняются. После изменения кода сервисов сначала обновите образы и контейнеры командами из раздела запуска.

Для Т03–Т06 в [run_scenarios.py](services/generator/services/new_generator/run_scenarios.py) в ветке для четырёх узлов замените только имя класса в строке `scenario = ScenarioT06(config, collector, url, compose)`. Для Т02 класс выбирается автоматически.

В Т03–Т06 по умолчанию три пользователя независимо отправляют запросы каждые 20 мс. Сценарий ждёт насыщения каждого до отказа и выводит максимумы отдельно. Чтобы изменить число пользователей, передайте положительное целое число, например `ScenarioT05(config, collector, url, compose, users_count=2)` в той же строке.

| Тест | Что проверяет | Условия | Команда |
| --- | --- | --- | --- |
| Т01 | Запуск, согласование таблиц, карантин и один ответ 200 | Docker, порт 8080 свободен или занят этим стендом | `./services/scripts/run_t01.sh` |
| [Т02](services/generator/services/new_generator/T02.md) | Квоты двух пользователей и распределение нагрузки | Docker, свободный 8080, временный стенд из трёх узлов | `./services/scripts/run_t02.sh` |
| [Т03](services/generator/services/new_generator/T03-T04.md) | Остановка узла, повышение квот и перезапуск | Docker, `ScenarioT03` | `./services/scripts/run_test.sh` |
| [Т04](services/generator/services/new_generator/T03-T04.md) | Пауза и восстановление без смены поколения | Docker, `ScenarioT04` | `./services/scripts/run_test.sh` |
| [Т05](services/generator/services/new_generator/T05-T06.md) | Разделение на две пары и восстановление | Linux, локальный Docker, sudo, `ScenarioT05` | `sudo -v && ./services/scripts/run_test.sh` |
| [Т06](services/generator/services/new_generator/T05-T06.md) | Преемственность группы при переходах 4 → 2 → 1 → 3 → 4 | Linux, локальный Docker, sudo, `ScenarioT06` | `sudo -v && ./services/scripts/run_test.sh` |
| [Т07](services/scripts/T07-T08.md) | Потеря, перестановка и дублирование gossip | Python без Docker | `python -m services.scripts.test_t07` |
| [Т08](services/scripts/T07-T08.md) | Потеря ответа после допуска и повторная пересылка | Python без Docker | `python -m services.scripts.test_t08` |

- **Т02** создаёт временную копию конфигурации без n4. Квота равна 33, суммарно достижимы 99 допусков. Освободите порт командой `docker compose -f services/docker-compose.yml stop`. После теста временный проект удаляется.
- **Т05 и Т06** требуют `nsenter` и `iptables` на хосте. Выполняйте `sudo -v` в том же терминале. Docker должен быть доступен обычному пользователю. Сценарии вызывают `sudo -n` для работы с сетевыми пространствами узлов. Не запускайте весь скрипт от root.
- **Т07 и Т08 вместе** запускаются командой `bash services/scripts/run_t07_08.sh`. Скрипт активирует `services/.venv`. Проверьте обе строки `[PASS] T07` и `[PASS] T08`.

## Журналы и остановка

Т01 печатает журнал запуска до ответа клиенту. Т03–Т06 выводят команду с границами прогона. Для просмотра последних событий и сохранения полной истории используйте следующие команды.

```bash
docker compose -f services/docker-compose.yml logs --since 10m --timestamps distributor node1 node2 node3 node4
docker compose -f services/docker-compose.yml logs --no-color --timestamps > tevi.log
```

Для наблюдения в реальном времени добавьте `-f` после `logs`. При Т02 и `run_test.sh --isolated` сохраняйте консольный вывод во время испытания, например `(set -o pipefail; ./services/scripts/run_t02.sh 2>&1 | tee t02.log)`.

```bash
# Остановить с сохранением контейнеров, журналов и томов
docker compose -f services/docker-compose.yml stop
# Удалить контейнеры и сети после сохранения журналов, оставив тома поколений
docker compose -f services/docker-compose.yml down
```

## Автоматические тесты

В активном `services/.venv` запустите наборы раздельно, поскольку у узла и распределителя пакет называется `app`. Docker и sudo для этих проверок не нужны.

```bash
(cd services/node && python -m pytest -q tests)
(cd services/distributor && python -m pytest -q tests)
python -m unittest services.generator.services.new_generator.framework.tests.test_{framework,checkers,failure,partition}
```

Для целевого сервиса используйте отдельное окружение.

```bash
python3 -m venv services/.venv-target
services/.venv-target/bin/python -m pip install -r services/generator/services/target/requirements-test.txt
(cd services/generator/services/target && ../../../.venv-target/bin/python -m pytest -q)
```

Отдельную проверку образа целевого сервиса можно запустить через `sh services/generator/services/target/smoke-test.sh`. Она требует Docker и удаляет собственные временные ресурсы.
