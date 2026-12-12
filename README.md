# Spark and Kafka exercises

A PySpark pipeline that generates vehicle sensor events, enriches them with vehicle details, detects alerts, and prints windowed alert statistics. It uses Spark 3.4.0 and Kafka 2.8.1 in Docker. The exercise dimensions and Spark checkpoints are stored locally under `data/`.

| Exercise | Result |
| --- | --- |
| [ex1.py](ex1.py) | Writes seven car models to `data/dims/car_models/` as Parquet |
| [ex2.py](ex2.py) | Writes seven car colors to `data/dims/car_colors/` as Parquet |
| [ex3.py](ex3.py) | Generates 20 cars with unique car IDs and saves them to `data/dims/cars/` |
| [ex4.py](ex4.py) | Sends one JSON sensor event per car in each round to `sensors-sample` |
| [ex5.py](ex5.py) | Joins sensor events with the car, model, and color dimensions, calculates `expected_gear = round(speed / 30)`, and publishes to `samples-enriched` |
| [ex6.py](ex6.py) | Forwards alerts to `alert-data` when speed exceeds 120, actual gear differs from expected gear, or RPM exceeds 6000 |
| [ex7.py](ex7.py) | Reads `alert-data` and `anomaly-alerts` when available, then prints 15-minute event-time statistics to the console |

## Run locally

From the repository folder, start Docker Compose and generate the dimensions:

```bash
docker compose up -d
docker compose exec dev_env python3 ex1.py
docker compose exec dev_env python3 ex2.py
docker compose exec dev_env python3 ex3.py
```

Once [Kafdrop](http://localhost:9003) is available, run one command per terminal in this order. The streaming jobs and generator stay active until interrupted.

| Terminal | Command |
| --- | --- |
| Counter | `docker compose exec dev_env python3 ex7.py` |
| Alert detection | `docker compose exec dev_env python3 ex6.py` |
| Enrichment | `docker compose exec dev_env python3 ex5.py` |
| Generator | `docker compose exec dev_env python3 ex4.py` |

Kafdrop displays the Kafka topics. Alert counts and maximums print in the counter terminal. Spark saves each streaming job’s progress in its own folder under `data/checkpoints/`.

## Sample results

The dimension runs produced seven model rows, seven color rows, and 20 cars with unique IDs. In a recorded test, the alert filter retained 5,250 of 5,560 enriched messages. These are Kafka message counts, including a replay of the same input from separate enrichment checkpoints.

Two rows from the counter’s console output are shown below. Each row covers 15 minutes, and windows advance in one-minute steps. Times are UTC.

| Window start | Window end | Rows | Black | White | Silver | Max speed | Max gear | Max RPM |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 17:29 | 17:44 | 940 | 44 | 70 | 0 | 200 | 7 | 7986 |
| 18:00 | 18:15 | 3890 | 291 | 395 | 0 | 200 | 7 | 8000 |

The sample color dimension contains Gray and has no Silver entry. The counter keeps the requested Silver metric separate.
