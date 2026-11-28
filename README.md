# Live Football Scores Analysis

Big Data project #3. Football match events (goals, assists, cards, substitutions)
are streamed, cleaned and analysed in real time.

```
 CSV file ──► Kafka ──► NiFi ──► Kafka ──► Spark ──► PostgreSQL
 (dirty)   football_raw (cleans) football_clean (statistics)  (results)
                           └──► football_rejected (rows that cannot be fixed)
```

## Run it

Needs Docker. Nothing else.

```bash
docker compose up -d --build        # start everything, wait ~1 minute for NiFi
docker compose run --rm producer    # stream the dataset into Kafka (~30 seconds)
docker compose exec -T postgres psql -U football < queries.sql    # see the results
```

| | |
|---|---|
| NiFi flow | http://localhost:8090/nifi |
| Spark job | http://localhost:4040 → tab *Structured Streaming* |
| SQL shell | `docker compose exec postgres psql -U football` |
| Slow demo (20 events/s) | `docker compose run --rm producer 20` |
| Clean messages in Kafka | `docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic football_clean --from-beginning --max-messages 5` |
| Rejected messages + reason | same command with `--topic football_rejected --property print.headers=true` |
| Stop and delete everything | `docker compose down -v` |

Run `docker compose down -v` before streaming the dataset a second time.

## Files

```
docker-compose.yml        the containers: kafka, nifi, spark, postgres (+ topic creator, producer)
data/generate_data.py     creates the dataset
data/football_events.csv  the dataset: 5,896 dirty rows
producer/producer.py      step 1    CSV -> Kafka
nifi/flow.json            step 2-3  the NiFi flow (loaded automatically when NiFi starts)
nifi/clean_event.groovy   step 2    the cleaning rules, used by the flow
spark/spark_job.py        step 4-6  Kafka -> statistics -> PostgreSQL
queries.sql               the result queries
```

---

## The whole thing explained simply

**The idea.** Imagine a stadium reporter who shouts every event of every match:
"goal for Liverpool, minute 30!". We want a scoreboard and statistics that update
*while* he is shouting, not after the season is over. That is "real-time" or
"streaming".

**The problem.** The reporter is sloppy. He writes `Man Utd`, `MAN UTD` and
`Manchester United` for the same team, sometimes repeats a line, sometimes forgets
the minute. So we need to clean before we count.

**The five parts, as a restaurant kitchen:**

| Part | Kitchen | What it really does |
|---|---|---|
| **Producer** | the delivery truck | reads the CSV and sends one row at a time, as if matches were being played now |
| **Kafka** | the conveyor belt | holds messages in order in named queues called **topics**. Whoever is ready takes the next one. Nobody waits for anybody |
| **NiFi** | the person who washes and sorts vegetables | takes each raw row, fixes it, puts it on the "clean" belt. Rotten ones go on the "rejected" belt |
| **Spark** | the cook | takes clean rows and keeps counting: goals per team, goals per half, home vs away ... |
| **PostgreSQL** | the plates on the counter | normal SQL tables holding the latest numbers, ready to be queried |

**Why Kafka twice?** One belt before washing (`football_raw`), one after
(`football_clean`). Each worker only knows the belt, not the other workers. If
Spark stops for a minute, rows just wait on the belt; nothing is lost.

**What NiFi does to one row** (the file `nifi/clean_event.groovy`):

```
before: E00670, M045, 14/09/2025, Man Utd,           Everton, everton, SUB,                85
after : E00670, M045, 2025-09-14, Manchester United, Everton, Everton, away, substitution, 85, half 2
```

The NiFi flow has only four boxes (open http://localhost:8090/nifi):

1. **ConsumeKafka** – take a raw row from `football_raw`
2. **ExecuteScript** – run the cleaning rules on it
3. **PublishKafka** – cleaned OK → `football_clean`
4. **PublishKafka** – could not be fixed → `football_rejected`, with the reason

This is **ETL**: **E**xtract (1), **T**ransform (2), **L**oad (3, 4).

**What Spark does.** Every 5 seconds it takes the new clean rows (a
"micro-batch"), updates its running totals and rewrites the result tables. It is
normal `groupBy` + `count`, except the input never ends.

**Words you will be asked about**

- **Topic** – a named queue in Kafka. We have three.
- **Offset** – the position of a message in a topic. A reader remembers its offset, so it continues where it stopped.
- **FlowFile** – one piece of data travelling through NiFi (here: one event).
- **Processor** – one box in NiFi that does one job. Boxes are connected by **relationships** (`success`, `failure`).
- **Structured Streaming** – Spark treats the stream as a table that keeps growing.
- **Micro-batch** – the small group of new rows Spark handles every 5 seconds.
- **Output mode** – `append`: write only the new rows (used for `match_events`). `complete`: write the whole result again (used for the statistics).
- **Checkpoint** – a folder where Spark saves its offsets and totals, so a restart does not start from zero or count twice.
- **Window** – grouping by time; `weekly_goals` uses 7-day windows.
- **Watermark** – "how long do we wait for late events before closing a window". We do not need one, because `complete` mode keeps every window anyway. In `append`/`update` mode you would need it.
- **dropDuplicates** – the feed sends some events twice; Spark keeps only the first of each `event_id`.

---

## The data

Simulated (not real results): one season, 20 teams, 380 matches, made-up players.
Created by `data/generate_data.py`, which also breaks it on purpose.

Columns: `event_id, match_id, match_date, home_team, away_team, team, event_type, minute, player, assist_player`

| What is wrong | Example | What happens |
|---|---|---|
| Event type spelling | `Goal`, `G`, `YC`, `SUB` | fixed → `goal`, `yellow_card`, `red_card`, `substitution` |
| Team spelling | `MAN UTD`, `  Chelsea `, `Spurs` | fixed → full name |
| Three date formats | `17/08/2025`, `Aug 17, 2025` | fixed → `2025-08-17` |
| Minute format | `67'`, `45+2` | fixed → `67`, `45` |
| Player name | `SAMIR OLSEN`, `N/A`, empty | fixed → `Samir Olsen`, or `NULL` |
| Missing id (31 rows) | empty `event_id` | rejected: `missing_id` |
| Not a match event (32) | `corner`, `???` | rejected: `unknown_event` |
| Team not in the match (33) | `TBD`, empty | rejected: `unknown_team` |
| Impossible minute (39) | `-5`, `130`, `abc` | rejected: `bad_minute` |
| Impossible date (40) | `32/13/2025`, empty | rejected: `bad_date` |
| Same row sent twice (214) | | removed by Spark (`dropDuplicates`) |

NiFi also adds two columns: `venue` (home/away) and `half` (1/2).

**5,896 raw rows → 175 rejected → 5,721 clean messages → 5,507 unique events.**

## The results (PostgreSQL tables)

| Table | Answers |
|---|---|
| `match_events` | every clean event |
| `match_scores` | the live score of every match |
| `team_stats` | goals, assists, yellow cards, red cards, substitutions per team |
| `goal_intervals` | goals per half and per 15 minutes |
| `home_away_stats` | goals per match at home vs away, per team |
| `weekly_goals` | goals per team per week (scores over time) |

On this dataset: 972 goals; 454 in the first half, 518 in the second; home teams
score 1.44 per match, away teams 1.12.

---

## Who does what

Six people, six stages of the pipeline. Everyone owns one part completely: builds
it, tests it, and answers the questions about it in the discussion.

| Who | Owns | Files | Work | Must be able to explain |
|---|---|---|---|---|
| **Adham** | The data | `data/` | Design the columns. Write the generator: simulate matches, then add every kind of dirt. Write "The data" section above. | Where the data comes from. Every problem in the table and why it is realistic. Why some rows can be fixed and others not. |
| **Hamza** | Kafka + producer | `producer/`, `kafka` and `kafka-init` in `docker-compose.yml` | Set up the broker and the three topics. Write the producer. Show messages with the console consumer. | Topic, partition, offset, producer, consumer, consumer group. Why Kafka sits between every stage. What KRaft is. |
| **Abdo** | NiFi flow | `nifi/flow.json`, `nifi` in `docker-compose.yml` | Build the four processors in the NiFi UI, configure and connect them, export the flow. Demo the UI (queues, counters, data provenance). | FlowFile, processor, relationship, ETL. Each property he set. What happens when Kafka is down (the retry loop). |
| **Belal** | Cleaning rules | `nifi/clean_event.groovy` | One rule for every problem in Adham's table. Decide fix vs reject. Add `venue` and `half`. | Every function in the script, line by line. How a row ends up in `success` or `failure`. Why rejected rows are kept, not deleted. |
| **Baraa** | Spark streaming | `spark/spark_job.py` parts 1, 2, 4, `spark/Dockerfile` | Read Kafka as a stream, parse the JSON, remove duplicates, write to PostgreSQL. | Structured Streaming, micro-batch, `foreachBatch`, append vs complete, checkpoint, why the jars are in the Dockerfile. |
| **Helmy** | Analytics + database | `spark/spark_job.py` part 3, `queries.sql` | The five statistics, the SQL queries, and reading the results ("more goals in the second half because ..."). | Each `groupBy`. Why `collect_set` instead of count distinct. Window and watermark. What each table means. |

**The links between people** (agree on these first, then everyone can work alone):

- Adham ↔ Belal: the list of problems. Every dirt type Adham adds needs a rule from Belal.
- Hamza ↔ Abdo: topic names, and that one message = one row as JSON.
- Belal ↔ Baraa: the exact fields of a clean message (the `SCHEMA` in `spark_job.py`).
- Baraa ↔ Helmy: the `events` DataFrame and the `save()` function.

**Everyone**, whatever their part: can run the three commands at the top, and can
explain the section "The whole thing explained simply" without reading it.
