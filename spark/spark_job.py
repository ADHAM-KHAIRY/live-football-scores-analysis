"""
Steps 4, 5, 6: Kafka -> Spark Structured Streaming -> PostgreSQL.

Reads the clean events from the Kafka topic `football_clean` as a stream,
computes the statistics and keeps six PostgreSQL tables up to date:

    match_events      every clean event
    match_scores      live score of every match
    team_stats        goals, assists, cards, substitutions per team
    goal_intervals    goals per half and per 15 minutes
    home_away_stats   goals at home vs away, per team
    weekly_goals      goals per team per week
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder.appName("football")
    .config("spark.sql.shuffle.partitions", "2")      # small data, few partitions
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ---- 1. read the Kafka topic as a stream ----------------------------------
kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "football_clean")
    .option("startingOffsets", "earliest")
    .load()
)

# ---- 2. JSON text -> columns ------------------------------------------------
SCHEMA = """event_id STRING, match_id STRING, match_date DATE, home_team STRING, away_team STRING,
            team STRING, venue STRING, event_type STRING, minute INT, half INT,
            player STRING, assist_player STRING"""

events = (
    kafka.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
    .select("e.*")
    .dropDuplicates(["event_id"])          # the feed sends some events twice
)

is_goal = F.col("event_type") == "goal"


def count_if(condition):
    """How many rows of the group fulfil the condition."""
    return F.sum(F.when(condition, 1).otherwise(0))


# ---- 3. the analytics --------------------------------------------------------

# live score of every match
match_scores = events.groupBy("match_id", "match_date", "home_team", "away_team").agg(
    count_if(is_goal & (F.col("venue") == "home")).alias("home_goals"),
    count_if(is_goal & (F.col("venue") == "away")).alias("away_goals"),
)

# totals per team
team_stats = events.groupBy("team").agg(
    count_if(is_goal).alias("goals"),
    count_if(is_goal & F.col("assist_player").isNotNull()).alias("assists"),
    count_if(F.col("event_type") == "yellow_card").alias("yellow_cards"),
    count_if(F.col("event_type") == "red_card").alias("red_cards"),
    count_if(F.col("event_type") == "substitution").alias("substitutions"),
)

# when are goals scored? minute 1-15 -> "01-15", 16-30 -> "16-30", ...
interval_start = F.floor((F.col("minute") - 1) / 15) * 15 + 1
goal_intervals = (
    events.filter(is_goal)
    .withColumn("minute_interval", F.format_string("%02d-%02d", interval_start, interval_start + 14))
    .groupBy("half", "minute_interval")
    .agg(F.count("*").alias("goals"))
)

# home vs away: how many goals does a team score per match at home / away?
# (count distinct is not allowed on a stream, so we collect the match ids in a set)
home_away_stats = (
    events.groupBy("team", "venue")
    .agg(F.size(F.collect_set("match_id")).alias("matches"), count_if(is_goal).alias("goals"))
    .withColumn("goals_per_match", F.round(F.col("goals") / F.col("matches"), 2))
)

# scores over time: goals per team in 7-day windows
weekly_goals = (
    events.filter(is_goal)
    .groupBy(F.window(F.col("match_date").cast("timestamp"), "7 days").alias("week"), "team")
    .agg(F.count("*").alias("goals"))
    .select(F.col("week.start").cast("date").alias("week_start"), "team", "goals")
)


# ---- 4. write every result to PostgreSQL ------------------------------------
def save(result, table, output_mode):
    """Start a streaming query that writes `result` into the PostgreSQL table.

    append   = each micro-batch holds only the NEW rows       -> add them
    complete = each micro-batch holds the WHOLE result table  -> replace the table
    """
    def write_batch(batch, batch_id):
        (
            batch.write.format("jdbc")
            .option("url", "jdbc:postgresql://postgres:5432/football")
            .option("dbtable", table)
            .option("user", "football")
            .option("password", "football")
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")           # complete mode: empty the table, keep it
            .mode("append" if output_mode == "append" else "overwrite")
            .save()
        )

    return (
        result.writeStream.outputMode(output_mode)
        .foreachBatch(write_batch)
        .option("checkpointLocation", f"/tmp/checkpoints/{table}")   # remembers Kafka offsets + state
        .trigger(processingTime="5 seconds")
        .start()
    )


save(events, "match_events", "append")
save(match_scores, "match_scores", "complete")
save(team_stats, "team_stats", "complete")
save(goal_intervals, "goal_intervals", "complete")
save(home_away_stats, "home_away_stats", "complete")
save(weekly_goals, "weekly_goals", "complete")

print("Spark job running: waiting for events on topic football_clean")
spark.streams.awaitAnyTermination()
