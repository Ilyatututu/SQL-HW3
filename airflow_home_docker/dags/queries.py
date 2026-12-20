import csv
import os
import shutil
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql import functions as F

BASE_DIR = Path(os.environ.get("DAG_BASE_DIR", "/opt/airflow"))
INPUT_DIR = BASE_DIR / "data"
STAGING_DIR = BASE_DIR / "data" / "staging"
RAW_DIR = STAGING_DIR / "raw"
ENRICHED_DIR = STAGING_DIR / "enriched"
OUTPUT_DIR = BASE_DIR / "output"
SOURCE_TABLES = ["bookings", "clients", "meal_plans", "room_types"]
HOTEL_CAPACITY = 300
CALENDAR_START = "2022-01-01"
CALENDAR_END = "2026-12-12"

def get_spark(app_name):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[2]")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

def read_enriched(spark):
    return spark.read.parquet(str(ENRICHED_DIR))

def save_csv(df, path):
    rows = df.collect()
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in rows:
            writer.writerow(["" if v is None else v for v in row])
    return len(rows)

def save_results(query_no, items):
    out_dir = OUTPUT_DIR / f"query_{query_no}"
    if out_dir.exists():
        shutil.rmtree(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    summary = {}
    for item_id, file_stem, title, df in items:
        n_rows = save_csv(df, out_dir / f"{file_stem}.csv")
        summary[f"{item_id} {title}"] = n_rows
        print(f"[Запрос {query_no}] пункт {item_id} «{title}»: {n_rows} строк -> {file_stem}.csv")
    return summary


Q5_ONLY_CONFIRMED = False
TOTAL_LABEL = "ИТОГО"

def run_query1(**_):
    spark = get_spark("query_1")
    try:
        confirmed = read_enriched(spark).filter(F.col("is_not_canceled") == 1)
        monthly = (confirmed.groupBy("year", "month").agg(F.round(F.avg("total_nights"), 2).alias("avg_nights"), F.count("*").alias("bookings")).orderBy("year", "month").cache())
        w = Window.partitionBy("year").orderBy(F.col("month").cast("int")).rangeBetween(-2, 0)
        moving = monthly.withColumn("moving_avg_3m", F.round(F.avg("avg_nights").over(w), 2))

        max_row = (monthly.orderBy(F.desc("avg_nights"), "year", "month").limit(1).withColumn("type", F.lit("MAX")))
        min_row = (monthly.orderBy(F.asc("avg_nights"), "year", "month").limit(1).withColumn("type", F.lit("MIN")))
        extremes = max_row.unionByName(min_row).select("type", "year", "month", "avg_nights", "bookings")
        by_room = (confirmed.groupBy("room_type_id", "room_type").agg(F.round(F.avg("total_nights"), 2).alias("avg_nights"), F.count("*").alias("bookings")).orderBy("room_type_id"))

        return save_results(1, [
            ("1.1", "1_1_avg_nights_by_month", "Cреднее количество ночей для каждого месяца в разрезе по годам", monthly),
            ("1.2", "1_2_moving_avg_3m", "Cкользящее среднее за последние 3 месяца для каждого года", moving),
            ("1.3", "1_3_max_min_month", "Месяцы с максимальной и минимальной средней продолжительностью за все время", extremes),
            ("1.4", "1_4_avg_nights_by_room_type", "Средняя продолжительность бронирования в разрезе типов номеров", by_room)
        ])
    finally:
        spark.stop()

def run_query2(**_):
    spark = get_spark("query_2")
    try:
        df = read_enriched(spark).filter(F.col("year") == 2025)
        top3 = (df.groupBy("month").agg(F.count("*").alias("total_bookings"), F.sum("is_canceled").alias("canceled_bookings")).withColumn("cancel_pct",
            F.round(F.col("canceled_bookings") / F.col("total_bookings") * 100, 2)).orderBy(F.desc("cancel_pct"), "month").limit(3))
        return save_results(2, [("2.1", "2_top3_cancel_months_2025", "ТОП-3 месяца", top3)])
    finally:
        spark.stop()

def run_query3(**_):
    spark = get_spark("query_3")
    try:
        confirmed = read_enriched(spark).filter(F.col("is_not_canceled") == 1)
        by_month = (confirmed.groupBy("year", "month").agg(F.round(F.avg("lead_time"), 2).alias("avg_lead_time"), F.count("*").alias("bookings")).orderBy("year", "month"))

        by_segment = (confirmed.groupBy("market_segment")
            .agg(
                F.count("*").alias("bookings"),
                F.round(F.avg("lead_time"), 2).alias("avg_lead_time"),
                F.min("lead_time").alias("min_lead_time"),
                F.max("lead_time").alias("max_lead_time"),
                F.round(F.stddev("lead_time"), 2).alias("stddev_lead_time"),
                F.expr("percentile(lead_time, 0.25)").alias("p25"),
                F.expr("percentile(lead_time, 0.5)").alias("median"),
                F.expr("percentile(lead_time, 0.75)").alias("p75"),
            ).orderBy("market_segment")
        )

        return save_results(3, [("3.1", "3_1_lead_time_by_month", "Средний Lead Time для каждого месяца в разрезе по годам", by_month), ("3.2", "3_2_lead_time_by_segment", "Статистика Lead Time для каждого рыночного сегмента", by_segment)])
    finally:
        spark.stop()

def run_query4(**_):
    spark = get_spark("query_4")
    try:
        confirmed = read_enriched(spark).filter(F.col("is_not_canceled") == 1)
        by_month = confirmed.groupBy("year", "month").agg(F.round(F.avg("total_revenue"), 2).alias("avg_revenue"), F.count("*").alias("bookings")).orderBy("year", "month")

        base = confirmed.select(F.col("year").cast("string").alias("year_s"), F.col("month").cast("int").alias("month"), "total_revenue")
        with_total_row = base.unionByName(base.withColumn("year_s", F.lit(TOTAL_LABEL)))
        expanded = with_total_row.unionByName(with_total_row.withColumn("month", F.lit(0)))
        pivot = expanded.groupBy("year_s").pivot("month", list(range(0, 13))).agg(F.round(F.avg("total_revenue"), 2))
        cols = [F.col("year_s").alias("year")] + [F.col(f"`{m}`").alias(f"{m:02d}") for m in range(1, 13)] + [F.col("`0`").alias(TOTAL_LABEL)]
        pivot = pivot.select(*cols).orderBy(F.when(F.col("year") == TOTAL_LABEL, 1).otherwise(0), "year")

        return save_results(4, [("4.1", "4_1_avg_revenue_by_month", "Средняя выручка для каждого месяца в разрезе каждого года", by_month), ("4.2", "4_2_pivot_avg_revenue", "PIVOT-таблица", pivot)])
    finally:
        spark.stop()

def run_query5(**_):
    spark = get_spark("query_5")
    try:
        df = read_enriched(spark)
        if Q5_ONLY_CONFIRMED:
            df = df.filter(F.col("is_not_canceled") == 1)

        repeated = df.filter(F.col("repeated_guest") == 1).cache()
        hotel_total = df.agg(F.sum("total_revenue")).first()[0] or 0.0
        rep_total = repeated.agg(F.sum("total_revenue")).first()[0] or 0.0

        summary = repeated.agg(F.count("*").alias("repeated_bookings"), F.round(F.sum("total_revenue"), 2).alias("repeated_revenue"),
        ).withColumn("hotel_total_revenue", F.lit(round(float(hotel_total), 2))) \
        .withColumn("share_of_hotel_revenue_pct",F.round(F.col("repeated_revenue") / F.lit(float(hotel_total)) * 100, 2) if hotel_total else F.lit(None).cast("double"))

        top5 = (
            repeated.orderBy(F.desc("total_revenue"), "ID").limit(5).select("ID", "client_ID", "client_name", "checkin_date", "total_nights", F.round("total_revenue", 2).alias("total_revenue"))
            .withColumn("share_of_repeated_revenue_pct", F.round(F.col("total_revenue") / F.lit(float(rep_total)) * 100, 4) if rep_total else F.lit(None).cast("double"))
            .withColumn("share_of_hotel_revenue_pct", F.round(F.col("total_revenue") / F.lit(float(hotel_total)) * 100, 4) if hotel_total else F.lit(None).cast("double")).cache()
        )

        top5_stats = top5.agg(F.round(F.sum("total_revenue"), 2).alias("top5_total"), F.round(F.avg("total_revenue"), 2).alias("top5_avg"),)
        all_stats = repeated.agg(F.round(F.avg("total_revenue"), 2).alias("repeated_avg"), F.round(F.expr("percentile(total_revenue, 0.5)"), 2).alias("repeated_median"))
        comparison = (top5_stats.crossJoin(all_stats).withColumn("top5_avg_to_avg_ratio", F.round(F.col("top5_avg") / F.col("repeated_avg"), 2))
            .withColumn("top5_avg_to_median_ratio", F.round(F.col("top5_avg") / F.col("repeated_median"), 2))
        )

        return save_results(5, [
            ("5.1", "5_1_repeated_guests_summary", "Общее количество бронирований и общую выручку по постоянным гостям", summary),
            ("5.2", "5_2_top5_bookings", "Топ-5 бронирований с наибольшей выручкой и их долю", top5),
            ("5.3", "5_3_top5_vs_avg_median", "Топ-5 со средними и медианными значениями", comparison)
        ])
    finally:
        spark.stop()

def run_query6(**_):
    spark = get_spark("query_6")
    try:
        enriched = read_enriched(spark)
        date_range = enriched.agg(
            F.min("booking_date").alias("min_booking_date"),
            F.max("booking_date").alias("max_booking_date"),
            F.min("checkin_date").alias("min_checkin_date"),
            F.max("checkin_date").alias("max_checkin_date"),
            F.min("checkout_date").alias("min_checkout_date"),
            F.max("checkout_date").alias("max_checkout_date")
        )

        calendar = spark.sql(
            f"SELECT explode(sequence(to_date('{CALENDAR_START}'), to_date('{CALENDAR_END}'), "
            f"interval 1 day)) AS stay_date"
        )

        stays = (
            enriched.filter((F.col("is_not_canceled") == 1) & (F.col("total_nights") > 0) & F.col("checkin_date").isNotNull()).select(
                F.expr("explode(sequence(checkin_date, date_sub(checkout_date, 1), interval 1 day))").alias("stay_date"), "total_guests"
            )
        )
        guests_by_day = stays.groupBy("stay_date").agg(F.sum("total_guests").alias("guests"))

        daily = (
            calendar.join(guests_by_day, "stay_date", "left")
            .withColumn("guests", F.coalesce(F.col("guests"), F.lit(0)).cast("long"))
            .withColumn("occupancy_pct", F.round(F.col("guests") / F.lit(HOTEL_CAPACITY) * 100, 2))
            .orderBy("stay_date")
            .cache()
        )

        totals = daily.agg(
            F.count("*").alias("total_days"),
            F.round(F.avg("guests"), 2).alias("avg_guests_per_day"),
            F.round(F.avg("occupancy_pct"), 2).alias("avg_occupancy_pct"),
            F.max("guests").alias("max_guests"),
            F.min("guests").alias("min_guests"),
            F.sum(F.when(F.col("guests") == 0, 1).otherwise(0)).alias("empty_days"),
        )

        non_empty = daily.filter(F.col("guests") > 0)
        top_busy = non_empty.orderBy(F.desc("guests"), "stay_date").limit(5)
        top_quiet = non_empty.orderBy(F.asc("guests"), "stay_date").limit(5)

        return save_results(6, [
            ("6.1", "6_1_date_range", "Минимальная и максимальная дата в данных", date_range),
            ("6.2-6.4", "6_2_6_4_daily_occupancy", "6.2 - 6.4", daily),
            ("6.5", "6_5_totals", "Агрегированные показатели за весь период", totals),
            ("6.6a", "6_6a_top5_busiest_days", "Топ-5 дней с наибольшей загрузкой", top_busy),
            ("6.6b", "6_6b_top5_quietest_days", "Топ-5 дней с наименьшей", top_quiet),
        ])
    finally:
        spark.stop()
        