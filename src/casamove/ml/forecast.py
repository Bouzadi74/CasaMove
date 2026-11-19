"""Train and evaluate chronological demand forecasts on the CasaMove grid."""

import argparse
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import Imputer, OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from casamove.batch.demand import demand_settings, reference_codes, split_boundaries
from casamove.config import load_config

HISTORY = ["lag_1", "lag_48", "lag_336", "mean_4"]
NUMERIC = [
    "demand", "calendar_month", "calendar_day_of_week", "calendar_slot",
    "population_2024", "households_2024", "area_km2", "density_per_km2",
]
METHODS = ("linear", "random_forest", "gbt")
INFERENCE_TYPES = dict(zip(
    ["zone_id", "slot_start", *NUMERIC, *HISTORY],
    ["string", "timestamp", "bigint", "int", "int", "bigint",
     "double", "double", "double", "double", "bigint", "bigint", "bigint", "double"],
))


def baseline_predictions(train, rows, grid, label, minutes, timezone):
    def target_calendar(frame):
        local = F.from_utc_timestamp("target_slot_start", timezone)
        return frame.withColumn("target_calendar_slot", F.hour(local) * (60 // minutes)
                                + F.floor(F.minute(local) / minutes))

    keys = ["zone_id", "target_calendar_slot"]
    means = target_calendar(train).groupBy(*keys).agg(F.avg(label).alias("slot_mean"))
    zones = train.groupBy("zone_id").agg(F.avg(label).alias("zone_mean"))
    overall = train.agg(F.avg(label).alias("overall_mean"))
    weekly = grid.select(
        "zone_id", F.expr("slot_start + INTERVAL 7 DAYS").alias("target_slot_start"),
        F.col("demand").alias("weekly"),
    )
    predictions = (target_calendar(rows).join(F.broadcast(means), keys, "left")
                   .join(F.broadcast(zones), "zone_id", "left").crossJoin(overall)
                   .join(weekly, ["zone_id", "target_slot_start"], "left"))
    fallback = F.coalesce("slot_mean", "zone_mean", "overall_mean")
    return predictions.withColumn("historical", fallback).withColumn("weekly", F.coalesce("weekly", fallback))


def scores(frame, label, prediction, by_zone=False):
    error = F.col(prediction) - F.col(label)
    groups = ["zone_id"] if by_zone else []
    result = frame.groupBy(*groups).agg(
        F.count("*").alias("rows"),
        F.count(prediction).alias("predictions"),
        F.sqrt(F.avg(error * error)).alias("rmse"),
        F.avg(F.abs(error)).alias("mae"),
        F.sum(F.when(F.col(prediction) < 0, 1).otherwise(0)).alias("negative"),
        F.sum(F.when(F.col(label) == 0, 1).otherwise(0)).alias("zero_rows"),
        F.avg(F.when(F.col(label) == 0, error)).alias("zero_bias"),
    )
    records = (result.sort("zone_id") if by_zone else result).collect()
    if not records or any(row.rows == 0 or row.predictions != row.rows for row in records):
        raise ValueError(f"Prédictions manquantes pour {prediction}")
    return records


def pipeline(estimator):
    imputed = [f"{name}_imputed" for name in HISTORY]
    return Pipeline(stages=[
        StringIndexer(inputCol="zone_id", outputCol="zone_index", handleInvalid="error"),
        OneHotEncoder(inputCols=["zone_index"], outputCols=["zone_vector"]),
        Imputer(inputCols=HISTORY, outputCols=imputed, strategy="median"),
        VectorAssembler(inputCols=["zone_vector", *NUMERIC, *imputed], outputCol="features"),
        estimator,
    ])


def model_candidates(label, seed):
    return {
        "linear": [LinearRegression(labelCol=label, regParam=value, maxIter=25) for value in (0.01, 0.1)],
        "random_forest": [RandomForestRegressor(labelCol=label, seed=seed, numTrees=20, maxDepth=depth)
                          for depth in (4, 7)],
        "gbt": [GBTRegressor(labelCol=label, seed=seed, maxIter=20, maxDepth=depth) for depth in (3, 5)],
    }


def audit(grid, features, config, codes):
    start, end, minutes = demand_settings(config)
    train_end, validation_end = split_boundaries(config)
    expected_grid = int((end - start).total_seconds() // (60 * minutes)) * len(codes)
    if {row.zone_id for row in grid.select("zone_id").distinct().collect()} != set(codes):
        raise ValueError("Codes de zones Gold incompatibles")
    key = F.struct("zone_id", "slot_start")
    grid_stats = grid.agg(F.count("*"), F.countDistinct(key), F.min("demand"),
                          F.sum(F.when(F.col("demand") == 0, 1).otherwise(0))).first()
    valid_slots = grid.where(
        F.col("slot_start").isNotNull()
        & F.col("demand").isNotNull()
        & (F.col("slot_start") >= F.lit(str(start)).cast("timestamp"))
        & (F.col("slot_start") < F.lit(str(end)).cast("timestamp"))
        & (F.unix_timestamp("slot_start") % (60 * minutes) == 0)
        & (F.col("slot_start") == F.date_trunc("minute", "slot_start"))
    ).count()
    if tuple(grid_stats[:3]) != (expected_grid, expected_grid, 0) or valid_slots != expected_grid:
        raise ValueError(f"Grille Gold incompatible : {grid_stats}")
    label = config["project"]["target_column"]
    expected_split = (F.when(F.col("target_slot_start") < F.lit(str(train_end)).cast("timestamp"), "train")
                      .when(F.col("target_slot_start") < F.lit(str(validation_end)).cast("timestamp"), "validation")
                      .otherwise("test"))
    target_grid = grid.select("zone_id", F.col("slot_start").alias("target_slot_start"),
                              F.col("demand").alias("observed_target"))
    aligned = features.join(target_grid, ["zone_id", "target_slot_start"], "left")
    bad = (~F.col(label).eqNullSafe(F.col("observed_target"))
           | ~F.col("target_slot_start").eqNullSafe(F.expr(f"slot_start + INTERVAL {minutes} MINUTES"))
           | ~F.col("split").eqNullSafe(expected_split) | F.col(label).isNull())
    if (features.count() != expected_grid - len(codes)
            or features.select("zone_id", "slot_start").distinct().count() != expected_grid - len(codes)
            or aligned.where(bad).limit(1).count()):
        raise ValueError("Table ML incompatible avec la grille ou le split")
    print(f"Grille : {expected_grid} lignes, {grid_stats[3]} zéros", flush=True)
    features.groupBy("split").agg(
        F.min("target_slot_start"), F.max("target_slot_start"), F.count("*")
    ).orderBy(F.min("target_slot_start")).show(truncate=False)


def emit(method, frame, label, prediction):
    records = {
        "method": method, "split": "validation",
        "global": scores(frame, label, prediction)[0].asDict(),
    }
    print(json.dumps(records, ensure_ascii=False), flush=True)
    return records["global"]


def write_json(path, data):
    temporary = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    temporary.write_text(json.dumps(data, indent=2), encoding="utf-8")
    temporary.replace(path)


def run(stage, config_path, verify):
    config = load_config(config_path)
    root = Path(config_path).resolve().parent.parent
    label = config["project"]["target_column"]
    minutes = config["project"]["slot_minutes"]
    timezone = config["project"]["source_timezone"]
    model_root = root / config["paths"]["models"]
    spark = SparkSession.builder.appName(f"casamove-ml-{stage.lower()}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        grid = spark.read.parquet(config["hdfs"]["gold_demand"])
        features = spark.read.parquet(config["hdfs"]["ml_features"])
        train = features.where("split = 'train'").cache()
        validation = features.where("split = 'validation'").cache()
        if stage in ("Baselines", "All"):
            audit(grid, features, config, reference_codes(config, root))
            validation_baselines = baseline_predictions(train, validation, grid, label, minutes, timezone).cache()
            for name in ("weekly", "historical"):
                emit(name, validation_baselines, label, name)
        if stage == "Models" and not verify:
            run_id = uuid4().hex
            bundle = model_root / run_id
            bundle.mkdir(parents=True)
            winners = {}
            print(f"Spark {spark.version}, {spark.sparkContext.master}, "
                  f"{spark.sparkContext.defaultParallelism} partitions par défaut", flush=True)
            for name, candidates in model_candidates(label, config["ml"]["random_seed"]).items():
                best_score = (float("inf"), float("inf"))
                best_model = None
                for candidate in candidates:
                    start = monotonic()
                    fitted = pipeline(candidate).fit(train)
                    seconds = round(monotonic() - start, 2)
                    result = emit(name, fitted.transform(validation), label, "prediction")
                    params = {param.name: value for param, value in candidate.extractParamMap().items()}
                    print(json.dumps({"method": name, "fit_seconds": seconds, "parameters": params}), flush=True)
                    score = (result["rmse"], result["mae"])
                    if score < best_score:
                        best_score = score
                        best_model = fitted
                        winners[name] = {**result, "fit_seconds": seconds, "parameters": params}
                if best_model is None:
                    raise ValueError(f"Aucun score de validation exploitable pour {name}")
                best_model.save((bundle / name).as_uri())
            chosen = min(winners, key=lambda name: (winners[name]["rmse"], winners[name]["mae"], name))
            write_json(model_root / "selection.json", {
                "run_id": run_id, "chosen": chosen, "validation": winners,
            })
        if stage in ("Models", "Evaluation", "All"):
            selection = json.loads((model_root / "selection.json").read_text(encoding="utf-8"))
            print(f"Spark {spark.version}, modèle sélectionné : {selection['chosen']}", flush=True)
            print(json.dumps(selection, ensure_ascii=False), flush=True)
            bundle = model_root / selection["run_id"]
            models = {name: PipelineModel.load((bundle / name).as_uri()) for name in METHODS}
            inference = validation.select(*INFERENCE_TYPES)
            if dict(inference.dtypes) != INFERENCE_TYPES:
                raise ValueError(f"Schéma d’inférence incompatible : {inference.schema.simpleString()}")
            for name, model in models.items():
                probe = model.transform(inference.limit(1)).select("prediction").first()
                if probe is None or probe.prediction is None:
                    raise ValueError(f"Échec du contrôle d'inférence : {name}")
            print(inference.schema.simpleString(), flush=True)
            if stage in ("Evaluation", "All"):
                report = bundle / "test-results.json"
                if verify or report.is_file():
                    results = json.loads(report.read_text(encoding="utf-8"))
                    codes = set(reference_codes(config, root))
                    expected_rows = features.where("split = 'test'").count()
                    if set(results) != {"weekly", "historical", *METHODS} or any(
                        {zone["zone_id"] for zone in result["zones"]} != codes
                        or len(result["zones"]) != len(codes)
                        or result["global"]["rows"] != expected_rows
                        or sum(zone["rows"] for zone in result["zones"]) != expected_rows
                        for result in results.values()
                    ):
                        raise ValueError("Résultats test incomplets")
                else:
                    test = features.where("split = 'test'").cache()
                    baselines = baseline_predictions(train, test, grid, label, minutes, timezone)
                    predictions = {name: (baselines, name) for name in ("weekly", "historical")}
                    predictions.update({name: (model.transform(test), "prediction") for name, model in models.items()})
                    results = {}
                    for name, (frame, column) in predictions.items():
                        results[name] = {
                            "global": scores(frame, label, column)[0].asDict(),
                            "zones": [row.asDict() for row in scores(frame, label, column, by_zone=True)],
                        }
                    for result in results.values():
                        for zone in result["zones"]:
                            zone["low_count"] = zone["rows"] < config["ml"]["min_zone_test_rows"]
                    write_json(report, results)
                print(f"{'Méthode':<16} {'Lignes':>8} {'RMSE':>10} {'MAE':>10}")
                for name, result in results.items():
                    global_score = result["global"]
                    print(f"{name:<16} {global_score['rows']:>8} "
                          f"{global_score['rmse']:>10.4f} {global_score['mae']:>10.4f}")
                print(f"Scores par zone : {report}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=("Baselines", "Models", "Evaluation", "All"))
    parser.add_argument("--config", default="config/casamove.yaml")
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    run(args.stage, args.config, args.verify)
