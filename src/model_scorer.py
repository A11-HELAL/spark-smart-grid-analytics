"""Zero-Java lightweight feature encoder, scorer, and Spark-to-JSON model exporter."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

_XGB_BOOSTER_CACHE: dict[str, Any] = {}


def _serialize_spark_node(node: Any) -> dict[str, Any]:
    """Recursively convert a Spark Java decision-tree Node into a compact JSON-serializable dict."""
    if node.numDescendants() == 0:
        return {"v": float(node.prediction())}

    split = node.split()
    split_type = split.getClass().getSimpleName()
    left = _serialize_spark_node(node.leftChild())
    right = _serialize_spark_node(node.rightChild())

    if split_type == "ContinuousSplit":
        return {
            "f": int(split.featureIndex()),
            "t": float(split.threshold()),
            "l": left,
            "r": right,
        }
    return {
        "f": int(split.featureIndex()),
        "cats": [float(c) for c in split.leftCategories()],
        "l": left,
        "r": right,
    }


def export_spark_pipeline_bundle(
    pipeline_model: Any,
    categorical_cols: list[str],
    numeric_cols: list[str],
    model_name: str,
    output_path: str | Path,
) -> dict[str, Any]:
    """Extract StringIndexer/OneHotEncoder/model internals from a fitted Spark PipelineModel to JSON."""
    stages = list(pipeline_model.stages)
    indexer_by_input: dict[str, Any] = {}
    indexer_by_output: dict[str, str] = {}
    ohe_stage = None

    for stage in stages:
        cls_name = type(stage).__name__
        if cls_name == "StringIndexerModel":
            in_col = stage.getInputCol()
            indexer_by_input[in_col] = list(stage.labels)
            indexer_by_output[stage.getOutputCol()] = in_col
        elif cls_name == "OneHotEncoderModel":
            ohe_stage = stage

    missing_cols = [c for c in categorical_cols if c not in indexer_by_input]
    if missing_cols:
        raise ValueError(f"Missing StringIndexerModel stages for categorical columns: {missing_cols}")
    if ohe_stage is None:
        raise ValueError("PipelineModel does not contain a OneHotEncoderModel stage")

    indexers = [{"col": col, "labels": indexer_by_input[col]} for col in categorical_cols]

    ohe_sizes_by_col: dict[str, int] = {}
    ohe_input_cols = list(ohe_stage.getInputCols()) if ohe_stage.isSet("inputCols") else [ohe_stage.getInputCol()]
    for in_idx_col, cat_size in zip(ohe_input_cols, ohe_stage.categorySizes):
        base_col = indexer_by_output.get(in_idx_col, in_idx_col)
        ohe_sizes_by_col[base_col] = int(cat_size)
    ohe_category_sizes = [ohe_sizes_by_col[col] for col in categorical_cols]
    ohe_drop_last = bool(ohe_stage.getDropLast())

    model_stage = stages[-1]
    model_cls = type(model_stage).__name__

    bundle: dict[str, Any] = {
        "model_name": model_name,
        "model_type": "",
        "categorical_cols": list(categorical_cols),
        "numeric_cols": list(numeric_cols),
        "indexers": indexers,
        "ohe_category_sizes": ohe_category_sizes,
        "ohe_drop_last": ohe_drop_last,
        "aggregation": "sum",
        "tree_weights": [],
        "trees": [],
        "intercept": 0.0,
        "coefficients": [],
    }

    if model_cls in ("GBTRegressionModel", "RandomForestRegressionModel"):
        bundle["model_type"] = "spark_tree_ensemble"
        bundle["aggregation"] = "sum" if model_cls == "GBTRegressionModel" else "weighted_avg"
        bundle["tree_weights"] = [float(w) for w in model_stage.treeWeights]
        bundle["trees"] = [_serialize_spark_node(tree._java_obj.rootNode()) for tree in model_stage.trees]
    elif model_cls == "SparkXGBRegressorModel" or hasattr(model_stage, "get_booster"):
        bundle["model_type"] = "spark_xgb_booster"
        booster = model_stage.get_booster()
        bundle["booster_json"] = booster.save_raw(raw_format="json").decode("utf-8")
    elif model_cls == "LinearRegressionModel" or (
        hasattr(model_stage, "coefficients") and hasattr(model_stage, "intercept")
    ):
        bundle["model_type"] = "spark_linear"
        bundle["intercept"] = float(model_stage.intercept)
        bundle["coefficients"] = [float(c) for c in model_stage.coefficients.toArray()]
    else:
        raise TypeError(f"Unsupported final Spark model stage: {model_cls}")

    out_path = Path(output_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8") as f:
        json.dump(bundle, f, separators=(",", ":"))
    return bundle


def load_bundle(path: str | Path) -> dict[str, Any]:
    """Load an exported JSON model bundle from disk."""
    with Path(path).open("r", encoding="utf-8") as f:
        return json.load(f)


def encode_features(row: dict[str, Any], bundle: dict[str, Any]) -> list[float]:
    """Encode raw feature dict into the exact PySpark OneHotEncoder + VectorAssembler feature vector."""
    features: list[float] = []
    drop_last = bool(bundle.get("ohe_drop_last", True))

    for indexer, cat_size in zip(bundle["indexers"], bundle["ohe_category_sizes"]):
        col = indexer["col"]
        labels: list[str] = indexer["labels"]
        size = cat_size - 1 if drop_last else cat_size
        vec = [0.0] * size

        raw_val = row.get(col)
        if raw_val is not None:
            str_val = str(raw_val)
            try:
                idx = labels.index(str_val)
            except ValueError:
                idx = len(labels)
            if 0 <= idx < size:
                vec[idx] = 1.0

        features.extend(vec)

    for col in bundle["numeric_cols"]:
        val = row.get(col)
        features.append(0.0 if val is None else float(val))

    return features


def _eval_tree(tree: dict[str, Any], x: list[float]) -> float:
    """Traverse a serialized decision tree iteratively on a dense feature vector."""
    node = tree
    while "v" not in node:
        val = x[node["f"]]
        if "t" in node:
            node = node["l"] if val <= node["t"] else node["r"]
        else:
            node = node["l"] if val in node["cats"] else node["r"]
    return float(node["v"])


def _get_xgb_booster(bundle: dict[str, Any]) -> Any:
    """Lazy-load and cache an xgboost.Booster from the bundle's raw JSON payload."""
    booster_json = bundle["booster_json"]
    cache_key = hashlib.sha256(booster_json.encode("utf-8")).hexdigest()
    booster = _XGB_BOOSTER_CACHE.get(cache_key)
    if booster is None:
        import xgboost as xgb

        booster = xgb.Booster()
        booster.load_model(bytearray(booster_json.encode("utf-8")))
        _XGB_BOOSTER_CACHE[cache_key] = booster
    return booster


def predict_batch(rows: list[dict[str, Any]], bundle: dict[str, Any]) -> list[float]:
    """Predict target values for a batch of raw feature dicts without Java or Spark."""
    if not rows:
        return []

    encoded = [encode_features(row, bundle) for row in rows]
    model_type = bundle["model_type"]

    if model_type == "spark_tree_ensemble":
        weights: list[float] = bundle["tree_weights"]
        trees: list[dict[str, Any]] = bundle["trees"]
        if not trees:
            return [0.0] * len(encoded)
        agg = bundle.get("aggregation", "sum")
        weight_sum = sum(weights) if agg == "weighted_avg" else 1.0
        if agg == "weighted_avg" and weight_sum == 0.0:
            return [0.0] * len(encoded)
        preds = [
            sum(w * _eval_tree(tree, x) for w, tree in zip(weights, trees)) / weight_sum
            for x in encoded
        ]
        return [float(p) for p in preds]

    if model_type == "spark_xgb_booster":
        import xgboost as xgb

        booster = _get_xgb_booster(bundle)
        # Match SparkXGBRegressor(missing=0.0) handling of sparse one-hot zero entries
        dmatrix = xgb.DMatrix(encoded, missing=0.0)
        return [float(p) for p in booster.predict(dmatrix)]

    if model_type == "spark_linear":
        intercept = float(bundle.get("intercept", 0.0))
        coeffs: list[float] = bundle["coefficients"]
        return [
            float(intercept + sum(c * v for c, v in zip(coeffs, x)))
            for x in encoded
        ]

    raise ValueError(f"Unsupported model_type in bundle: {model_type}")


def predict_one(row: dict[str, Any], bundle: dict[str, Any]) -> float:
    """Predict a single raw feature dict using the exported model bundle."""
    return predict_batch([row], bundle)[0]
