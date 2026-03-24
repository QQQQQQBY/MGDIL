import os
import json
from datetime import datetime

import numpy as np
from sklearn.ensemble import RandomForestClassifier, AdaBoostClassifier
from sklearn.svm import SVC
from sklearn.tree import DecisionTreeClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from sklearn.model_selection import train_test_split
from sklearn.metrics import accuracy_score, precision_recall_fscore_support

# =========================
# Paths
# =========================
TRAIN_DATA_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/train.npy"
TEST_DATA_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/test.npy"
TEST_DATA_WITH_SOURCE_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/test_with_source.npy"
OUTPUT_DIR = "BaselineMethodsCode/MLMethods/Results"

# =========================
# Config
# =========================
SOURCE_MAP = {
    0: "Twibot-20",
    1: "Fox8-2023",
}

SEEDS = [42, 43, 44, 45, 46]
METRICS = ["accuracy", "macro_precision", "macro_recall", "macro_f1"]


def compute_metrics(y_true, y_pred):
    # 1. Compute metrics
    macro_precision, macro_recall, macro_f1, _ = precision_recall_fscore_support(
        y_true, y_pred, average="macro", zero_division=0
    )
    acc = accuracy_score(y_true, y_pred)
    return {
        "accuracy": float(acc),
        "macro_precision": float(macro_precision),
        "macro_recall": float(macro_recall),
        "macro_f1": float(macro_f1),
    }


def evaluate_model(model, X, y):
    # 1. Predict
    y_pred = model.predict(X)
    # 2. Compute metrics
    return compute_metrics(y, y_pred)


def load_data(seed):
    # 1. Load training set
    train_data = np.load(TRAIN_DATA_PATH)
    X_train = train_data[:, :-1]
    y_train = train_data[:, -1].astype(int)
    # 2. Load test set
    test_data = np.load(TEST_DATA_PATH)
    X_all = test_data[:, :-1]
    y_all = test_data[:, -1].astype(int)

    source_test = None
    source_val = None
    # 3. Load test set with source information
    if os.path.exists(TEST_DATA_WITH_SOURCE_PATH):
        test_with_source = np.load(TEST_DATA_WITH_SOURCE_PATH)
        source_all = test_with_source[:, -1].astype(int)
        # 4. Split test set into validation set and test set, while maintaining source information
        X_val, X_test, y_val, y_test, source_val, source_test = train_test_split(
            X_all,
            y_all,
            source_all,
            test_size=0.8,
            random_state=seed,
            stratify=y_all,
        )
    else:
        X_val, X_test, y_val, y_test = train_test_split(
            X_all,
            y_all,
            test_size=0.8,
            random_state=seed,
            stratify=y_all,
        )
    # 5. Return data
    return {
        "X_train": X_train,
        "y_train": y_train,
        "X_val": X_val,
        "y_val": y_val,
        "X_test": X_test,
        "y_test": y_test,
        "source_val": source_val,
        "source_test": source_test,
    }


def build_models(seed):
    # 1. Build models
    return {
        "RandomForest": RandomForestClassifier(
            n_estimators=100,
            max_depth=20,
            random_state=seed,
            n_jobs=-1,
        ),
        "SVM": make_pipeline(
            StandardScaler(),
            SVC(
                kernel="rbf",
                C=1.0,
                gamma="scale",
            ),
        ),
        "DecisionTree": DecisionTreeClassifier(
            max_depth=20,
            random_state=seed,
        ),
        "AdaBoost": AdaBoostClassifier(
            n_estimators=100,
            learning_rate=1.0,
            random_state=seed,
        ),
    }


def run_one_seed(seed):
    # 1. Load data
    data = load_data(seed)
    # 2. Build models
    models = build_models(seed)
    # 3. Run models
    seed_result = {}

    for model_name, model in models.items():
        # 1. Fit model
        model.fit(data["X_train"], data["y_train"])

        # 2. Evaluate validation set
        val_metrics = evaluate_model(model, data["X_val"], data["y_val"])
        # 3. Evaluate test set
        test_metrics = evaluate_model(model, data["X_test"], data["y_test"])
        # 4. Evaluate test set by source
        test_by_source = {}
        if data["source_test"] is not None:
            for source_id, source_name in SOURCE_MAP.items():
                mask = data["source_test"] == source_id
                if np.sum(mask) == 0:
                    continue
                # 1. Evaluate test set by source
                source_metrics = evaluate_model(
                    model,
                    data["X_test"][mask],
                    data["y_test"][mask],
                )
                source_metrics["num_samples"] = int(np.sum(mask))
                test_by_source[source_name] = source_metrics

        # 4. Return result
        seed_result[model_name] = {
            "validation": val_metrics,
            "test": test_metrics,
            "test_by_source": test_by_source,
        }

    return seed_result, data


def summarize_seed_results(seed_results):
    # 1. Summarize results
    summary = {}
    if not seed_results:
        return summary
    # 2. Get model names
    model_names = seed_results[0].keys()
    # 3. Summarize results
    for model_name in model_names:
        # 1. Initialize summary
        summary[model_name] = {
            "validation": {},
            "test": {},
            "test_by_source": {},
        }

        # 2. Summarize validation and test results
        for split_name in ["validation", "test"]:
            # 1. Get metrics for each split
            for metric in METRICS:
                values = np.array(
                    [seed_result[model_name][split_name][metric] for seed_result in seed_results],
                    dtype=float,
                )
                summary[model_name][split_name][metric] = {
                    "mean": float(values.mean()),
                    "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
                }

        # 3. Summarize test results by source
        for source_name in SOURCE_MAP.values():
            # 1. Check if source values exist
            source_values_exist = any(
                source_name in seed_result[model_name]["test_by_source"]
                for seed_result in seed_results
            )
            # 2. If no source values exist, skip
            if not source_values_exist:
                continue

            summary[model_name]["test_by_source"][source_name] = {}
            for metric in METRICS:
                # 1. Get metrics for each source
                values = np.array(
                    [
                        seed_result[model_name]["test_by_source"][source_name][metric]
                        for seed_result in seed_results
                        if source_name in seed_result[model_name]["test_by_source"]
                    ],
                    dtype=float,
                )
                # 2. Compute mean and std for each metric
                summary[model_name]["test_by_source"][source_name][metric] = {
                    "mean": float(values.mean()),
                    "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
                }

    return summary


def print_one_seed_result(seed, result):
    # 1. Print one seed result
    print("\n" + "=" * 80)
    print(f"Seed {seed}")
    print("=" * 80)

    for model_name, metrics in result.items():
        print(f"\n{model_name}")
        print(
            f"  Validation: "
            f"acc={metrics['validation']['accuracy']:.4f}, "
            f"mp={metrics['validation']['macro_precision']:.4f}, "
            f"mr={metrics['validation']['macro_recall']:.4f}, "
            f"mf1={metrics['validation']['macro_f1']:.4f}"
        )
        print(
            f"  Test:       "
            f"acc={metrics['test']['accuracy']:.4f}, "
            f"mp={metrics['test']['macro_precision']:.4f}, "
            f"mr={metrics['test']['macro_recall']:.4f}, "
            f"mf1={metrics['test']['macro_f1']:.4f}"
        )

        if metrics["test_by_source"]:
            for source_name, source_metrics in metrics["test_by_source"].items():
                print(
                    f"  {source_name}: "
                    f"acc={source_metrics['accuracy']:.4f}, "
                    f"mp={source_metrics['macro_precision']:.4f}, "
                    f"mr={source_metrics['macro_recall']:.4f}, "
                    f"mf1={source_metrics['macro_f1']:.4f}, "
                    f"n={source_metrics['num_samples']}"
                )


def print_summary(summary):
    print("\n" + "=" * 80)
    print("5-seed summary (mean ± std)")
    print("=" * 80)

    for model_name, model_summary in summary.items():
        print(f"\n{model_name}")
        print("  Validation:")
        for metric in METRICS:
            stats = model_summary["validation"][metric]
            print(f"    {metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")

        print("  Test:")
        for metric in METRICS:
            stats = model_summary["test"][metric]
            print(f"    {metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")

        if model_summary["test_by_source"]:
            print("  Test by source:")
            for source_name, source_metrics in model_summary["test_by_source"].items():
                print(f"    {source_name}:")
                for metric in METRICS:
                    stats = source_metrics[metric]
                    print(f"      {metric:<14}: {stats['mean']:.4f} ± {stats['std']:.4f}")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    all_seed_results = []
    last_data = None

    for seed in SEEDS:
        # 1. Run one seed
        result, data = run_one_seed(seed)
        all_seed_results.append(result)
        last_data = data
        print_one_seed_result(seed, result)
    # 2. Summarize results
    summary = summarize_seed_results(all_seed_results)
    print_summary(summary)

    # 3. Save results
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    results_path = os.path.join(OUTPUT_DIR, f"ml_models_5seeds_{timestamp}.json")

    output = {
        "timestamp": timestamp,
        "seeds": SEEDS,
        "data_info": {
            "train_samples": int(last_data["X_train"].shape[0]),
            "validation_samples": int(last_data["X_val"].shape[0]),
            "test_samples": int(last_data["X_test"].shape[0]),
            "feature_dim": int(last_data["X_train"].shape[1]),
        },
        "seed_results": all_seed_results,
        "summary": summary,
    }

    with open(results_path, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2, ensure_ascii=False)

    print(f"\nResults saved to: {results_path}")


if __name__ == "__main__":
    main()