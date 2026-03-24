import os
import json
import copy
import pickle
import warnings
from datetime import datetime

import numpy as np
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.neural_network import MLPClassifier
from sklearn.metrics import accuracy_score, precision_recall_fscore_support, f1_score
from tqdm import tqdm
warnings.filterwarnings("ignore")

# =========================
# Paths
# =========================
TRAIN_DATA_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/train.npy"
TEST_DATA_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/test.npy"
TEST_WITH_SOURCE_PATH = "BaselineMethodsCode/MLMethods/MetaFeatures/test_with_source.npy"
OUTPUT_DIR = "BaselineMethodsCode/NNMethods/Results"

SOURCE_MAP = {
    0: "Twibot-20",
    1: "Fox8-2023",
}

SEEDS = [42, 43, 44, 45, 46]

# =========================
# MLP Config
# =========================
MLP_CONFIG = {
    "hidden_layer_sizes": (256, 128),
    "activation": "relu",
    "solver": "adam",
    "alpha": 1e-4,
    "learning_rate_init": 1e-3,
    "max_iter": 1,          # train 1 epoch each time, manual checkpointing
    "warm_start": True,     # continue training from previous epoch
    "early_stopping": False,
    "verbose": False,
}

MAX_EPOCHS = 500
PATIENCE = 10


def compute_metrics(y_true, y_pred):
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
    y_pred = model.predict(X)
    return compute_metrics(y, y_pred)


def build_stratify_labels(y, source_ids=None):
    """
    Prefer stratifying by (label, source) together, so both class balance
    and source balance are more stable after the split.
    Fallback to label-only stratification if any combined group is too small.
    """
    if source_ids is None:
        return y

    combo = np.array([f"{yy}_{ss}" for yy, ss in zip(y, source_ids)])
    _, counts = np.unique(combo, return_counts=True)

    if np.all(counts >= 2):
        return combo
    return y


def load_and_split_data(seed):
    # Load train
    train_data = np.load(TRAIN_DATA_PATH)
    X_train = train_data[:, :-1]
    y_train = train_data[:, -1].astype(int)

    # Load test
    test_data = np.load(TEST_DATA_PATH)
    X_all = test_data[:, :-1]
    y_all = test_data[:, -1].astype(int)

    # Load source ids if available
    source_ids_all = None
    if os.path.exists(TEST_WITH_SOURCE_PATH):
        test_with_source = np.load(TEST_WITH_SOURCE_PATH)
        if len(test_with_source) != len(test_data):
            raise ValueError("test.npy and test_with_source.npy have different numbers of samples.")
        source_ids_all = test_with_source[:, -1].astype(int)

    # Split test set -> validation (20%) + test (80%)
    indices = np.arange(len(X_all))
    stratify_labels = build_stratify_labels(y_all, source_ids_all)

    val_idx, test_idx = train_test_split(
        indices,
        test_size=0.8,
        random_state=seed,
        stratify=stratify_labels,
    )

    X_val, y_val = X_all[val_idx], y_all[val_idx]
    X_test, y_test = X_all[test_idx], y_all[test_idx]

    source_val = source_ids_all[val_idx] if source_ids_all is not None else None
    source_test = source_ids_all[test_idx] if source_ids_all is not None else None

    # Standardize using training set only
    scaler = StandardScaler()
    X_train = scaler.fit_transform(X_train)
    X_val = scaler.transform(X_val)
    X_test = scaler.transform(X_test)

    return X_train, y_train, X_val, y_val, X_test, y_test, source_val, source_test, scaler


def train_one_seed(seed, save_model=True):
    X_train, y_train, X_val, y_val, X_test, y_test, source_val, source_test, scaler = load_and_split_data(seed)

    config = dict(MLP_CONFIG)
    config["random_state"] = seed
    model = MLPClassifier(**config)

    best_model = None
    best_val_acc = -1.0
    best_val_macro_f1 = -1.0
    best_epoch = 0
    patience_counter = 0
    history = []

    for epoch in range(1, MAX_EPOCHS + 1):
        model.fit(X_train, y_train)

        val_pred = model.predict(X_val)
        val_acc = accuracy_score(y_val, val_pred)
        val_macro_f1 = f1_score(y_val, val_pred, average="macro", zero_division=0)

        history.append({
            "epoch": epoch,
            "val_accuracy": float(val_acc),
            "val_macro_f1": float(val_macro_f1),
        })

        improved = (
            val_acc > best_val_acc
            or (np.isclose(val_acc, best_val_acc) and val_macro_f1 > best_val_macro_f1)
        )

        if improved:
            best_val_acc = val_acc
            best_val_macro_f1 = val_macro_f1
            best_epoch = epoch
            best_model = copy.deepcopy(model)
            patience_counter = 0
        else:
            patience_counter += 1

        if patience_counter >= PATIENCE:
            break

    # Final evaluation
    val_metrics = evaluate_model(best_model, X_val, y_val)
    test_metrics = evaluate_model(best_model, X_test, y_test)

    test_by_source = {}
    if source_test is not None:
        for source_id, source_name in SOURCE_MAP.items():
            mask = source_test == source_id
            if np.sum(mask) == 0:
                continue
            source_metrics = evaluate_model(best_model, X_test[mask], y_test[mask])
            source_metrics["num_samples"] = int(np.sum(mask))
            test_by_source[source_name] = source_metrics

    # Save best model
    model_path = None
    if save_model:
        model_dir = os.path.join(OUTPUT_DIR, "saved_models")
        os.makedirs(model_dir, exist_ok=True)
        model_path = os.path.join(model_dir, f"mlp_seed_{seed}.pkl")
        with open(model_path, "wb") as f:
            pickle.dump(
                {
                    "model": best_model,
                    "scaler": scaler,
                    "seed": seed,
                    "best_epoch": best_epoch,
                    "best_val_accuracy": best_val_acc,
                    "config": config,
                },
                f,
            )

    return {
        "seed": seed,
        "best_epoch": best_epoch,
        "best_val_accuracy": float(best_val_acc),
        "validation": val_metrics,
        "test": test_metrics,
        "test_by_source": test_by_source,
        "model_path": model_path,
        "history": history,
    }


def summarize_across_seeds(seed_results):
    metrics = ["accuracy", "macro_precision", "macro_recall", "macro_f1"]

    summary = {
        "overall_test": {},
        "by_source_test": {}
    }

    # Overall test summary
    for metric in metrics:
        values = np.array([r["test"][metric] for r in seed_results], dtype=float)
        summary["overall_test"][metric] = {
            "mean": float(values.mean()),
            "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
        }

    # Source-wise test summary
    all_sources = set()
    for r in seed_results:
        all_sources.update(r["test_by_source"].keys())

    for source_name in sorted(all_sources):
        summary["by_source_test"][source_name] = {}
        for metric in metrics:
            values = []
            for r in seed_results:
                if source_name in r["test_by_source"]:
                    values.append(r["test_by_source"][source_name][metric])

            values = np.array(values, dtype=float)
            summary["by_source_test"][source_name][metric] = {
                "mean": float(values.mean()),
                "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
            }

    return summary


def print_seed_result(result):
    print("=" * 80)
    print(f"Seed: {result['seed']}")
    print(f"Best epoch: {result['best_epoch']}")
    print(f"Best validation accuracy: {result['best_val_accuracy']:.4f}")

    print("\nValidation:")
    for k, v in result["validation"].items():
        print(f"  {k}: {v:.4f}")

    print("\nTest (Overall):")
    for k, v in result["test"].items():
        print(f"  {k}: {v:.4f}")

    if result["test_by_source"]:
        print("\nTest (By Source):")
        for source_name, metrics in result["test_by_source"].items():
            print(f"  {source_name} (n={metrics['num_samples']}):")
            print(f"    accuracy: {metrics['accuracy']:.4f}")
            print(f"    macro_precision: {metrics['macro_precision']:.4f}")
            print(f"    macro_recall: {metrics['macro_recall']:.4f}")
            print(f"    macro_f1: {metrics['macro_f1']:.4f}")

    if result["model_path"] is not None:
        print(f"\nSaved model: {result['model_path']}")
    print("=" * 80)


def print_summary(summary):
    print("\n" + "=" * 80)
    print("5-seed summary (Test Overall)")
    print("=" * 80)
    for metric, stats in summary["overall_test"].items():
        print(f"{metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")

    if summary["by_source_test"]:
        print("\n" + "=" * 80)
        print("5-seed summary (Test By Source)")
        print("=" * 80)
        for source_name, metric_dict in summary["by_source_test"].items():
            print(f"\n{source_name}")
            for metric, stats in metric_dict.items():
                print(f"{metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    seed_results = []
    for seed in tqdm(SEEDS):
        result = train_one_seed(seed, save_model=True)
        seed_results.append(result)
        print_seed_result(result)

    summary = summarize_across_seeds(seed_results)
    print_summary(summary)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    save_path = os.path.join(OUTPUT_DIR, f"mlp_5seeds_{timestamp}.json")

    with open(save_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "timestamp": timestamp,
                "seeds": SEEDS,
                "seed_results": seed_results,
                "summary": summary,
            },
            f,
            indent=2,
            ensure_ascii=False,
        )

    print(f"\nResults saved to: {save_path}")


if __name__ == "__main__":
    main()