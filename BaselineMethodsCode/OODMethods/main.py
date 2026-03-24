import os
import warnings

import numpy as np
import torch

from Utils import prepare_datasets
from Train import train_source_model
from BotRGCNModel import FaithfulSATA
# from RGTModel import FaithfulSATA
from Evulate import evaluate_model, adaptive_tune_target

TEXT_EMBEDDING_DIM = 768
PROFILE_FEATURE_DIM = 33
HIDDEN_DIM = 256
DROPOUT = 0.30
warnings.filterwarnings("ignore")

# =========================================================
# Paths
# =========================================================
# Cresci-2015 training source domain

OUTPUT_DIR = "BaselineMethodsCode/OODMethods/Results"

# =========================================================
# Constants
# =========================================================

NUM_CLASSES = 2
RANDOM_SEEDS = [42, 43, 44, 45, 46]
# RANDOM_SEEDS = [0, 1, 2, 3, 4]
DEVICE = torch.device("cuda" if torch.cuda.is_available() else "cpu")
print(f"Using device: {DEVICE}")


# =========================================================
# Utilities
# =========================================================
def set_seed(seed: int):
    torch.manual_seed(seed)
    np.random.seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed(seed)
        torch.cuda.manual_seed_all(seed)



def aggregate_metrics(metrics_list, keys=None):
    if keys is None:
        keys = ["accuracy", "macro_precision", "macro_recall", "macro_f1"]

    mean_dict, std_dict = {}, {}
    for key in keys:
        values = [m[key] for m in metrics_list if key in m]
        if values:
            mean_dict[key] = float(np.mean(values))
            std_dict[key] = float(np.std(values))
    return mean_dict, std_dict



def print_metrics(metrics: dict, prefix: str):
    print(
        f"{prefix} | "
        f"Acc={metrics['accuracy']:.4f}, "
        f"Macro-P={metrics['macro_precision']:.4f}, "
        f"Macro-R={metrics['macro_recall']:.4f}, "
        f"Macro-F1={metrics['macro_f1']:.4f}"
    )





# =========================================================
# Main
# =========================================================
def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    all_source_train_metrics = []
    all_target_test_before_metrics = []
    all_target_test_after_metrics = []

    per_seed_results = []

    for run_id, seed in enumerate(RANDOM_SEEDS, start=1):
        print("\n" + "=" * 90)
        print(f"Run {run_id}/{len(RANDOM_SEEDS)} | seed = {seed}")
        print("=" * 90)
        set_seed(seed)

        data = prepare_datasets(seed)

        num_relations = int(
            max(data["source_edge_type"].max().item(), data["target_edge_type"].max().item())
        ) + 1

        source_model = FaithfulSATA(
            text_dim=TEXT_EMBEDDING_DIM,
            value_dim=PROFILE_FEATURE_DIM,
            hidden_dim=HIDDEN_DIM,
            num_relations=num_relations,
            num_classes=NUM_CLASSES,
            dropout=DROPOUT,
        ).to(DEVICE)

        source_model, source_history = train_source_model(
            model=source_model,
            Xs_text=data["Xs_text"],
            Xs_value=data["Xs_value"],
            ys=data["ys"],
            source_edge_index=data["source_edge_index"],
            source_edge_type=data["source_edge_type"],
            source_train_idx=data["source_train_idx"],
            Xt_text=data["Xt_text"],
            Xt_value=data["Xt_value"],
            yt=data["yt"],
            target_edge_index=data["target_edge_index"],
            target_edge_type=data["target_edge_type"],
            target_val_idx=data["target_val_idx"],
        )

        source_train_metrics, _ = evaluate_model(
            source_model,
            X_text=data["Xs_text"],
            X_value=data["Xs_value"],
            y=data["ys"],
            edge_index=data["source_edge_index"],
            edge_type=data["source_edge_type"],
            idx=data["source_train_idx"],
            dataset_name="Source-Train (Cresci-15 Full)",
        )
        all_source_train_metrics.append(source_train_metrics)
        print_metrics(source_train_metrics, prefix=f"[Seed {seed}] Source train(full)")

        target_test_before_metrics, _ = evaluate_model(
            source_model,
            X_text=data["Xt_text"],
            X_value=data["Xt_value"],
            y=data["yt"],
            edge_index=data["target_edge_index"],
            edge_type=data["target_edge_type"],
            idx=data["target_test_idx"],
            dataset_name="Target-Test BEFORE Adapt (Twibot-20)",
        )
        all_target_test_before_metrics.append(target_test_before_metrics)
        print_metrics(target_test_before_metrics, prefix=f"[Seed {seed}] Target test before adapt")

        adapted_test_model, _ = adaptive_tune_target(
            source_model=source_model,
            Xt_text=data["Xt_text"],
            Xt_value=data["Xt_value"],
            target_edge_index=data["target_edge_index"],
            target_edge_type=data["target_edge_type"],
            adapt_idx=data["target_test_idx"],
            dataset_name="Test Split (Twibot-20)",
        )

        target_test_after_metrics, _ = evaluate_model(
            adapted_test_model,
            X_text=data["Xt_text"],
            X_value=data["Xt_value"],
            y=data["yt"],
            edge_index=data["target_edge_index"],
            edge_type=data["target_edge_type"],
            idx=data["target_test_idx"],
            dataset_name="Target-Test AFTER Adapt (Twibot-20)",
        )
        all_target_test_after_metrics.append(target_test_after_metrics)
        print_metrics(target_test_after_metrics, prefix=f"[Seed {seed}] Target test after adapt")

        per_seed_results.append(
            {
                "seed": seed,
                "source_train_metrics": source_train_metrics,
                "target_test_before_metrics": target_test_before_metrics,
                "target_test_after_metrics": target_test_after_metrics,
            }
        )

    source_train_mean, source_train_std = aggregate_metrics(all_source_train_metrics)
    target_test_before_mean, target_test_before_std = aggregate_metrics(all_target_test_before_metrics)
    target_test_after_mean, target_test_after_std = aggregate_metrics(all_target_test_after_metrics)

    print("\n" + "=" * 90)
    print("5-seed summary")
    print("=" * 90)

    print("Source train(full) (Cresci-15):")
    for k, v in source_train_mean.items():
        print(f"  {k}: {v:.4f} ± {source_train_std[k]:.4f}")


    print("\nTarget test BEFORE adaptation (Twibot-20):")
    for k, v in target_test_before_mean.items():
        print(f"  {k}: {v:.4f} ± {target_test_before_std[k]:.4f}")

    print("\nTarget test AFTER adaptation (Twibot-20):")
    for k, v in target_test_after_mean.items():
        print(f"  {k}: {v:.4f} ± {target_test_after_std[k]:.4f}")


if __name__ == "__main__":
    main()
