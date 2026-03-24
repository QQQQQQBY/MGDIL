import os
import json
import copy
import random
import warnings
from datetime import datetime

import numpy as np
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import Dataset, DataLoader
from sklearn.metrics import accuracy_score, precision_recall_fscore_support
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler

warnings.filterwarnings("ignore")

# =========================
# Paths
# =========================
TRAIN_DATA_PATH = "BaselineMethodsCode/NNMethods/Meta_Tweet_Dataset/cresci15_17_merged_features.npy"
TEST_DATA_PATH = "BaselineMethodsCode/NNMethods/Meta_Tweet_Dataset/twibot20_fox8_merged_features.npy"
TEST_WITH_SOURCE_PATH = "BaselineMethodsCode/NNMethods/Meta_Tweet_Dataset/twibot20_fox8_merged_features_with_source.npy"
OUTPUT_DIR = "BaselineMethodsCode/MLP_Roberta/Results"

# =========================
# Constants
# =========================
SOURCE_MAP = {
    0: "Twibot-20",
    1: "Fox8-2023",
}

TEXT_DIM = 768
VALUE_DIM = 33

SEEDS = [42, 43, 44, 45, 46]

BATCH_SIZE = 64
HIDDEN_DIM = 256
DROPOUT = 0.3
LR = 1e-3
WEIGHT_DECAY = 1e-5
NUM_EPOCHS = 200
PATIENCE = 15

DEVICE = torch.device("cuda" if torch.cuda.is_available() else "cpu")


def set_seed(seed: int):
    random.seed(seed)
    np.random.seed(seed)
    torch.manual_seed(seed)
    torch.cuda.manual_seed_all(seed)
    torch.backends.cudnn.deterministic = True
    torch.backends.cudnn.benchmark = False


class DualBranchMLP(nn.Module):
    def __init__(self, text_dim=TEXT_DIM, value_dim=VALUE_DIM, hidden_dim=HIDDEN_DIM, dropout=DROPOUT):
        super().__init__()

        self.text_branch = nn.Sequential(
            nn.Linear(text_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, hidden_dim // 2),
            nn.ReLU(),
            nn.Dropout(dropout),
        )

        self.value_branch = nn.Sequential(
            nn.Linear(value_dim, hidden_dim // 2),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim // 2, hidden_dim // 4),
            nn.ReLU(),
            nn.Dropout(dropout),
        )

        fusion_dim = hidden_dim // 2 + hidden_dim // 4
        self.classifier = nn.Sequential(
            nn.Linear(fusion_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, 2),
        )

    def forward(self, text_x, value_x):
        text_out = self.text_branch(text_x)
        value_out = self.value_branch(value_x)
        fused = torch.cat([text_out, value_out], dim=1)
        return self.classifier(fused)


class FeatureDataset(Dataset):
    def __init__(self, text_x, value_x, y):
        self.text_x = torch.tensor(text_x, dtype=torch.float32)
        self.value_x = torch.tensor(value_x, dtype=torch.float32)
        self.y = torch.tensor(y, dtype=torch.long)

    def __len__(self):
        return len(self.y)

    def __getitem__(self, idx):
        return self.text_x[idx], self.value_x[idx], self.y[idx]


def make_loader(text_x, value_x, y, batch_size=BATCH_SIZE, shuffle=False):
    dataset = FeatureDataset(text_x, value_x, y)
    return DataLoader(dataset, batch_size=batch_size, shuffle=shuffle)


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


def evaluate(model, loader):
    model.eval()
    all_preds, all_labels = [], []

    with torch.no_grad():
        for text_x, value_x, y in loader:
            text_x = text_x.to(DEVICE)
            value_x = value_x.to(DEVICE)
            y = y.to(DEVICE)

            logits = model(text_x, value_x)
            preds = torch.argmax(logits, dim=1)

            all_preds.extend(preds.cpu().numpy())
            all_labels.extend(y.cpu().numpy())

    return compute_metrics(np.array(all_labels), np.array(all_preds))


def load_and_split_data(seed: int):
    # Train data: [features..., label]
    train_data = np.load(TRAIN_DATA_PATH)
    X_train = train_data[:, :-1]
    y_train = train_data[:, -1].astype(int)

    X_train_text = X_train[:, :TEXT_DIM]
    X_train_value = X_train[:, TEXT_DIM:]

    # Test data: [features..., label, source_id]
    test_data = np.load(TEST_DATA_PATH)
    X_all = test_data[:, :-2]
    y_all = test_data[:, -2].astype(int)
    source_all = test_data[:, -1].astype(int)

    X_all_text = X_all[:, :TEXT_DIM]
    X_all_value = X_all[:, TEXT_DIM:]

    # Split provided test set -> validation (20%) + test (80%)
    (
        X_val_text,
        X_test_text,
        X_val_value,
        X_test_value,
        y_val,
        y_test,
        source_val,
        source_test,
    ) = train_test_split(
        X_all_text,
        X_all_value,
        y_all,
        source_all,
        test_size=0.8,
        random_state=seed,
        stratify=y_all,
    )

    # Standardize only numerical features
    scaler = StandardScaler()
    X_train_value = scaler.fit_transform(X_train_value)
    X_val_value = scaler.transform(X_val_value)
    X_test_value = scaler.transform(X_test_value)

    return {
        "X_train_text": X_train_text,
        "X_train_value": X_train_value,
        "y_train": y_train,
        "X_val_text": X_val_text,
        "X_val_value": X_val_value,
        "y_val": y_val,
        "X_test_text": X_test_text,
        "X_test_value": X_test_value,
        "y_test": y_test,
        "source_val": source_val,
        "source_test": source_test,
        "scaler": scaler,
    }


def train_one_seed(seed: int):
    set_seed(seed)
    data = load_and_split_data(seed)

    train_loader = make_loader(
        data["X_train_text"], data["X_train_value"], data["y_train"], shuffle=True
    )
    val_loader = make_loader(
        data["X_val_text"], data["X_val_value"], data["y_val"], shuffle=False
    )
    test_loader = make_loader(
        data["X_test_text"], data["X_test_value"], data["y_test"], shuffle=False
    )

    model = DualBranchMLP().to(DEVICE)
    criterion = nn.CrossEntropyLoss()
    optimizer = optim.Adam(model.parameters(), lr=LR, weight_decay=WEIGHT_DECAY)

    best_val_acc = -1.0
    best_epoch = 0
    best_state = None
    patience_counter = 0

    for epoch in range(1, NUM_EPOCHS + 1):
        model.train()
        for text_x, value_x, y in train_loader:
            text_x = text_x.to(DEVICE)
            value_x = value_x.to(DEVICE)
            y = y.to(DEVICE)

            optimizer.zero_grad()
            logits = model(text_x, value_x)
            loss = criterion(logits, y)
            loss.backward()
            optimizer.step()

        val_metrics = evaluate(model, val_loader)
        val_acc = val_metrics["accuracy"]

        if val_acc > best_val_acc:
            best_val_acc = val_acc
            best_epoch = epoch
            best_state = copy.deepcopy(model.state_dict())
            patience_counter = 0
        else:
            patience_counter += 1

        if patience_counter >= PATIENCE:
            break

    model.load_state_dict(best_state)

    final_val_metrics = evaluate(model, val_loader)
    final_test_metrics = evaluate(model, test_loader)

    test_by_source = {}
    for source_id, source_name in SOURCE_MAP.items():
        mask = data["source_test"] == source_id
        if np.sum(mask) == 0:
            continue

        source_loader = make_loader(
            data["X_test_text"][mask],
            data["X_test_value"][mask],
            data["y_test"][mask],
            shuffle=False,
        )
        source_metrics = evaluate(model, source_loader)
        source_metrics["num_samples"] = int(np.sum(mask))
        test_by_source[source_name] = source_metrics

    # Save best model for this seed
    model_dir = os.path.join(OUTPUT_DIR, "saved_models")
    os.makedirs(model_dir, exist_ok=True)
    model_path = os.path.join(model_dir, f"dual_branch_mlp_seed_{seed}.pt")
    torch.save(
        {
            "seed": seed,
            "model_state_dict": model.state_dict(),
            "model_config": {
                "text_dim": TEXT_DIM,
                "value_dim": VALUE_DIM,
                "hidden_dim": HIDDEN_DIM,
                "dropout": DROPOUT,
            },
            "scaler": data["scaler"],
            "best_epoch": best_epoch,
            "best_val_accuracy": best_val_acc,
        },
        model_path,
    )

    return {
        "seed": seed,
        "best_epoch": best_epoch,
        "validation": final_val_metrics,
        "test": final_test_metrics,
        "test_by_source": test_by_source,
        "model_path": model_path,
    }


def summarize_results(seed_results):
    metric_names = ["accuracy", "macro_precision", "macro_recall", "macro_f1"]

    summary = {
        "overall_test": {},
        "by_source_test": {},
    }

    # Overall summary
    for metric in metric_names:
        values = np.array([r["test"][metric] for r in seed_results], dtype=float)
        summary["overall_test"][metric] = {
            "mean": float(values.mean()),
            "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
        }

    # Per-source summary
    for source_name in SOURCE_MAP.values():
        source_runs = [
            r["test_by_source"][source_name]
            for r in seed_results
            if source_name in r["test_by_source"]
        ]
        if not source_runs:
            continue

        summary["by_source_test"][source_name] = {}
        for metric in metric_names:
            values = np.array([r[metric] for r in source_runs], dtype=float)
            summary["by_source_test"][source_name][metric] = {
                "mean": float(values.mean()),
                "std": float(values.std(ddof=1)) if len(values) > 1 else 0.0,
            }

    return summary


def print_seed_result(result):
    print(f"\nSeed {result['seed']}")
    print(f"  Best epoch: {result['best_epoch']}")
    print(f"  Validation: "
          f"acc={result['validation']['accuracy']:.4f}, "
          f"mp={result['validation']['macro_precision']:.4f}, "
          f"mr={result['validation']['macro_recall']:.4f}, "
          f"mf1={result['validation']['macro_f1']:.4f}")
    print(f"  Test:       "
          f"acc={result['test']['accuracy']:.4f}, "
          f"mp={result['test']['macro_precision']:.4f}, "
          f"mr={result['test']['macro_recall']:.4f}, "
          f"mf1={result['test']['macro_f1']:.4f}")

    for source_name, metrics in result["test_by_source"].items():
        print(f"  {source_name}: "
              f"acc={metrics['accuracy']:.4f}, "
              f"mp={metrics['macro_precision']:.4f}, "
              f"mr={metrics['macro_recall']:.4f}, "
              f"mf1={metrics['macro_f1']:.4f}, "
              f"n={metrics['num_samples']}")


def print_summary(summary):
    print("\n" + "=" * 80)
    print("Overall test summary across 5 seeds")
    print("=" * 80)
    for metric, stats in summary["overall_test"].items():
        print(f"{metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")

    print("\n" + "=" * 80)
    print("Per-source test summary across 5 seeds")
    print("=" * 80)
    for source_name, metrics in summary["by_source_test"].items():
        print(f"\n{source_name}")
        for metric, stats in metrics.items():
            print(f"{metric:<16}: {stats['mean']:.4f} ± {stats['std']:.4f}")


def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    print(f"Using device: {DEVICE}")

    seed_results = []
    for seed in SEEDS:
        result = train_one_seed(seed)
        seed_results.append(result)
        print_seed_result(result)

    summary = summarize_results(seed_results)
    print_summary(summary)

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    results_path = os.path.join(OUTPUT_DIR, f"dual_branch_mlp_5seeds_{timestamp}.json")

    with open(results_path, "w", encoding="utf-8") as f:
        json.dump(
            {
                "seeds": SEEDS,
                "seed_results": seed_results,
                "summary": summary,
            },
            f,
            indent=2,
            ensure_ascii=False,
        )

    print(f"\nResults saved to: {results_path}")


if __name__ == "__main__":
    main()