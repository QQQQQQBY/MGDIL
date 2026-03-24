import os
import json
import warnings
from datetime import datetime

import numpy as np
import torch
import torch.nn as nn
import torch.nn.functional as F
import torch.optim as optim

from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from torch_geometric.nn import TransformerConv

warnings.filterwarnings("ignore")

# =========================
# Path Configuration
# =========================
TRAIN_DATA_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/cresci15_merged_features.npy"
TRAIN_EDGE_INDEX_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_index.pt"
TRAIN_EDGE_TYPE_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_type.pt"

TEST_DATA_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/twibot20_merged_features.npy"
TEST_EDGE_INDEX_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_index.npy"
TEST_EDGE_TYPE_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_type.npy"

OUTPUT_DIR = "BaselineMethodsCode/GNNMethods/Results"

# =========================
# Constants
# =========================
TEXT_EMBEDDING_DIM = 768
PROFILE_FEATURE_DIM = 33
TOTAL_FEATURE_DIM = TEXT_EMBEDDING_DIM + PROFILE_FEATURE_DIM
NUM_CLASSES = 2
RANDOM_SEEDS = [42, 43, 44, 45, 46]

device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
print(f"Using device: {device}")


# =========================
# Utility Functions
# =========================
def set_seed(seed: int):
    torch.manual_seed(seed)
    np.random.seed(seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed(seed)


def load_tensor(path: str) -> torch.Tensor:
    if not os.path.exists(path):
        raise FileNotFoundError(f"File not found: {path}")
    if path.endswith(".pt"):
        obj = torch.load(path, map_location="cpu")
        return obj if isinstance(obj, torch.Tensor) else torch.as_tensor(obj)
    if path.endswith(".npy"):
        return torch.from_numpy(np.load(path))
    raise ValueError(f"Unsupported file format: {path}")


def split_features_and_labels(data: np.ndarray, name: str):
    X = data[:, :-1]
    y = data[:, -1].astype(int)
    X_text = X[:, :TEXT_EMBEDDING_DIM]
    X_value = X[:, TEXT_EMBEDDING_DIM:]
    return X_text, X_value, y


def normalize_edge_index(edge_index: torch.Tensor, name: str) -> torch.Tensor:
    edge_index = torch.as_tensor(edge_index, dtype=torch.long)

    if edge_index.ndim == 2:
        if edge_index.shape[0] == 2:
            return edge_index.contiguous()
        if edge_index.shape[1] == 2:
            return edge_index.t().contiguous()



def normalize_graph(edge_index_raw, edge_type_raw, num_nodes: int, name: str):
    edge_index = normalize_edge_index(edge_index_raw, name)
    edge_type = torch.as_tensor(edge_type_raw, dtype=torch.long).reshape(-1).contiguous()

    max_idx = edge_index.max().item()
    if max_idx >= num_nodes:
        raise ValueError(
            f"{name} edge_index out of bounds: max index {max_idx} >= num nodes {num_nodes}"
        )

    return edge_index, edge_type


def load_graph_dataset(data_path, edge_index_path, edge_type_path, name: str):
    data = np.load(data_path)
    X_text, X_value, y = split_features_and_labels(data, name)

    edge_index_raw = load_tensor(edge_index_path)
    edge_type_raw = load_tensor(edge_type_path)
    edge_index, edge_type = normalize_graph(edge_index_raw, edge_type_raw, len(X_text), name)


    return X_text, X_value, y, edge_index, edge_type

def to_tensor(x, dtype, device):
    return torch.as_tensor(x, dtype=dtype, device=device)


class SemanticAttention(nn.Module):
    def __init__(self, in_channel, num_head, hidden_size=128):
        super().__init__()
        self.num_head = num_head
        self.att_layers = nn.ModuleList(
            [
                nn.Sequential(
                    nn.Linear(in_channel, hidden_size),
                    nn.Tanh(),
                    nn.Linear(hidden_size, 1, bias=False),
                )
                for _ in range(num_head)
            ]
        )

    def forward(self, z):
        # z: [N, num_rel, in_channel]
        w = self.att_layers[0](z).mean(0)
        beta = torch.softmax(w, dim=0)
        beta = beta.expand((z.shape[0],) + beta.shape)
        output = (beta * z).sum(1)

        for i in range(1, self.num_head):
            w = self.att_layers[i](z).mean(0)
            beta = torch.softmax(w, dim=0)
            beta = beta.expand((z.shape[0],) + beta.shape)
            temp = (beta * z).sum(1)
            output += temp

        return output / self.num_head


def masked_edge_index(edge_index, edge_mask):
    return edge_index[:, edge_mask]


class RGTLayer(nn.Module):
    def __init__(self, num_edge_type, in_channel, out_channel, trans_heads, semantic_head, dropout):
        super().__init__()
        self.gate = nn.Sequential(
            nn.Linear(in_channel + out_channel, in_channel),
            nn.Sigmoid(),
        )
        self.activation = nn.ELU()
        self.transformer_list = nn.ModuleList(
            [
                TransformerConv(
                    in_channels=in_channel,
                    out_channels=out_channel,
                    heads=trans_heads,
                    dropout=dropout,
                    concat=False,
                )
                for _ in range(int(num_edge_type))
            ]
        )
        self.num_edge_type = num_edge_type
        self.semantic_attention = SemanticAttention(in_channel=out_channel, num_head=semantic_head)

    def forward(self, features, edge_index, edge_type):
        edge_index_list = []
        for i in range(self.num_edge_type):
            tmp = masked_edge_index(edge_index, edge_type == i)
            edge_index_list.append(tmp)

        semantic_embeddings = []
        for i in range(len(edge_index_list)):
            if edge_index_list[i].numel() == 0:
                continue
            u = self.transformer_list[i](features, edge_index_list[i]).flatten(1)
            a = self.gate(torch.cat((u, features), dim=1))
            output = torch.mul(torch.tanh(u), a) + torch.mul(features, (1 - a))
            semantic_embeddings.append(output.unsqueeze(1))

        if len(semantic_embeddings) == 0:
            return features

        semantic_embeddings = torch.cat(semantic_embeddings, dim=1)
        return self.semantic_attention(semantic_embeddings)


class MLP_RGT_Model(nn.Module):
    def __init__(
        self,
        text_dim=TEXT_EMBEDDING_DIM,
        value_dim=PROFILE_FEATURE_DIM,
        hidden_dim=256,
        num_relations=2,
        num_classes=NUM_CLASSES,
        dropout=0.3,
    ):
        super().__init__()
        self.dropout = dropout

        self.text_mlp = nn.Sequential(
            nn.Linear(text_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
        )
        self.value_mlp = nn.Sequential(
            nn.Linear(value_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
        )

        self.fuse = nn.Linear(hidden_dim * 2, hidden_dim)

        self.rgt1 = RGTLayer(
            num_edge_type=num_relations,
            in_channel=hidden_dim,
            out_channel=hidden_dim,
            trans_heads=4,
            semantic_head=4,
            dropout=dropout,
        )
        self.rgt2 = RGTLayer(
            num_edge_type=num_relations,
            in_channel=hidden_dim,
            out_channel=hidden_dim,
            trans_heads=4,
            semantic_head=4,
            dropout=dropout,
        )

        self.fc = nn.Linear(hidden_dim, num_classes)

    def forward(self, text_features, value_features, edge_index, edge_type, idx=None):
        h_text = self.text_mlp(text_features)
        h_value = self.value_mlp(value_features)
        h = self.fuse(torch.cat([h_text, h_value], dim=-1))

        h = self.rgt1(h, edge_index, edge_type)
        h = F.relu(h)
        h = F.dropout(h, p=self.dropout, training=self.training)

        h = self.rgt2(h, edge_index, edge_type)
        h = F.relu(h)
        h = F.dropout(h, p=self.dropout, training=self.training)

        logits = self.fc(h)
        return logits if idx is None else logits[idx]


# =========================
# Data Loading and Splitting
# =========================
def load_and_split_data(
    train_path,
    train_edge_index_path,
    train_edge_type_path,
    test_path,
    test_edge_index_path,
    test_edge_type_path,
    random_state=42,
):
    print("=" * 80)
    print("Loading data")
    print("=" * 80)

    X_train_text, X_train_value, y_train, train_edge_index, train_edge_type = load_graph_dataset(
        train_path, train_edge_index_path, train_edge_type_path, "Train/Cresci-15"
    )

    X_test_text, X_test_value, y_test, test_edge_index, test_edge_type = load_graph_dataset(
        test_path, test_edge_index_path, test_edge_type_path, "Test/Twibot-20"
    )

    indices = np.arange(len(X_test_text))
    test_indices, val_indices = train_test_split(
        indices,
        test_size=0.2,
        random_state=random_state,
        stratify=y_test,
    )

    val_idx = torch.as_tensor(val_indices, dtype=torch.long)
    test_idx = torch.as_tensor(test_indices, dtype=torch.long)

    print("\nSplit summary")
    print(f"  Validation set: {len(val_idx)}")
    print(f"  Test set: {len(test_idx)}")
    print("=" * 80)

    return (
        X_train_text,
        X_train_value,
        y_train,
        train_edge_index,
        train_edge_type,
        X_test_text,
        X_test_value,
        y_test,
        test_edge_index,
        test_edge_type,
        val_idx,
        test_idx,
    )


# =========================
# Training / Evaluation
# =========================
def train_model_full_graph(
    model,
    X_train_text,
    X_train_value,
    y_train,
    train_edge_index,
    train_edge_type,
    X_graph_text,
    X_graph_value,
    y_graph,
    graph_edge_index,
    graph_edge_type,
    train_idx,
    val_idx,
    num_epochs=200,
    learning_rate=1e-3,
    patience=15,
    weight_decay=1e-5,
):
    criterion = nn.CrossEntropyLoss()
    optimizer = optim.AdamW(model.parameters(), lr=learning_rate, weight_decay=weight_decay)
    scheduler = optim.lr_scheduler.ReduceLROnPlateau(
        optimizer, mode="min", factor=0.5, patience=5
    )

    device = next(model.parameters()).device

    X_train_text_t = to_tensor(X_train_text, torch.float32, device)
    X_train_value_t = to_tensor(X_train_value, torch.float32, device)
    y_train_t = to_tensor(y_train, torch.long, device)
    train_edge_index_t = train_edge_index.to(device)
    train_edge_type_t = train_edge_type.to(device)
    train_idx_t = train_idx.to(device)

    X_graph_text_t = to_tensor(X_graph_text, torch.float32, device)
    X_graph_value_t = to_tensor(X_graph_value, torch.float32, device)
    y_graph_t = to_tensor(y_graph, torch.long, device)
    graph_edge_index_t = graph_edge_index.to(device)
    graph_edge_type_t = graph_edge_type.to(device)
    val_idx_t = val_idx.to(device)

    best_val_loss = float("inf")
    best_state = None
    patience_counter = 0
    history = {"train_loss": [], "val_loss": [], "val_accuracy": []}

    print("\nStart training")
    print("=" * 80)

    for epoch in range(num_epochs):
        model.train()
        optimizer.zero_grad()

        train_logits = model(
            X_train_text_t, X_train_value_t,
            train_edge_index_t, train_edge_type_t,
            idx=train_idx_t,
        )
        train_loss = criterion(train_logits, y_train_t[train_idx_t])
        train_loss.backward()
        optimizer.step()

        model.eval()
        with torch.no_grad():
            val_logits = model(
                X_graph_text_t, X_graph_value_t,
                graph_edge_index_t, graph_edge_type_t,
                idx=val_idx_t,
            )
            val_labels = y_graph_t[val_idx_t]
            val_loss = criterion(val_logits, val_labels)
            val_preds = val_logits.argmax(dim=1)
            val_acc = (val_preds == val_labels).float().mean().item()

        train_loss_val = float(train_loss.item())
        val_loss_val = float(val_loss.item())

        history["train_loss"].append(train_loss_val)
        history["val_loss"].append(val_loss_val)
        history["val_accuracy"].append(val_acc)

        scheduler.step(val_loss_val)

        improved = val_loss_val < best_val_loss
        if improved:
            best_val_loss = val_loss_val
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
            patience_counter = 0
        else:
            patience_counter += 1

        mark = " *" if improved else ""
        print(
            f"Epoch [{epoch + 1}/{num_epochs}] - "
            f"Train Loss: {train_loss_val:.4f}, "
            f"Val Loss: {val_loss_val:.4f}, "
            f"Val Acc: {val_acc:.4f}{mark}"
        )

        # if patience_counter >= patience:
        #     print(f"\nEarly stopping at epoch {epoch + 1}")
        #     break

    if best_state is not None:
        model.load_state_dict(best_state, strict=True)
        print(f"\nLoaded best model (validation loss: {best_val_loss:.4f})")

    print("=" * 80)
    return model, history


def evaluate_model_full_graph(
    model,
    X_text,
    X_value,
    y,
    edge_index,
    edge_type,
    idx,
    dataset_name="Test",
):
    model.eval()
    device = next(model.parameters()).device

    X_text_t = to_tensor(X_text, torch.float32, device)
    X_value_t = to_tensor(X_value, torch.float32, device)
    y_t = to_tensor(y, torch.long, device)
    edge_index_t = edge_index.to(device)
    edge_type_t = edge_type.to(device)
    idx_t = idx.to(device)

    with torch.no_grad():
        logits = model(X_text_t, X_value_t, edge_index_t, edge_type_t, idx=idx_t)
        preds = logits.argmax(dim=1)

    labels_np = y_t[idx_t].cpu().numpy()
    preds_np = preds.cpu().numpy()

    metrics = {
        "dataset": dataset_name,
        "accuracy": float(accuracy_score(labels_np, preds_np)),
        "macro_precision": float(precision_score(labels_np, preds_np, average="macro", zero_division=0)),
        "macro_recall": float(recall_score(labels_np, preds_np, average="macro", zero_division=0)),
        "macro_f1": float(f1_score(labels_np, preds_np, average="macro", zero_division=0)),
    }

    return metrics, preds_np


def print_metrics(metrics: dict, model_name="MLP+RGCN"):
    print(f"\n{model_name} - {metrics['dataset']}:")
    print(f"  Accuracy: {metrics['accuracy']:.4f}")
    print(f"  Macro Precision: {metrics['macro_precision']:.4f}")
    print(f"  Macro Recall: {metrics['macro_recall']:.4f}")
    print(f"  Macro F1: {metrics['macro_f1']:.4f}")


METRIC_KEYS_AGGREGATE = [
    "accuracy",
    "macro_precision",
    "macro_recall",
    "macro_f1",
]


def aggregate_metrics(metrics_list):
    if not metrics_list:
        return {}, {}

    mean_dict, std_dict = {}, {}
    for key in METRIC_KEYS_AGGREGATE:
        vals = [m[key] for m in metrics_list if key in m and isinstance(m[key], (int, float))]
        if vals:
            mean_dict[key] = float(np.mean(vals))
            std_dict[key] = float(np.std(vals))
    return mean_dict, std_dict


# =========================
# Main Program
# =========================
if __name__ == "__main__":
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    all_val_metrics = []
    all_test_metrics = []

    last_training_history = None
    last_model = None
    last_scaler = None
    last_num_relations = None
    last_train_samples = None
    last_val_samples = None
    last_test_samples = None

    for run, seed in enumerate(RANDOM_SEEDS, start=1):
        print("\n" + "=" * 80)
        print(f"Run {run}/{len(RANDOM_SEEDS)}, seed = {seed}")
        print("=" * 80)

        set_seed(seed)

        (
            X_train_text,
            X_train_value,
            y_train,
            train_edge_index,
            train_edge_type,
            X_test_text,
            X_test_value,
            y_test,
            test_edge_index,
            test_edge_type,
            val_idx,
            test_idx,
        ) = load_and_split_data(
            TRAIN_DATA_PATH,
            TRAIN_EDGE_INDEX_PATH,
            TRAIN_EDGE_TYPE_PATH,
            TEST_DATA_PATH,
            TEST_EDGE_INDEX_PATH,
            TEST_EDGE_TYPE_PATH,
            random_state=seed,
        )

        train_idx = torch.arange(len(X_train_text), dtype=torch.long)

        num_relations = int(
            max(train_edge_type.max().item(), test_edge_type.max().item())
        ) + 1

        model = MLP_RGT_Model(
            text_dim=TEXT_EMBEDDING_DIM,
            value_dim=PROFILE_FEATURE_DIM,
            hidden_dim=256,
            num_relations=num_relations,
            num_classes=NUM_CLASSES,
            dropout=0.3,
        ).to(device)


        model, training_history = train_model_full_graph(
            model=model,
            X_train_text=X_train_text,
            X_train_value=X_train_value,
            y_train=y_train,
            train_edge_index=train_edge_index,
            train_edge_type=train_edge_type,
            X_graph_text=X_test_text,
            X_graph_value=X_test_value,
            y_graph=y_test,
            graph_edge_index=test_edge_index,
            graph_edge_type=test_edge_type,
            train_idx=train_idx,
            val_idx=val_idx,
            num_epochs=200,
            learning_rate=1e-3,
            patience=15,
            weight_decay=1e-5,
        )


        test_metrics, _ = evaluate_model_full_graph(
            model=model,
            X_text=X_test_text,
            X_value=X_test_value,
            y=y_test,
            edge_index=test_edge_index,
            edge_type=test_edge_type,
            idx=test_idx,
            dataset_name="Test (Twibot-20)",
        )
        all_test_metrics.append(test_metrics)

        print(
            f"[Seed {seed}] Test set: "
            f"Acc={test_metrics['accuracy']:.4f}, "
            f"Macro Precision={test_metrics['macro_precision']:.4f}, "
            f"Macro Recall={test_metrics['macro_recall']:.4f}, "
            f"Macro F1={test_metrics['macro_f1']:.4f}"
        )

        last_training_history = training_history
        last_model = model
        last_num_relations = num_relations
        last_train_samples = len(X_train_text)
        last_val_samples = len(val_idx)
        last_test_samples = len(test_idx)

    test_mean, test_std = aggregate_metrics(all_test_metrics)
    val_mean, val_std = aggregate_metrics(all_val_metrics)

    print("\n" + "=" * 80)
    print("Test set (Twibot-20) 5-seed mean ± std")
    print("=" * 80)
    for key in METRIC_KEYS_AGGREGATE:
        if key in test_mean:
            print(f"  {key}: {test_mean[key]:.4f} ± {test_std[key]:.4f}")

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    results = {
        "model_config": {
            "text_dim": TEXT_EMBEDDING_DIM,
            "value_dim": PROFILE_FEATURE_DIM,
            "hidden_dim": 256,
            "num_relations": int(last_num_relations),
            "num_classes": NUM_CLASSES,
            "dropout": 0.3,
        },
        "random_seeds": RANDOM_SEEDS,
        "test_metrics_mean": test_mean,
        "test_metrics_std": test_std,
        "per_seed_test_metrics": all_test_metrics,
        "training_history_last_seed": last_training_history,
        "train_samples": last_train_samples,
        "test_samples": last_test_samples,
    }

    results_file = os.path.join(OUTPUT_DIR, f"mlp_rgt_results_{timestamp}.json")
    with open(results_file, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2, ensure_ascii=False)
    print(f"\nResults saved to: {results_file}")

    model_file = os.path.join(OUTPUT_DIR, f"mlp_rgt_model_{timestamp}.pth")
    torch.save(
        {
            "model_state_dict": last_model.state_dict(),
            "model_config": results["model_config"],
        },
        model_file,
    )
    print(f"Final-run model saved to: {model_file}")
    print("=" * 80)