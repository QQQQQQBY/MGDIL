import torch
import numpy as np
import os
from sklearn.model_selection import train_test_split
TEXT_EMBEDDING_DIM = 768
PROFILE_FEATURE_DIM = 33
SOURCE_DATA_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/cresci15_merged_features.npy"
SOURCE_EDGE_INDEX_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_index.pt"
SOURCE_EDGE_TYPE_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_type.pt"

# Twibot-20 target domain
TARGET_DATA_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/twibot20_merged_features.npy"
TARGET_EDGE_INDEX_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_index.npy"
TARGET_EDGE_TYPE_PATH = "BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_type.npy"

TARGET_VAL_RATIO = 0.20

def normalize_edge_index(edge_index: torch.Tensor) -> torch.Tensor:
    edge_index = torch.as_tensor(edge_index, dtype=torch.long)
    if edge_index.ndim != 2:
        raise ValueError(f"edge_index must be 2-D, got {tuple(edge_index.shape)}")
    if edge_index.shape[0] == 2:
        return edge_index.contiguous()
    if edge_index.shape[1] == 2:
        return edge_index.t().contiguous()
    raise ValueError(f"Unsupported edge_index shape: {tuple(edge_index.shape)}")


def normalize_graph(edge_index_raw, edge_type_raw, num_nodes: int, name: str):
    edge_index = normalize_edge_index(edge_index_raw)
    edge_type = torch.as_tensor(edge_type_raw, dtype=torch.long).reshape(-1).contiguous()

    if edge_index.shape[1] != edge_type.shape[0]:
        raise ValueError(
            f"{name}: edge count mismatch. edge_index has {edge_index.shape[1]} edges, "
            f"edge_type has {edge_type.shape[0]} values."
        )

    min_idx = int(edge_index.min().item())
    max_idx = int(edge_index.max().item())
    if min_idx < 0 or max_idx >= num_nodes:
        raise ValueError(
            f"{name}: edge_index out of range. min={min_idx}, max={max_idx}, num_nodes={num_nodes}"
        )

    return edge_index, edge_type


def split_features_and_labels(data: np.ndarray):
    X = data[:, :-1]
    y = data[:, -1].astype(int)
    X_text = X[:, :TEXT_EMBEDDING_DIM].astype(np.float32)
    X_value = X[:, TEXT_EMBEDDING_DIM:].astype(np.float32)
    return X_text, X_value, y


def load_tensor(path: str) -> torch.Tensor:
    if not os.path.exists(path):
        raise FileNotFoundError(f"File not found: {path}")
    if path.endswith(".pt"):
        obj = torch.load(path, map_location="cpu")
        return obj if isinstance(obj, torch.Tensor) else torch.as_tensor(obj)
    if path.endswith(".npy"):
        return torch.from_numpy(np.load(path))
    raise ValueError(f"Unsupported file format: {path}")


def load_graph_dataset(data_path, edge_index_path, edge_type_path, name: str):
    data = np.load(data_path)
    X_text, X_value, y = split_features_and_labels(data)

    edge_index_raw = load_tensor(edge_index_path)
    edge_type_raw = load_tensor(edge_type_path)
    edge_index, edge_type = normalize_graph(edge_index_raw, edge_type_raw, len(X_text), name)

    return X_text, X_value, y, edge_index, edge_type

# =========================================================
# Data preparation
# =========================================================
def prepare_datasets(seed: int):
    print("=" * 90)
    print("Loading Cresci-2015 (source) and Twibot-20 (target)")
    print("=" * 90)

    Xs_text, Xs_value, ys, source_edge_index, source_edge_type = load_graph_dataset(
        SOURCE_DATA_PATH, SOURCE_EDGE_INDEX_PATH, SOURCE_EDGE_TYPE_PATH, "Source/Cresci-15"
    )
    Xt_text, Xt_value, yt, target_edge_index, target_edge_type = load_graph_dataset(
        TARGET_DATA_PATH, TARGET_EDGE_INDEX_PATH, TARGET_EDGE_TYPE_PATH, "Target/Twibot-20"
    )

    source_train_idx_np = np.arange(len(Xs_text))

    target_all_idx = np.arange(len(Xt_text))
    target_val_idx_np, target_test_idx_np = train_test_split(
        target_all_idx,
        test_size=1.0 - TARGET_VAL_RATIO,
        random_state=seed,
        stratify=yt,
    )

    payload = {
        "Xs_text": Xs_text,
        "Xs_value": Xs_value,
        "ys": ys,
        "source_edge_index": source_edge_index,
        "source_edge_type": source_edge_type,
        "Xt_text": Xt_text,
        "Xt_value": Xt_value,
        "yt": yt,
        "target_edge_index": target_edge_index,
        "target_edge_type": target_edge_type,
        "source_train_idx": torch.as_tensor(source_train_idx_np, dtype=torch.long),
        "target_val_idx": torch.as_tensor(target_val_idx_np, dtype=torch.long),
        "target_test_idx": torch.as_tensor(target_test_idx_np, dtype=torch.long),
    }

    print(f"Source total: {len(Xs_text)} | train (full): {len(source_train_idx_np)}")
    print(f"Target total: {len(Xt_text)} | val: {len(target_val_idx_np)} | test: {len(target_test_idx_np)}")
    print("=" * 90)
    return payload



def to_tensor(x, dtype, device):
    return torch.as_tensor(x, dtype=dtype, device=device)