import torch
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score
from Utils import to_tensor
import copy
import torch.optim as optim
from Loss import two_view_consistency_loss
# Target adaptive tuning (paper-style: CL only)
ADAPT_EPOCHS = 50
ADAPT_LR = 2e-4
ADAPT_WEIGHT_DECAY = 1e-5
ADAPT_PATIENCE = 10

# =========================================================
# Evaluation
# =========================================================
def evaluate_model(model, X_text, X_value, y, edge_index, edge_type, idx, dataset_name: str):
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

    y_true = y_t[idx_t].cpu().numpy()
    y_pred = preds.cpu().numpy()

    metrics = {
        "dataset": dataset_name,
        "accuracy": float(accuracy_score(y_true, y_pred)),
        "macro_precision": float(precision_score(y_true, y_pred, average="macro", zero_division=0)),
        "macro_recall": float(recall_score(y_true, y_pred, average="macro", zero_division=0)),
        "macro_f1": float(f1_score(y_true, y_pred, average="macro", zero_division=0)),
    }
    return metrics, y_pred

def adaptive_tune_target(
    source_model,
    Xt_text,
    Xt_value,
    target_edge_index,
    target_edge_type,
    adapt_idx,
    dataset_name,
    adapt_epochs=ADAPT_EPOCHS,
    lr=ADAPT_LR,
    weight_decay=ADAPT_WEIGHT_DECAY,
    patience=ADAPT_PATIENCE,
):
    """
    Paper-faithful target adaptation used here:
    - start from the source-trained model,
    - turn on dropout,
    - create two embedding views of the same target node,
    - maximize their similarity,
    - do NOT use pseudo labels,
    - do NOT use explicit negative loss,
    - do NOT use target labels in adaptation.
    """
    model = copy.deepcopy(source_model)
    device = next(model.parameters()).device

    Xt_text_t = to_tensor(Xt_text, torch.float32, device)
    Xt_value_t = to_tensor(Xt_value, torch.float32, device)
    target_edge_index_t = target_edge_index.to(device)
    target_edge_type_t = target_edge_type.to(device)
    adapt_idx_t = adapt_idx.to(device)

    optimizer = optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)

    best_unsup_loss = float("inf")
    best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
    patience_counter = 0
    history = {"adapt_loss": []}

    print(f"\n[Stage 2] Self-supervised adaptive tuning on target split: {dataset_name}")
    print("-" * 90)

    for epoch in range(adapt_epochs):
        model.train()
        optimizer.zero_grad()

        loss = two_view_consistency_loss(
            model,
            Xt_text_t,
            Xt_value_t,
            target_edge_index_t,
            target_edge_type_t,
            adapt_idx_t,
        )
        loss.backward()
        optimizer.step()

        loss_value = float(loss.item())
        history["adapt_loss"].append(loss_value)

        improved = loss_value < best_unsup_loss
        if improved:
            best_unsup_loss = loss_value
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
            patience_counter = 0
        else:
            patience_counter += 1

        mark = " *" if improved else ""
        print(f"Adapt Epoch [{epoch + 1:02d}/{adapt_epochs}] adapt_loss={loss_value:.6f}{mark}")

        if patience_counter >= patience:
            print(f"Early stopping on target adaptation at epoch {epoch + 1}.")
            break

    model.load_state_dict(best_state, strict=True)
    print(f"Best adapted checkpoint restored, unsupervised loss = {best_unsup_loss:.6f}")
    print("-" * 90)
    return model, history
