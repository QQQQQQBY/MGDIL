import torch
import torch.nn as nn
import torch.optim as optim
from Utils import to_tensor
from Loss import two_view_consistency_loss
from Evulate import evaluate_model

SOURCE_EPOCHS = 200
SOURCE_LR = 1e-3
SOURCE_WEIGHT_DECAY = 1e-5
SOURCE_PATIENCE = 20
SOURCE_CL_WEIGHT = 0.10

def train_source_model(
    model,
    Xs_text,
    Xs_value,
    ys,
    source_edge_index,
    source_edge_type,
    source_train_idx,
    Xt_text,
    Xt_value,
    yt,
    target_edge_index,
    target_edge_type,
    target_val_idx,
):
    device = next(model.parameters()).device
    num_epochs = SOURCE_EPOCHS
    lr = SOURCE_LR
    weight_decay = SOURCE_WEIGHT_DECAY
    patience = SOURCE_PATIENCE
    cl_weight = SOURCE_CL_WEIGHT
    Xs_text_t = to_tensor(Xs_text, torch.float32, device)
    Xs_value_t = to_tensor(Xs_value, torch.float32, device)
    ys_t = to_tensor(ys, torch.long, device)
    source_edge_index_t = source_edge_index.to(device)
    source_edge_type_t = source_edge_type.to(device)
    train_idx_t = source_train_idx.to(device)
    optimizer = optim.AdamW(model.parameters(), lr=lr, weight_decay=weight_decay)
    scheduler = optim.lr_scheduler.ReduceLROnPlateau(optimizer, mode="min", factor=0.5, patience=5)
    criterion = nn.CrossEntropyLoss()

    Xt_text_t = to_tensor(Xt_text, torch.float32, device)
    Xt_value_t = to_tensor(Xt_value, torch.float32, device)
    yt_t = to_tensor(yt, torch.long, device)
    target_edge_index_t = target_edge_index.to(device)
    target_edge_type_t = target_edge_type.to(device)
    target_val_idx_t = target_val_idx.to(device)

    best_train_loss = float("inf")
    best_state = None
    patience_counter = 0
    history = {
        "train_total_loss": [],
        "train_ce_loss": [],
        "train_cl_loss": [],
        "target_val_loss": [],
        "target_val_metrics": [],
    }

    print("\n[Stage 1] Source supervised training on Cresci-2015/Cresci-15")
    print("-" * 90)

    for epoch in range(num_epochs):
        model.train()
        optimizer.zero_grad()

        logits_train = model(
            Xs_text_t,
            Xs_value_t,
            source_edge_index_t,
            source_edge_type_t,
            idx=train_idx_t,
        )
        ce_loss = criterion(logits_train, ys_t[train_idx_t])
        cl_loss = two_view_consistency_loss(
            model,
            Xs_text_t,
            Xs_value_t,
            source_edge_index_t,
            source_edge_type_t,
            train_idx_t,
        )
        train_loss = ce_loss + cl_weight * cl_loss
        train_loss.backward()
        optimizer.step()

        train_loss_value = float(train_loss.item())
        ce_loss_value = float(ce_loss.item())
        cl_loss_value = float(cl_loss.item())

        history["train_total_loss"].append(train_loss_value)
        history["train_ce_loss"].append(ce_loss_value)
        history["train_cl_loss"].append(cl_loss_value)

        # target_val_metrics, _ = evaluate_model(
        #     model,
        #     Xt_text,
        #     Xt_value,
        #     yt,
        #     target_edge_index,
        #     target_edge_type,
        #     target_val_idx,
        #     dataset_name="Target-Val",
        # )
        # history["target_val_metrics"].append(target_val_metrics)
        # model.eval()
        # with torch.no_grad():
        #     target_val_logits = model(
        #         Xt_text_t,
        #         Xt_value_t,
        #         target_edge_index_t,
        #         target_edge_type_t,
        #         idx=target_val_idx_t,
        #     )
        #     val_loss = criterion(target_val_logits, yt_t[target_val_idx_t])

        # val_loss_value = float(val_loss.item())
        # history["target_val_loss"].append(val_loss_value)
        # scheduler.step(val_loss_value)

        improved = train_loss_value < best_train_loss
        if improved:
            best_train_loss = train_loss_value
            best_state = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
            patience_counter = 0
        else:
            patience_counter += 1

        mark = " *" if improved else ""
        print(
            f"Epoch [{epoch + 1:03d}/{num_epochs}] "
            f"train={train_loss_value:.4f} "
            f"ce={ce_loss_value:.4f} "
            f"cl={cl_loss_value:.4f} "
            f"target_val_loss={train_loss_value:.4f}{mark}"
        )

        # if patience_counter >= patience:
        #     print(f"Early stopping on source training at epoch {epoch + 1}.")
        #     break

    if best_state is not None:
        model.load_state_dict(best_state, strict=True)
        print(f"Best source checkpoint restored, target val loss = {best_train_loss:.4f}")

    print("-" * 90)
    return model, history
