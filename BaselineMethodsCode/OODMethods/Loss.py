import torch
import torch.nn.functional as F

# =========================================================
# Paper-faithful positive-only loss
# =========================================================
def positive_only_similarity_loss(z1: torch.Tensor, z2: torch.Tensor) -> torch.Tensor:
    """
    Positive-only consistency loss.
    The same user/account is passed twice with different dropout masks.
    Maximize cosine similarity between the two embeddings.
    """
    z1 = F.normalize(z1, dim=-1)
    z2 = F.normalize(z2, dim=-1)
    cosine_sim = (z1 * z2).sum(dim=-1)
    return 1.0 - cosine_sim.mean()


def two_view_consistency_loss(model, text_t, value_t, edge_index_t, edge_type_t, idx_t):
    """
    Two stochastic forward passes with dropout enabled.
    Positive pair = same node under two dropout masks.
    No explicit negative term is used.
    """
    _, _, z1 = model(
        text_t,
        value_t,
        edge_index_t,
        edge_type_t,
        return_embeddings=True,
    )
    _, _, z2 = model(
        text_t,
        value_t,
        edge_index_t,
        edge_type_t,
        return_embeddings=True,
    )
    return positive_only_similarity_loss(z1[idx_t], z2[idx_t])