import torch
import torch.nn as nn
import torch.nn.functional as F
from torch_geometric.nn import RGCNConv
from Utils import TEXT_EMBEDDING_DIM, PROFILE_FEATURE_DIM


NUM_CLASSES = 2
HIDDEN_DIM = 256
DROPOUT = 0.30
# =========================================================
# Model
# =========================================================
class FaithfulSATA(nn.Module):
    def __init__(
        self,
        text_dim=TEXT_EMBEDDING_DIM,
        value_dim=PROFILE_FEATURE_DIM,
        hidden_dim=HIDDEN_DIM,
        num_relations=2,
        num_classes=NUM_CLASSES,
        dropout=DROPOUT,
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
        self.rgcn1 = RGCNConv(hidden_dim, hidden_dim, num_relations=num_relations)
        self.rgcn2 = RGCNConv(hidden_dim, hidden_dim, num_relations=num_relations)

        self.classifier = nn.Linear(hidden_dim, num_classes)
        self.projection_head = nn.Sequential(
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_dim, hidden_dim),
        )

    def encode(self, text_features, value_features, edge_index, edge_type):
        h_text = self.text_mlp(text_features)
        h_value = self.value_mlp(value_features)
        h = self.fuse(torch.cat([h_text, h_value], dim=-1))

        h = self.rgcn1(h, edge_index, edge_type)
        h = F.relu(h)
        h = F.dropout(h, p=self.dropout, training=self.training)

        h = self.rgcn2(h, edge_index, edge_type)
        h = F.relu(h)
        h = F.dropout(h, p=self.dropout, training=self.training)

        z = self.projection_head(h)
        z = F.normalize(z, dim=-1)
        return h, z

    def forward(self, text_features, value_features, edge_index, edge_type, idx=None, return_embeddings=False):
        h, z = self.encode(text_features, value_features, edge_index, edge_type)
        logits = self.classifier(h)

        if idx is not None:
            logits = logits[idx]
            h = h[idx]
            z = z[idx]

        if return_embeddings:
            return logits, h, z
        return logits
