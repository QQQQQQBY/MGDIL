import torch
import torch.nn as nn
import torch.nn.functional as F
from torch_geometric.nn import TransformerConv

from Utils import TEXT_EMBEDDING_DIM, PROFILE_FEATURE_DIM

NUM_CLASSES = 2
HIDDEN_DIM = 256
DROPOUT = 0.30
RGT_TRANS_HEADS = 4
RGT_SEMANTIC_HEADS = 4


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
            output = output + (beta * z).sum(1)

        return output / self.num_head


def masked_edge_index(edge_index, edge_mask):
    return edge_index[:, edge_mask]


class RGTLayer(nn.Module):
    def __init__(self, num_edge_type, in_channel, out_channel, trans_heads, semantic_head, dropout):
        super().__init__()
        self.num_edge_type = int(num_edge_type)
        self.gate = nn.Sequential(
            nn.Linear(in_channel + out_channel, in_channel),
            nn.Sigmoid(),
        )
        self.transformer_list = nn.ModuleList(
            [
                TransformerConv(
                    in_channels=in_channel,
                    out_channels=out_channel,
                    heads=trans_heads,
                    dropout=dropout,
                    concat=False,
                )
                for _ in range(self.num_edge_type)
            ]
        )
        self.semantic_attention = SemanticAttention(in_channel=out_channel, num_head=semantic_head)

    def forward(self, features, edge_index, edge_type):
        edge_index_list = []
        for i in range(self.num_edge_type):
            edge_index_list.append(masked_edge_index(edge_index, edge_type == i))

        semantic_embeddings = []
        for i, edge_idx in enumerate(edge_index_list):
            if edge_idx.numel() == 0:
                continue
            u = self.transformer_list[i](features, edge_idx).flatten(1)
            a = self.gate(torch.cat((u, features), dim=1))
            output = torch.tanh(u) * a + features * (1 - a)
            semantic_embeddings.append(output.unsqueeze(1))

        if len(semantic_embeddings) == 0:
            return features

        semantic_embeddings = torch.cat(semantic_embeddings, dim=1)
        return self.semantic_attention(semantic_embeddings)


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
        self.rgt1 = RGTLayer(
            num_edge_type=num_relations,
            in_channel=hidden_dim,
            out_channel=hidden_dim,
            trans_heads=RGT_TRANS_HEADS,
            semantic_head=RGT_SEMANTIC_HEADS,
            dropout=dropout,
        )
        self.rgt2 = RGTLayer(
            num_edge_type=num_relations,
            in_channel=hidden_dim,
            out_channel=hidden_dim,
            trans_heads=RGT_TRANS_HEADS,
            semantic_head=RGT_SEMANTIC_HEADS,
            dropout=dropout,
        )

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

        h = self.rgt1(h, edge_index, edge_type)
        h = F.relu(h)
        h = F.dropout(h, p=self.dropout, training=self.training)

        h = self.rgt2(h, edge_index, edge_type)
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
