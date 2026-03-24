import torch
import torch.nn as nn
import torch.nn.functional as F
from torch.autograd import Function

# 1. Projection Head
class ProjectionHead(nn.Module):
    """Projection head for contrastive learning:
        use the projection head to produce the contrastive embedding for SupCon/InfoNCE"""
    def __init__(self, hidden_size, proj_dim=256): 
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(hidden_size, hidden_size),
            nn.GELU(),
            nn.Linear(hidden_size, proj_dim)
        )
    def forward(self, x):
        x = self.net(x)
        return F.normalize(x, dim=-1) # L2 normalization, use cosine similarity instead of dot product for better robustness

#2. Domain Discriminator
class DomainDiscriminator(nn.Module):
    """Domain discriminator for domain adversarial learning:
        use the domain discriminator to discriminate the domain of the input"""
    def __init__(self, hidden_size, num_domains=2):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(hidden_size, hidden_size),
            nn.GELU(),
            nn.Linear(hidden_size, num_domains)
        )
    def forward(self, x):
        return self.net(x)

#3. Class Classifier
class ClassClassifier(nn.Module):
    """Class classifier for classification:
        use the class classifier to classify the class of the input"""
    def __init__(self, hidden_size, num_classes=2):
        super().__init__()
        self.net = nn.Sequential(
            nn.Linear(hidden_size, hidden_size),
            nn.GELU(),
            nn.Linear(hidden_size, num_classes)
        )
    def forward(self, x):
        return self.net(x)

#4. Gradient Reversal Layer
class GradReverse(Function):
    @staticmethod
    def forward(ctx, x, lambd: float):
        # Forward: identity, only reverse in backward
        ctx.lambd = lambd
        return x.view_as(x)

    @staticmethod
    def backward(ctx, grad_output):
        # Backward: multiply gradient by -lambda, implement adversarial
        return -ctx.lambd * grad_output, None


class GRL(nn.Module):
    """Gradient Reversal Layer as nn.Module.
    Forward: identity.
    Backward: multiply gradient by -lambda.
    """

    def __init__(self, lambd: float = 1.0):
        super().__init__()
        self.lambd = lambd

    def forward(self, x):
        return GradReverse.apply(x, self.lambd)

#5. SupCon Loss
class SupConLoss(nn.Module):
    """SupCon Loss for supervised contrastive learning:
        use the supcon loss to train the model to discriminate the domain of the input"""
    def __init__(self, temperature=0.07):
        super().__init__()
        self.temperature = temperature
        
    def forward(self, z, class_id, domain_id):
        # 1. Ensure the input type is consistent
        z = z.float()
        class_id = class_id.long()
        domain_id = domain_id.long()
        B = z.size(0)
        if B <= 1:
            return torch.zeros((), device=z.device, dtype=torch.float32, requires_grad=True)

        # 2. Normalize the z
        z = F.normalize(z, dim=-1)

        # 3. Calculate the similarity matrix
        sim = torch.matmul(z, z.t()) / self.temperature  

        # 4. Calculate the self-mask
        self_mask = torch.eye(B, dtype=torch.bool, device=z.device)

        # 5. Calculate the positive mask
        class_eq = class_id.unsqueeze(0) == class_id.unsqueeze(1)
        domain_ne = domain_id.unsqueeze(0) != domain_id.unsqueeze(1)
        pos_mask = class_eq & domain_ne

        # 6. Calculate the positive mask
        pos_mask = pos_mask & (~self_mask)

        # 7. If there are no positive samples, use the class mask
        if pos_mask.sum() == 0:
            pos_mask = (class_eq & (~self_mask))

        # 8. Calculate the similarity matrix
        sim = sim - sim.max(dim=1, keepdim=True).values
        exp_sim = torch.exp(sim)

        # 9. Calculate the denominator
        denom = (exp_sim * (~self_mask).float()).sum(dim=1).clamp_min(1e-12)

        # 10. Calculate the positive exponential sum
        pos_exp = (exp_sim * pos_mask.float()).sum(dim=1)

        # 11. Calculate the valid samples
        valid = pos_exp > 0

        # 12. If there are no valid samples, return 0
        if valid.sum() == 0:
            return torch.zeros((), device=z.device, dtype=torch.float32, requires_grad=True)

        # 13. Calculate the loss
        loss_i = -torch.log(pos_exp[valid] / denom[valid])

        # 14. Return the mean loss
        return loss_i.mean()


#6. Multi-task wrapper
class MultiTaskWrapper(nn.Module):
    """Multi-task wrapper: 
        domain adversarial branch: DomainDiscriminator
        supervised contrastive branch: SupConLoss
        domain classifier: nn.Linear(hidden, num_domains)
        class classifier: nn.Linear(hidden, num_classes)
        projection head: ProjectionHead(hidden, proj_dim)
        gradient reversal layer: GRL(grl_lambda)
        """
    
    def __init__(self, base_model, args):
        super().__init__()
        self.args = args
        # 1. Load Base model
        self.base = base_model
        hidden = self.base.config.hidden_size
        self.proj = ProjectionHead(hidden, self.args.proj_dim)
        self.domain_disc = DomainDiscriminator(hidden, self.args.num_domains)
        self.cls = ClassClassifier(hidden, self.args.num_classes)
        # Use GRL(nn.Module) to wrap the gradient reversal function, for dynamic adjustment of lambd during training
        self.grl = GRL(self.args.grl_lambda)
        self.supcon = SupConLoss(temperature=self.args.temperature)

        # 2. Head modules are moved to the same device（when base uses device_map="auto", it may be distributed on multiple GPUs, and the output is in the last layer's device）
        self._head_device = next(self.base.parameters()).device

        # 3. Move the head modules to the head device and use float32
        self.proj = self.proj.float().to(self._head_device)
        self.domain_disc = self.domain_disc.float().to(self._head_device)
        self.cls = self.cls.float().to(self._head_device)
        self.grl = self.grl.float().to(self._head_device)
        self.supcon = self.supcon.float().to(self._head_device)

        # 4. Set loss functions
        self.ce = nn.CrossEntropyLoss().to(self._head_device)
        self.ce_cls = nn.CrossEntropyLoss().to(self._head_device)
        self._ce_lm = nn.CrossEntropyLoss(ignore_index=-100).to(self._head_device) 

    def _mean_pool(self, hidden_states, attention_mask):
        """Mean pooling: average the hidden states according to the attention mask"""
        # mask must be on the same device as hidden_states, otherwise it will report an error when device_map is multi-card
        mask = attention_mask.unsqueeze(-1).to(device=hidden_states.device, dtype=hidden_states.dtype)
        summed = (hidden_states * mask).sum(dim=1)
        denom = mask.sum(dim=1).clamp_min(1e-6)
        return summed / denom

    def _lm_loss_on_device(self, logits, labels):
        """Calculate causal LM loss on _head_device, to avoid cross-device errors when base calculates loss internally using device_map="auto"""
        if labels is None:
            return None
        labels = labels.to(logits.device)
        shift_logits = logits[..., :-1, :].contiguous().view(-1, logits.size(-1))
        shift_labels = labels[..., 1:].contiguous().view(-1)
        return self._ce_lm(shift_logits, shift_labels)

    def forward(self, **batch):
        """Forward pass: use _head_device saved in __init__ to avoid StopIteration when next(self.parameters()) is empty in some environments"""
        device = self._head_device

        # 1. Base model forward
        labels = batch.get("labels", None)
        outputs = self.base(
            input_ids=batch["input_ids"],
            attention_mask=batch["attention_mask"],
            labels=labels,
            output_hidden_states=True,
            return_dict=True,
        )

        # 2. Pool the hidden states
        last_hidden = outputs.hidden_states[-1]
        if labels is not None:
            prompt_mask = (labels == -100).to(last_hidden.device)
        else:
            prompt_mask = batch["attention_mask"].to(last_hidden.device)
        pooled = self._mean_pool(last_hidden, prompt_mask).float()
        pooled = pooled.to(device)

        # 3. Move the labels to current device
        class_id = batch["class_id"].long().to(device)
        domain_id = batch["domain_id"].long().to(device)

        # 4. Calculate the output of each head and loss
        
        domain_logits = self.domain_disc(self.grl(pooled)).float()
        class_logits = self.cls(pooled).float()
        
        z = self.proj(pooled).float()
        contrastive_loss = self.supcon(z, class_id, domain_id).float()
        domain_loss = self.ce(domain_logits, domain_id).float()
        class_loss = self.ce_cls(class_logits, class_id).float()

        # 5. LM loss: move to current device to be consistent with other loss
        lm_loss = None
        is_nan_tensor = torch.is_tensor(outputs.loss) and outputs.loss.numel() == 1 and torch.isnan(outputs.loss).item()
        if not is_nan_tensor:
            lm_loss = outputs.loss.to(device)
        else:
            lm_loss = torch.tensor(0.0, device=device)

        extra = {
            "lm_loss": lm_loss,
            "embedding": pooled,
            "domain_loss": domain_loss,
            "class_loss": class_loss,
            "contrastive_loss": contrastive_loss,
            "domain_logits": domain_logits,
            "class_logits": class_logits,
        }
        return outputs, extra


