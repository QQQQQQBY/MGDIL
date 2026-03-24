# OOD Social Bot Detection (Faithful SATA Reproduction)

This folder contains our reproduction of the paper **"A Self-Supervised Adaptive Tuning Approach for Out-of-Distribution Social Media Bot Detection"**.

Since the original implementation is not publicly released, this codebase is an independent reimplementation by ourselves based on the paper description.

## Method Overview

The pipeline follows a **GNN + adaptive tuning** setting:

- Train a source-domain model on **Cresci-15**
- Evaluate on target-domain **Twibot-20** before adaptation
- Perform target adaptation (self-supervised tuning)
- Re-evaluate on Twibot-20 after adaptation

The script reports per-seed metrics and a 5-seed summary.

## Data Assumptions

By default, `Utils.py` expects preprocessed graph files at:

- Source domain (Cresci-15):
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/cresci15_merged_features.npy`
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_index.pt`
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Cresci-15/edge_type.pt`
- Target domain (Twibot-20):
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/twibot20_merged_features.npy`
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_index.npy`
  - `BaselineMethodsCode/GNNMethods/MetaTweetGraph/Twibot-20/edge_type.npy`


## Switch Backbone Model

In `main.py`, you can switch the base GNN backbone by changing the import:

- Use BotRGCN backbone (default):
  - `from BotRGCNModel import FaithfulSATA`
- Use RGT backbone:
  - `from RGTModel import FaithfulSATA`

Keep only one of the two imports active.

## How to Run

From the project root:

```bash
python BaselineMethodsCode/OODMethods/main.py
```

Or from this folder:

```bash
cd BaselineMethodsCode/OODMethods
python main.py
```

## Output

The script prints:

- Source training metrics
- Target test metrics **before** adaptation
- Target test metrics **after** adaptation
- 5-seed mean ± std summary

Intermediate logs and final artifacts are saved under:

- `BaselineMethodsCode/OODMethods/Results`