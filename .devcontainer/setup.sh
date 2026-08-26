#!/usr/bin/env bash
set -euo pipefail

echo "=== Instalando Kind v0.32.0 ==="
curl -fsSLo kind "https://kind.sigs.k8s.io/dl/v0.32.0/kind-linux-amd64"
file kind | grep -q ELF
sudo install -m 0755 kind /usr/local/bin/kind
rm kind

echo "=== Instalando dependências Python ==="
pip install --user -r requirements.txt 2>/dev/null || echo "(sem requirements.txt — pulei)"

echo "=== Subindo cluster kubeautopsy ==="
kind create cluster --name kubeautopsy
kubectl create namespace eshop

echo "=== Ambiente pronto. Rode: python espiao.py ==="
kubectl get nodes
