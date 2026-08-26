#!/usr/bin/env bash
# KubeAutopsy · experimento oficial: vítima Microsoft real, do zero ao laudo
set -euo pipefail

C() { printf "\033[%sm%s\033[0m\n" "$1" "$2"; }   # cor;texto
INFO() { C "1;36" "▸ $1"; }     # ciano: fato/etapa
OK()   { C "1;32" "✔ $1"; }     # verde: saúde
WARN() { C "1;33" "⚠ $1"; }     # amarelo: atenção
DEAD() { C "1;31" "☠ $1"; }     # vermelho: morte

NS=eshop

INFO "Faxina: removendo vítimas e vigílias anteriores..."
pkill -f "espiao.py" 2>/dev/null || true
kubectl -n $NS delete deploy basket-api-real basket-api basketdata rabbitmq --ignore-not-found >/dev/null 2>&1 || true
kubectl -n $NS delete svc basketdata rabbitmq --ignore-not-found >/dev/null 2>&1 || true
rm -rf laudos && mkdir -p laudos
OK "Sala limpa."

INFO "Carregando a imagem da vítima no nó do Kind (evita re-pull)..."
kind load docker-image eshop/basket.api:linux-latest --name kubeautopsy >/dev/null 2>&1 \
  && OK "Imagem no nó." || WARN "kind load falhou — o nó fará o pull sozinho (mais lento)."

INFO "Armando a vigília (espião em segundo plano, laudo único, JSON em laudos/)..."
python3 espiao.py -n $NS --laudos-max 1 --saida-json laudos/ > laudos/vigilia.log 2>&1 &
ESPIAO=$!
until grep -q "vigília iniciada" laudos/vigilia.log 2>/dev/null; do
  kill -0 $ESPIAO 2>/dev/null || { DEAD "Espião morreu no boot:"; cat laudos/vigilia.log; exit 1; }
  sleep 1
done
OK "Espião de vigília (pid $ESPIAO)."

INFO "Anatomia no ar: aplicando Redis + RabbitMQ + basket.api real (teto 110Mi)..."
kubectl apply -f manifests/eshop-real.yaml >/dev/null
kubectl -n $NS wait --for=condition=available deploy/basketdata deploy/rabbitmq --timeout=180s >/dev/null
OK "Órgãos vitais (Redis, RabbitMQ) operando. A vítima aquece o runtime .NET..."

INFO "Aguardando o óbito e a autópsia (a inferência local pode levar minutos)..."
while kill -0 $ESPIAO 2>/dev/null; do sleep 3; done
echo
DEAD "═══ REGISTRO DA VIGÍLIA ═══"
cat laudos/vigilia.log
echo
if ls laudos/laudo-*.json >/dev/null 2>&1; then
  OK "═══ LAUDO ESTRUTURADO (JSON) ═══"
  cat laudos/laudo-*.json
else
  WARN "Nenhum laudo JSON — o registro acima conta o que houve."
fi
