# Contribuindo com o KubeAutopsy

Obrigado pelo interesse! Este projeto segue uma regra imutável, e ela vale para
contribuições também: **evidência antes de afirmação**. Nenhum PR precisa ser perfeito;
todo PR precisa ser honesto sobre o que foi testado.

## Como contribuir

1. Abra uma **issue** antes de PRs grandes — alinhar a ideia evita trabalho perdido.
2. Fork → branch descritiva (`feat/verbete-golang`, `fix/coletor-timestamps`) → PR.
3. No PR, descreva **como você testou** (rodada do `run-lab-real.sh`, teste sintético,
   ou "não testei em cluster" — dizer é melhor que omitir).

## Princípios de projeto (o que um PR não pode violar)

- **A heurística é a via principal**; o LLM é enriquecimento sob suspeita. Features que
  aumentem a dependência do modelo sem passar pelos portões serão questionadas.
- **Evidência verbatim**: laudo nunca cita o que não está nos logs.
- **Local-first**: nada de dependência de serviço externo obrigatória.
- **Português nos laudos e no código** (comentários e mensagens): é decisão de projeto,
  não acidente.
- Segredos **somente** por variável de ambiente.

## Onde ajudar (bom primeiro PR)

- Novos verbetes no `DICIONARIO_CAUSAS` (JVM, Node, Go, Python — cada stack tem sua
  caligrafia de exceção).
- Casos de teste para o extrator de assinatura com dumps reais anonimizados.
- Tradução do sumário do README para inglês.

## Setup de desenvolvimento

Dúvidas: abra uma issue com o rótulo `question`.
