# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/); versões em
[SemVer](https://semver.org/lang/pt-BR/).

## [1.9.0] - 2026-08-26

Primeira versão pública. Consolidou um dia de engenharia dirigida por evidência —
cada mecanismo abaixo nasceu de uma falha real observada (detalhes e "certidões de
nascimento" em [docs/ARQUITETURA.md](docs/ARQUITETURA.md)).

### Adicionado
- **Portão de Promoção**: parecer do LLM só vira laudo definitivo com evidência
  verbatim e confiança superior ao preliminar; fabulação é reprovada e registrada.
- **Autópsia em duas fases**: laudo preliminar heurístico gravado no instante da
  detecção; o definitivo o sobrescreve por mérito.
- **Dicionário de Causas Mortis** + extrator de assinatura .NET (a verdade está na
  exceção mais interna da cadeia `--->`).
- **Arquivo de Casos** persistente + seção **PROGNÓSTICO** no laudo ("o morto já
  avisou N vezes").
- **Colheita profunda**: refetch do dump completo quando o cabeçalho da exceção cai
  fora do `tail_lines`.
- Seletor de cérebros `--cerebro {auto,ollama,heuristico,api}` (Anthropic/OpenAI por
  env var) · modo CI (`--laudos-max`, `--saida-json`) · heartbeat de inferência ·
  agregação de recorrência em duas camadas · guardrail de evidência mínima.
- Laboratório: manifest com vítima real do eShopOnContainers, notebook
  VS Code/Codespaces, devcontainer, workflow de CI.

### Corrigido
- Coletor: decodificação de logs entregues como `str(bytes)`; truncagem cabeça+cauda.
- Mensagem de recorrência dizia "laudo já emitido" com autópsia em andamento.

### Conhecido
- Imagem `eshop/basket.api` (arquivada, ~2021) aborta o boot em hosts cgroup v2 —
  diagnosticada pela própria ferramenta; hipótese documentada na arquitetura.
