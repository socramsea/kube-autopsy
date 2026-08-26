# 🔬 KubeAutopsy

**O mercado paga para saber QUE o container morreu. O KubeAutopsy responde POR QUE ele morreu.**

Legista de microsserviços para Kubernetes: vigília em tempo real de óbitos de contêineres
(OOMKilled, CrashLoopBackOff, exit codes anômalos), coleta forense da encarnação morta e
laudo de autópsia em três eixos — mecanismo da morte, impacto no negócio e lição pedagógica —
em português.

> Status: v1.9 · funcional · validado contra vítimas reais do eShopOnContainers (Microsoft).
> README completo, benchmark de cérebros e caso do cgroup v2 em redação — veja `laudos/` de exemplo.

## Por quê

Observabilidade detecta e alerta; a análise de causa raiz continua manual, cara e perecível
(logs de contêiner morto somem). O KubeAutopsy automatiza o primeiro rascunho do postmortem
no instante da morte, com a evidência ainda quente — e trata IA como ampliador sob suspeita,
nunca como amuleto:

1. **Guardrail de evidência** — sem material forense, o LLM nem é consultado.
2. **Autópsia em duas fases** — laudo preliminar heurístico em milissegundos; o LLM apenas *tenta* promover.
3. **Portão de promoção** — o parecer do modelo só vira definitivo com evidência verbatim e confiança superior; fabulação é reprovada e registrada.
4. **Arquivo de casos + prognóstico** — o kubelet ressuscita contêineres amnésicos; o legista lembra ("o morto já avisou N vezes") e antecipa a próxima morte.

## Rodar

```bash
pip install -r requirements.txt
python3 espiao.py -n <namespace>            # vigília contínua (Ollama opcional; heurística sempre)
python3 espiao.py --cerebro heuristico      # qualquer máquina, zero dependência
python3 espiao.py --cerebro api             # Anthropic/OpenAI via ANTHROPIC_API_KEY/OPENAI_API_KEY
./run-lab-real.sh                           # laboratório completo: vítima Microsoft real + laudo
```

Laboratório reproduzível: notebook em `notebooks/` (VS Code/Codespaces), CI em `.github/workflows/`
(⚠️ Google Colab não suporta Kind: sem daemon Docker — testado e documentado).

## Vítimas

Imagens genuínas do [eShopOnContainers](https://github.com/dotnet-architecture/eShopOnContainers)
(Microsoft, MIT, arquivado) — mortes reais, não cenários sintéticos. Projeto independente,
sem afiliação com a Microsoft.

## Projetos relacionados

k8sgpt e afins fazem *scan* geral do cluster com IA. O KubeAutopsy é medicina legal: vigília de
óbitos em tempo real, laudo estruturado, memória entre encarnações e trilha pedagógica em pt-BR.

## Licença

MIT — veja [LICENSE](LICENSE).
