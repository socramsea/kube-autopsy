# Arquitetura do KubeAutopsy

> **Tese:** a indústria de observabilidade é excelente em dizer **que** um contêiner morreu.
> A análise de **por que** ele morreu continua manual, cara e perecível — logs de contêiner
> morto somem. O KubeAutopsy automatiza o primeiro rascunho do postmortem no instante da
> morte, com a evidência ainda quente, tratando IA como **ampliador sob suspeita**, nunca
> como amuleto.

Este documento explica as decisões de arquitetura. Cada mecanismo aqui nasceu de uma
falha real observada durante o desenvolvimento — as "certidões de nascimento" estão
registradas em cada seção, porque um sistema forense deve prestar contas da própria
história.

## O pipeline

```mermaid
flowchart LR
    A[Watch da API K8s\nthread dedicada] --> B[Fila asyncio]
    B --> C{Dedupe\n2 camadas}
    C -->|encarnação nova\ncaso novo| D[Coleta forense\n+ colheita profunda]
    C -->|recorrência| R[Óbito recorrente ×N\nsem nova inferência]
    D --> E[Assinatura da morte\n+ Arquivo de Casos]
    E --> F[FASE 1\nLaudo preliminar\nheurístico ~1s]
    F --> G[FASE 2\nParecer do cérebro\nOllama / API / nenhum]
    G --> H{Portão de\nPromoção}
    H -->|mérito comprovado| I[Laudo definitivo\nvia LLM]
    H -->|fabulação ou\nconfiança inferior| J[Preliminar permanece\ndefinitivo + rejeição registrada]
    I & J --> K[Laudo: terminal + JSON\ncom PROGNÓSTICO]
```

### Produtor/consumidor

O client oficial do Kubernetes é síncrono e bloqueante. O stream do `watch` roda em uma
thread dedicada e alimenta uma `asyncio.Queue` via `call_soon_threadsafe`; o loop de
eventos conduz as autópsias sem nunca bloquear o consumo do stream. Reconexão com backoff
exponencial e tratamento explícito do `410 Gone` (resourceVersion expirada) mantêm a
vigília viva por dias.

### Dedupe em duas camadas

Um Pod em CrashLoopBackOff emite dezenas de eventos por minuto — ruído por natureza.

1. **Por encarnação** (`ns/pod/container#restarts:motivo`): o mesmo evento não é
   processado duas vezes na janela de cooldown.
2. **Por incidente** (`ns/pod/container:motivo`, sem o contador de restarts): a mesma
   *causa* não gera laudos redundantes. A primeira morte ganha autópsia completa; as
   seguintes viram `☠ ÓBITO RECORRENTE ×N — morte anexada ao caso`.

*Certidão de nascimento:* um único CrashLoop real gerou 15 laudos quase idênticos, cada um
custando 4-8 minutos de inferência local. Um incidente, um laudo.

## Coleta forense: o corpo antes do cérebro

A qualidade do laudo é limitada pela qualidade da evidência — três defeitos reais de
coleta ensinaram isso, cada um mascarando o seguinte:

1. **O corpo embalsamado:** o client entregava `str(bytes)` — logs como uma linha única
   com `\n` literais. O coletor agora decodifica de verdade (e desfaz o `b'...'` quando o
   client o comete).
2. **Decapitação local:** truncar o log pelo início descartava o cabeçalho
   `XxxException:` dos crashes de boot .NET. A truncagem preserva **cabeça e cauda**
   (metade do orçamento para cada), com marcador do que foi omitido.
3. **Decapitação na fonte:** `tail_lines=120` no kubelet cortava o cabeçalho *antes* de o
   coletor vê-lo — dumps .NET têm centenas de frames. A **colheita profunda** detecta
   "pilha sem exceção" e refaz a leitura pedindo o dump completo (teto de 200 KB).

Nenhum LLM compensa evidência corrompida: por 300 segundos, um modelo tentou interpretar
um corpo embalsamado e devolveu fabulação. Consertar o coletor consertou tudo.

## A hierarquia de desconfiança (os quatro portões)

O valor do sistema não está na IA — está na disciplina em volta dela. Quatro mecanismos,
em ordem de execução:

### 1. Guardrail de evidência
Sem material forense mínimo (bytes úteis, ausência de erros de coleta do kubelet), o LLM
**nem é consultado**: laudo heurístico direto, confiança limitada a 0.3.

*Certidão:* 118 bytes de "unable to retrieve container logs" renderam um laudo inventado
com **87% de confiança** — a relação inversa clássica entre evidência e convicção de LLM.

### 2. Autópsia em duas fases
Como a medicina legal: **laudo preliminar** heurístico selado em milissegundos e gravado
em disco no instante da detecção; o LLM trabalha depois e apenas *tenta* promover o caso a
**definitivo** (mesmo arquivo, sobrescrita determinística).

*Certidão:* uma autópsia foi morta por um `pkill` durante 4 minutos de inferência —
resultado: `autopsias_concluidas: 0` e evidência perdida. Com duas fases, isso é
estruturalmente impossível.

### 3. Portão de Promoção
O parecer do LLM só vira definitivo se **merecer**: (a) cada evidência citada deve existir
verbatim nos logs — frase inventada é descartada, parecer sem nenhuma evidência real é
fabulação; (b) a confiança declarada deve superar a do preliminar. Reprovado, o heurístico
permanece e a rejeição fica registrada no laudo e na métrica `pareceres_llm_rejeitados`.

*Certidão:* um parecer em espanhol, com confiança 0% e três "evidências" que não existiam
nos logs, sobrescreveu um laudo heurístico correto de 75%. Nunca mais.

### 4. Dicionário de Causas Mortis
Extrator de assinatura que lê a caligrafia .NET e aplica a regra que separa sênior de
júnior: **em cadeias `--->`, a verdade está na exceção mais interna** — o embrulho
(`DependencyResolutionException`) nunca é a causa. Assinaturas conhecidas recebem verbete
didático (mecanismo + lição); desconhecidas ainda são nomeadas, nunca "morte natural,
próximo".

## Cérebros: heurística como via principal

| `--cerebro`  | Inferência        | Latência típica | Requisito            |
|--------------|-------------------|-----------------|----------------------|
| `heuristico` | nenhuma (regras)  | ~1 s            | qualquer máquina     |
| `auto`       | Ollama local      | minutos em CPU  | Ollama + ~8 GB RAM   |
| `ollama`     | Ollama (estrito)  | minutos em CPU  | idem, sem fallback   |
| `api`        | Anthropic/OpenAI  | segundos        | chave por env var    |

Medições reais com `llama3.2:3b` em CPU: 2-2.7 tok/s, 4-8 min por laudo, maioria com
confiança 0% e evidências não citadas. A arquitetura reflete a evidência: **a heurística é
a via principal; o LLM é enriquecimento opcional que precisa provar mérito**. Chaves de
API entram somente por variável de ambiente (segredo em argv vaza em `ps`, histórico e
CI), e o modo `api` avisa explicitamente no boot que logs — mascarados pelo `Redator` —
sairão da máquina.

## Memória: o kubelet ressuscita amnésicos, o legista lembra

- **Assinatura da morte** (`ns/container:motivo:exceção-raiz`) indexa o **Arquivo de
  Casos** — JSON persistente que sobrevive a reinícios do próprio Espião.
- Reincidência é anunciada (`🗂 REINCIDÊNCIA: Nª morte com esta assinatura`) e o laudo
  ganha **PROGNÓSTICO**: o Deployment reiniciará o contêiner com o *mesmo* spec, logo a
  mesma causa produzirá a mesma morte até intervenção — *"o morto já avisou N vezes;
  este caso não é novo, é ignorado."*

Essa mesma assinatura é a espinha dorsal do roadmap: reincidência local (hoje) →
similaridade entre casos via índice vetorial embarcado (v2) → **epidemiologia** (v3):
a mesma assinatura em contêineres *diferentes* não é N incidentes, é um surto com causa
sistêmica (uma lib, um Helm chart, um default).

## Vítimas reais, mortes reais

O laboratório usa imagens genuínas do
[eShopOnContainers](https://github.com/dotnet-architecture/eShopOnContainers)
(Microsoft, MIT, arquivado): binários compilados pela pipeline da Microsoft, morrendo de
causas reais. Autenticidade forense está na **morte**, não no tamanho do organograma — um
subset (basket.api + Redis + RabbitMQ) produz óbitos 100% genuínos.

Caso emblemático encontrado pelo próprio Espião: a imagem (~2021) aborta o boot em kernels
modernos — o inicializador do Application Insights lê `/proc/self/cgroup` esperando o
formato **cgroup v1** (regex `cpu.+/([^/]*)$`), inexistente em hosts **cgroup v2**.
Uma imagem de outra era, incapaz de nascer no presente — diagnosticada em 1 segundo pela
heurística, com o LLM reprovado no portão por tentar inventar outra história.
*(Hipótese forte, pendente de verificação bibliográfica — e registrada como tal, porque
é assim que este projeto trata afirmações.)*

## Decisões descartadas (e por quê)

- **Google Colab como demo:** impossível — o sandbox não tem daemon Docker (sem systemd,
  sem privilégio para cgroups/iptables). Três tentativas, três camadas de evidência.
  Substituído por **GitHub Codespaces** (devcontainer com Docker-in-Docker) + **Actions**
  como prova pública.
- **Qdrant para o arquivo vetorial (v2):** servidor dedicado contradiz o local-first;
  a escolha recairá sobre índice embarcado (sqlite-vec/ChromaDB).
- **LLM como via principal:** invertido pela evidência (ver "Cérebros").

## Limitações conhecidas

- Observador de nó único, uma causa por vez — sem correlação entre serviços (ainda).
- Dicionário de causas cobre o ecossistema .NET primeiro; outras stacks dependem do
  extrator genérico de exceções.
- O catálogo heurístico é conhecimento curado, não raciocínio — é exatamente esse o
  contrato: determinístico, auditável, e humilde sobre o que não reconhece.
