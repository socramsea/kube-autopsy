#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
KubeAutopsy — O Espião
======================

Vigia assíncrono de Pods em um cluster Kubernetes. Observa o stream de eventos
da API (``watch``), detecta contêineres que morreram de forma anômala
(CrashLoopBackOff, OOMKilled, ImagePullBackOff, exit codes != 0), coleta os
logs da encarnação anterior do contêiner e despacha o material para o Cérebro
(``analisar_com_ollama``), que devolve o laudo de autópsia.

Princípios de projeto (SRE):
  * O Espião nunca derruba a si mesmo: toda falha de rede/API vira backoff.
  * O watch é reciclado periodicamente e trata ``410 Gone`` (resourceVersion
    expirada) reiniciando o list/watch do zero.
  * Deduplicação com cooldown: um Pod em CrashLoopBackOff emite dezenas de
    eventos por minuto; a autópsia acontece uma vez por encarnação.
  * Coleta e análise são concorrentes e limitadas por semáforo — um cluster
    pegando fogo não vira uma tempestade de requisições ao kube-apiserver.
  * Segredos são mascarados antes de qualquer log sair do processo.

Dependências:
    pip install kubernetes requests

O Cérebro:
    Ollama local, via API nativa ``POST /api/generate`` com ``stream=false`` e
    saída amarrada a um JSON Schema. O laudo sai em três eixos: diagnóstico
    técnico (causa raiz), impacto na regra de negócio e lição pedagógica.

Uso:
    python espiao.py                                  # namespace eshop, modelo llama3
    python espiao.py --modelo mistral --verboso
    python espiao.py -A --linhas-log 200 --cooldown 60
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import signal
import sys
import textwrap
import time
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional

try:
    import requests
except ImportError:  # pragma: no cover - ambiente sem dependência
    sys.stderr.write(
        "\n[KubeAutopsy] Dependência ausente: requests (o Cérebro fala com o Ollama por HTTP).\n"
        "               Instale com: pip install requests\n\n"
    )
    raise SystemExit(1)

try:
    from kubernetes import client, config, watch
    from kubernetes.client.exceptions import ApiException
    from kubernetes.config.config_exception import ConfigException
except ImportError:  # pragma: no cover - ambiente sem dependência
    sys.stderr.write(
        "\n[KubeAutopsy] Dependência ausente: kubernetes-client.\n"
        "               Instale com: pip install kubernetes\n\n"
    )
    raise SystemExit(1)


__version__ = "1.9.0"


# ---------------------------------------------------------------------------
# Camada de apresentação: cores ANSI e logging colorido
# ---------------------------------------------------------------------------


class Cor:
    """Códigos ANSI crus. Não use diretamente — prefira ``Paleta.aplica``."""

    RESET = "\033[0m"
    NEGRITO = "\033[1m"
    FRACO = "\033[2m"
    ITALICO = "\033[3m"

    CINZA = "\033[90m"
    VERMELHO = "\033[31m"
    VERMELHO_VIVO = "\033[91m"
    VERDE = "\033[32m"
    VERDE_VIVO = "\033[92m"
    AMARELO = "\033[33m"
    AMARELO_VIVO = "\033[93m"
    AZUL = "\033[34m"
    AZUL_VIVO = "\033[94m"
    MAGENTA = "\033[35m"
    MAGENTA_VIVO = "\033[95m"
    CIANO = "\033[36m"
    CIANO_VIVO = "\033[96m"
    BRANCO = "\033[97m"

    FUNDO_VERMELHO = "\033[41m"
    FUNDO_AMARELO = "\033[43m"


class Paleta:
    """Fachada de cor com detecção de TTY e respeito à convenção ``NO_COLOR``."""

    _ativa: bool = sys.stdout.isatty() and os.environ.get("NO_COLOR") is None

    @classmethod
    def configurar(cls, ativa: Optional[bool] = None) -> None:
        if ativa is not None:
            cls._ativa = ativa

    @classmethod
    def habilitada(cls) -> bool:
        return cls._ativa

    @classmethod
    def aplica(cls, texto: str, *codigos: str) -> str:
        if not cls._ativa or not codigos:
            return texto
        return "".join(codigos) + texto + Cor.RESET


class FormatadorColorido(logging.Formatter):
    """Formatter que pinta o nível e esmaece os metadados."""

    ESTILOS: dict[int, tuple[str, tuple[str, ...]]] = {
        logging.DEBUG: ("DEBUG", (Cor.CINZA,)),
        logging.INFO: ("INFO ", (Cor.CIANO_VIVO,)),
        logging.WARNING: ("ALERT", (Cor.AMARELO_VIVO,)),
        logging.ERROR: ("ERRO ", (Cor.VERMELHO_VIVO,)),
        logging.CRITICAL: ("FATAL", (Cor.NEGRITO, Cor.VERMELHO_VIVO)),
    }

    def format(self, registro: logging.LogRecord) -> str:
        rotulo, estilo = self.ESTILOS.get(registro.levelno, ("?????", ()))
        horario = datetime.now().strftime("%H:%M:%S")
        prefixo = "{} {} {}".format(
            Paleta.aplica(horario, Cor.CINZA),
            Paleta.aplica("│", Cor.CINZA),
            Paleta.aplica(rotulo, *estilo),
        )
        mensagem = registro.getMessage()
        if registro.exc_info:
            mensagem = "{}\n{}".format(mensagem, self.formatException(registro.exc_info))
        return "{} {}".format(prefixo, mensagem)


def configurar_logging(verboso: bool = False) -> logging.Logger:
    logger = logging.getLogger("kubeautopsy")
    logger.setLevel(logging.DEBUG if verboso else logging.INFO)
    logger.propagate = False
    if not logger.handlers:
        manipulador = logging.StreamHandler(sys.stdout)
        manipulador.setFormatter(FormatadorColorido())
        logger.addHandler(manipulador)
    # O client do Kubernetes é falante demais em DEBUG; contemos o ruído.
    logging.getLogger("kubernetes").setLevel(logging.WARNING)
    logging.getLogger("urllib3").setLevel(logging.ERROR)
    return logger


LOG = logging.getLogger("kubeautopsy")


def imprimir_banner(cfg: "Configuracao") -> None:
    escopo = "todos os namespaces" if cfg.todos_namespaces else "namespace '{}'".format(cfg.namespace)
    linhas = [
        Paleta.aplica("╔══════════════════════════════════════════════════════════════╗", Cor.MAGENTA),
        Paleta.aplica("║", Cor.MAGENTA)
        + Paleta.aplica("   K U B E A U T O P S Y   ·   O   E S P I Ã O   v{:<7}".format(__version__), Cor.NEGRITO, Cor.BRANCO)
        + Paleta.aplica("     ║", Cor.MAGENTA),
        Paleta.aplica("║", Cor.MAGENTA)
        + Paleta.aplica("   legista de microsserviços · vigília em tempo real           ", Cor.FRACO, Cor.MAGENTA_VIVO)
        + Paleta.aplica("║", Cor.MAGENTA),
        Paleta.aplica("╚══════════════════════════════════════════════════════════════╝", Cor.MAGENTA),
    ]
    print("\n".join(linhas))
    print(
        "  {} {}   {} {}   {} {}".format(
            Paleta.aplica("escopo:", Cor.CINZA),
            Paleta.aplica(escopo, Cor.CIANO_VIVO),
            Paleta.aplica("logs:", Cor.CINZA),
            Paleta.aplica("{} linhas".format(cfg.linhas_log), Cor.CIANO_VIVO),
            Paleta.aplica("cooldown:", Cor.CINZA),
            Paleta.aplica("{:.0f}s".format(cfg.cooldown_segundos), Cor.CIANO_VIVO),
        )
    )
    if cfg.ollama.modo == "heuristico":
        print(
            "  {} {}\n".format(
                Paleta.aplica("cérebro:", Cor.CINZA),
                Paleta.aplica("heurístico local (sem LLM) — roda em qualquer máquina", Cor.MAGENTA_VIVO),
            )
        )
    elif cfg.ollama.modo == "api":
        try:
            provedor, modelo, base_url, _ = cfg.api.resolver()
            descricao = "{} · {} @ {}".format(provedor, modelo, base_url)
        except RuntimeError:
            descricao = "API remota (chave ausente — degradará para heurística)"
        print(
            "  {} {}\n".format(
                Paleta.aplica("cérebro:", Cor.CINZA),
                Paleta.aplica(descricao, Cor.MAGENTA_VIVO),
            )
        )
    else:
        sufixo = " · modo estrito, sem fallback" if cfg.ollama.modo == "ollama" else ""
        print(
            "  {} {} {} {}{}\n".format(
                Paleta.aplica("cérebro:", Cor.CINZA),
                Paleta.aplica(cfg.ollama.modelo, Cor.MAGENTA_VIVO),
                Paleta.aplica("@", Cor.CINZA),
                Paleta.aplica(cfg.ollama.host + "/api/generate", Cor.MAGENTA_VIVO),
                Paleta.aplica(sufixo, Cor.CINZA),
            )
        )


# ---------------------------------------------------------------------------
# Configuração
# ---------------------------------------------------------------------------


#: Motivos de ``state.waiting`` que caracterizam óbito ou agonia do contêiner.
MOTIVOS_ESPERA_FATAIS: dict[str, str] = {
    "CrashLoopBackOff": "Contêiner reiniciando em loop após falhas sucessivas",
    "ImagePullBackOff": "Kubelet não conseguiu baixar a imagem",
    "ErrImagePull": "Erro ao puxar a imagem do registry",
    "InvalidImageName": "Referência de imagem malformada",
    "CreateContainerConfigError": "ConfigMap/Secret referenciado não existe ou é inválido",
    "CreateContainerError": "Runtime falhou ao criar o contêiner",
    "RunContainerError": "Runtime falhou ao iniciar o processo do contêiner",
}

#: Motivos de ``state.terminated`` (ou ``lastState.terminated``) relevantes.
MOTIVOS_TERMINO_FATAIS: dict[str, str] = {
    "OOMKilled": "Kernel matou o processo por estouro do limite de memória",
    "Error": "Processo encerrou com exit code diferente de zero",
    "ContainerCannotRun": "Comando de entrypoint inexistente ou sem permissão de execução",
    "DeadlineExceeded": "Pod excedeu o activeDeadlineSeconds",
    "StartError": "Falha durante o start do contêiner",
    "Evicted": "Pod despejado do nó por pressão de recursos",
}

MOTIVOS_PADRAO: frozenset[str] = frozenset(MOTIVOS_ESPERA_FATAIS) | frozenset(MOTIVOS_TERMINO_FATAIS)

NAMESPACES_IGNORADOS_PADRAO: tuple[str, ...] = ("kube-system", "kube-public", "kube-node-lease", "local-path-storage")


@dataclass(frozen=True)
class ConfiguracaoOllama:
    """Parâmetros do Cérebro. Host e modelo aceitam override por variável de ambiente."""

    host: str = os.environ.get("OLLAMA_HOST", "http://localhost:11434")
    modelo: str = os.environ.get("KUBEAUTOPSY_MODELO", "llama3.2:3b")
    timeout_segundos: float = 600.0
    temperatura: float = 0.2
    num_ctx: int = 2048
    max_tokens: int = 450
    keep_alive: str = "10m"
    tentativas: int = 3
    usar_fallback: bool = True
    preload: bool = True
    #: "auto"       — tenta o Ollama e degrada para heurística (comportamento clássico).
    #: "heuristico" — nunca consulta o LLM: laudos determinísticos em milissegundos.
    #:                É o modo para máquinas modestas e para CI.
    #: "ollama"     — exige o LLM e falha alto se ele não responder (equivale a --sem-fallback).
    #: "api"        — inferência remota (Anthropic/OpenAI-compatível): laudo em segundos
    #:                em qualquer máquina, ao custo de centavos e de enviar logs à nuvem.
    modo: str = "auto"

    def __post_init__(self) -> None:
        # OLLAMA_HOST costuma vir como "localhost:11434", sem esquema.
        host = self.host.strip()
        if not host.startswith(("http://", "https://")):
            host = "http://" + host
        object.__setattr__(self, "host", host.rstrip("/"))


@dataclass(frozen=True)
class ConfiguracaoAPI:
    """Cérebro remoto (Anthropic ou qualquer endpoint OpenAI-compatível).

    A chave NUNCA entra por flag de CLI — segredo em argv vaza em ``ps``,
    shell history e logs de CI. Somente variável de ambiente:
    ``ANTHROPIC_API_KEY`` ou ``OPENAI_API_KEY``.
    """

    provedor: str = "auto"  # auto | anthropic | openai
    modelo: str = ""        # vazio = default do provedor
    base_url: str = ""      # vazio = endpoint oficial; OPENAI_BASE_URL cobre compatíveis
    timeout_segundos: float = 60.0
    max_tokens: int = 600
    temperatura: float = 0.2

    def resolver(self) -> tuple[str, str, str, str]:
        """Devolve (provedor, modelo, base_url, chave) ou levanta com instrução clara."""
        chave_anthropic = os.environ.get("ANTHROPIC_API_KEY", "").strip()
        chave_openai = os.environ.get("OPENAI_API_KEY", "").strip()

        provedor = self.provedor
        if provedor == "auto":
            provedor = "anthropic" if chave_anthropic else ("openai" if chave_openai else "")
        if provedor == "anthropic":
            if not chave_anthropic:
                raise RuntimeError("--cerebro api com provedor anthropic exige ANTHROPIC_API_KEY no ambiente")
            return (
                "anthropic",
                self.modelo or "claude-haiku-4-5",
                (self.base_url or "https://api.anthropic.com").rstrip("/"),
                chave_anthropic,
            )
        if provedor == "openai":
            if not chave_openai:
                raise RuntimeError("--cerebro api com provedor openai exige OPENAI_API_KEY no ambiente")
            return (
                "openai",
                self.modelo or "gpt-4o-mini",
                (self.base_url or os.environ.get("OPENAI_BASE_URL", "https://api.openai.com")).rstrip("/"),
                chave_openai,
            )
        raise RuntimeError(
            "--cerebro api sem chave: exporte ANTHROPIC_API_KEY ou OPENAI_API_KEY antes de iniciar a vigília"
        )


@dataclass(frozen=True)
class Configuracao:
    """Parâmetros de operação do Espião. Imutável após o parse dos argumentos."""

    namespace: str = "eshop"
    todos_namespaces: bool = False
    namespaces_ignorados: frozenset[str] = frozenset(NAMESPACES_IGNORADOS_PADRAO)
    motivos_monitorados: frozenset[str] = MOTIVOS_PADRAO
    seletor_rotulos: Optional[str] = None

    linhas_log: int = 120
    max_caracteres_log: int = 12_000
    cooldown_segundos: float = 300.0
    max_autopsias_concorrentes: int = 1

    timeout_watch_segundos: int = 300
    timeout_desligamento: float = 10.0
    backoff_inicial: float = 1.0
    backoff_maximo: float = 60.0
    tamanho_fila: int = 512

    kubeconfig: Optional[str] = None
    contexto: Optional[str] = None
    verboso: bool = False

    #: > 0 encerra a vigília após N autópsias concluídas — modo CI/demonstração.
    laudos_max: int = 0
    #: diretório onde cada laudo é gravado como JSON (artefato de CI); None desliga.
    saida_json: Optional[str] = None
    #: caminho do arquivo de casos (memória entre rodadas); vazio = ./arquivo-de-casos.json
    arquivo_casos: str = ""

    ollama: ConfiguracaoOllama = field(default_factory=ConfiguracaoOllama)
    api: ConfiguracaoAPI = field(default_factory=ConfiguracaoAPI)

    def monitora(self, motivo: str) -> bool:
        return motivo in self.motivos_monitorados

    def ignora_namespace(self, namespace: str) -> bool:
        return self.todos_namespaces and namespace in self.namespaces_ignorados


# ---------------------------------------------------------------------------
# Modelo de domínio
# ---------------------------------------------------------------------------


@dataclass
class Incidente:
    """Um óbito de contêiner, com todo o contexto forense disponível."""

    namespace: str
    pod: str
    container: str
    motivo: str
    descricao: str
    exit_code: Optional[int] = None
    sinal: Optional[int] = None
    reinicios: int = 0
    mensagem: Optional[str] = None
    imagem: Optional[str] = None
    node: Optional[str] = None
    fase: Optional[str] = None
    e_init_container: bool = False
    limite_memoria: Optional[str] = None
    limite_cpu: Optional[str] = None
    detectado_em: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    @property
    def chave(self) -> str:
        """Identidade de uma *encarnação* do contêiner — base da deduplicação."""
        return "{}/{}/{}#{}:{}".format(self.namespace, self.pod, self.container, self.reinicios, self.motivo)

    @property
    def chave_agregacao(self) -> str:
        """Identidade do *incidente* através das encarnações (sem o contador de restarts).

        Um Pod em CrashLoopBackOff morre da mesma causa dezenas de vezes; cada
        morte é uma encarnação nova (``chave`` distinta), mas o incidente é um
        só. Esta chave permite emitir UM laudo completo por janela de cooldown e
        tratar as mortes seguintes como recorrência, não como caso novo.
        """
        return "{}/{}/{}:{}".format(self.namespace, self.pod, self.container, self.motivo)

    @property
    def referencia(self) -> str:
        return "{}/{}[{}]".format(self.namespace, self.pod, self.container)

    @property
    def gravidade(self) -> str:
        if self.motivo == "OOMKilled":
            return "CRITICA"
        if self.motivo in ("CrashLoopBackOff", "Evicted"):
            return "ALTA"
        return "MEDIA"

    def resumo_colorido(self) -> str:
        cor_motivo = {
            "CRITICA": (Cor.NEGRITO, Cor.VERMELHO_VIVO),
            "ALTA": (Cor.VERMELHO_VIVO,),
            "MEDIA": (Cor.AMARELO_VIVO,),
        }[self.gravidade]
        partes = [
            Paleta.aplica(self.motivo, *cor_motivo),
            Paleta.aplica(self.referencia, Cor.CIANO_VIVO),
        ]
        if self.exit_code is not None:
            partes.append(Paleta.aplica("exit={}".format(self.exit_code), Cor.CINZA))
        if self.reinicios:
            partes.append(Paleta.aplica("restarts={}".format(self.reinicios), Cor.CINZA))
        if self.limite_memoria:
            partes.append(Paleta.aplica("mem_limit={}".format(self.limite_memoria), Cor.CINZA))
        return "  ".join(partes)

    def para_dicionario(self) -> dict[str, Any]:
        """Payload estruturado — é isto que o Cérebro recebe como contexto."""
        return {
            "namespace": self.namespace,
            "pod": self.pod,
            "container": self.container,
            "init_container": self.e_init_container,
            "motivo": self.motivo,
            "descricao": self.descricao,
            "exit_code": self.exit_code,
            "sinal": self.sinal,
            "reinicios": self.reinicios,
            "mensagem_kubelet": self.mensagem,
            "imagem": self.imagem,
            "node": self.node,
            "fase_do_pod": self.fase,
            "limite_memoria": self.limite_memoria,
            "limite_cpu": self.limite_cpu,
            "gravidade": self.gravidade,
            "detectado_em": self.detectado_em.isoformat(),
        }


@dataclass
class Laudo:
    """Resultado devolvido pelo Cérebro, nos três eixos do laudo KubeAutopsy."""

    diagnostico_tecnico: str
    impacto_negocio: str
    licao_pedagogica: str
    evidencias: list[str] = field(default_factory=list)
    confianca: float = 0.0
    #: Antecipação forense: o que acontecerá com a PRÓXIMA encarnação se nada
    #: mudar — porque o kubelet ressuscita o contêiner amnésico, mas nós não.
    prognostico: str = ""
    modelo: str = "?"
    latencia_ms: int = 0
    origem: str = "llm"
    tokens_gerados: int = 0
    tokens_por_segundo: float = 0.0

    @property
    def veio_do_llm(self) -> bool:
        return self.origem == "llm"


# ---------------------------------------------------------------------------
# Higiene: mascaramento de segredos antes de exportar logs
# ---------------------------------------------------------------------------


class Redator:
    """Mascara credenciais em texto livre antes de sair do processo.

    Nunca é perfeito, mas evita o vazamento acidental óbvio (senha em DSN,
    Bearer token, chave de API) ao mandar logs de produção para o LLM.
    """

    PADROES: tuple[tuple[re.Pattern[str], str], ...] = (
        (re.compile(r"(?i)\b(bearer)\s+[A-Za-z0-9._\-]{12,}"), r"\1 ***REDACTED***"),
        (re.compile(r"(?i)\b(api[_-]?key|token|secret|passwd|password|senha)\b(\s*[:=]\s*)(\"|')?[^\s\"',;]{4,}"),
         r"\1\2***REDACTED***"),
        (re.compile(r"\b([a-zA-Z][a-zA-Z0-9+.\-]*://[^:/\s]+):([^@/\s]{3,})@"), r"\1:***REDACTED***@"),
        (re.compile(r"\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\b"), "***JWT_REDACTED***"),
        (re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b"), "***AWS_KEY_REDACTED***"),
    )

    @classmethod
    def limpar(cls, texto: str) -> str:
        for padrao, substituicao in cls.PADROES:
            texto = padrao.sub(substituicao, texto)
        return texto


# ---------------------------------------------------------------------------
# Arquivo de Casos: a memória que o kubelet não tem
# ---------------------------------------------------------------------------


class ArquivoDeCasos:
    """Memória forense persistente, indexada pela assinatura da morte.

    O Kubernetes ressuscita contêineres amnésicos: a próxima encarnação sobe
    com o mesmo spec, ignorando tudo que a anterior sofreu. Este arquivo é o
    contrapeso — cada assinatura (namespace/contêiner + motivo + exceção raiz)
    acumula ocorrências em JSON no disco, sobrevivendo inclusive ao reinício
    do próprio Espião. É o embrião da epidemiologia: reincidência local hoje,
    detecção de surto entre serviços amanhã.
    """

    def __init__(self, caminho: str) -> None:
        self._caminho = caminho
        self._casos: dict[str, dict[str, Any]] = {}
        self._carregar()

    def _carregar(self) -> None:
        try:
            with open(self._caminho, "r", encoding="utf-8") as arquivo:
                self._casos = json.load(arquivo)
            if self._casos:
                LOG.info(
                    "%s arquivo de casos carregado: %d assinatura(s) de morte conhecida(s)",
                    Paleta.aplica("🗂", Cor.AZUL_VIVO),
                    len(self._casos),
                )
        except FileNotFoundError:
            self._casos = {}
        except (OSError, json.JSONDecodeError) as erro:
            LOG.warning("arquivo de casos ilegível (%s) — começando memória nova", erro)
            self._casos = {}

    def _salvar(self) -> None:
        try:
            os.makedirs(os.path.dirname(self._caminho) or ".", exist_ok=True)
            with open(self._caminho, "w", encoding="utf-8") as arquivo:
                json.dump(self._casos, arquivo, ensure_ascii=False, indent=1)
        except OSError as erro:
            LOG.warning("não foi possível persistir o arquivo de casos: %s", erro)

    @staticmethod
    def chave(incidente: "Incidente", assinatura: Optional[tuple[str, str]]) -> str:
        tipo_exc = assinatura[0] if assinatura else "-"
        return "{}/{}:{}:{}".format(incidente.namespace, incidente.container, incidente.motivo, tipo_exc)

    def registrar(self, incidente: "Incidente", assinatura: Optional[tuple[str, str]]) -> dict[str, Any]:
        """Anota mais uma morte na ficha e devolve a ficha atualizada."""
        chave = self.chave(incidente, assinatura)
        agora = datetime.now(timezone.utc).isoformat()
        ficha = self._casos.get(chave)
        if ficha is None:
            ficha = {
                "ocorrencias": 0,
                "primeira_vez": agora,
                "exemplo_mensagem": assinatura[1][:180] if assinatura else "",
            }
            self._casos[chave] = ficha
        ficha["ocorrencias"] = int(ficha.get("ocorrencias", 0)) + 1
        ficha["ultima_vez"] = agora
        self._salvar()
        return dict(ficha, chave=chave)


# ---------------------------------------------------------------------------
# Deduplicação com cooldown
# ---------------------------------------------------------------------------


class RegistroDeIncidentes:
    """Memória de curto prazo do Espião.

    Um Pod em CrashLoopBackOff gera eventos de watch a cada poucos segundos.
    Sem isto, o Cérebro seria bombardeado com a mesma autópsia indefinidamente.
    A chave inclui o contador de reinícios, então uma *nova* falha do mesmo
    contêiner é sempre analisada de novo.
    """

    def __init__(self, cooldown_segundos: float, capacidade: int = 4096) -> None:
        self._cooldown = cooldown_segundos
        self._capacidade = capacidade
        self._visto: dict[str, float] = {}

    def ja_analisado(self, chave: str) -> bool:
        agora = time.monotonic()
        expiracao = self._visto.get(chave)
        if expiracao is None:
            return False
        if expiracao <= agora:
            self._visto.pop(chave, None)
            return False
        return True

    def registrar(self, chave: str) -> None:
        self._coletar_lixo()
        self._visto[chave] = time.monotonic() + self._cooldown

    def _coletar_lixo(self) -> None:
        agora = time.monotonic()
        if len(self._visto) < self._capacidade:
            expirados = [c for c, t in self._visto.items() if t <= agora]
        else:
            # Sob pressão, descarta os mais antigos independentemente do TTL.
            ordenados = sorted(self._visto.items(), key=lambda par: par[1])
            expirados = [c for c, _ in ordenados[: self._capacidade // 4]]
        for chave in expirados:
            self._visto.pop(chave, None)

    def __len__(self) -> int:
        return len(self._visto)


class Backoff:
    """Backoff exponencial com teto — sem jitter aleatório por simplicidade."""

    def __init__(self, inicial: float, maximo: float, fator: float = 2.0) -> None:
        self._inicial = inicial
        self._maximo = maximo
        self._fator = fator
        self._atual = inicial

    def proximo(self) -> float:
        valor = self._atual
        self._atual = min(self._atual * self._fator, self._maximo)
        return valor

    def resetar(self) -> None:
        self._atual = self._inicial


# ---------------------------------------------------------------------------
# Conexão com o cluster
# ---------------------------------------------------------------------------


class ClienteKubernetes:
    """Encapsula a autenticação e expõe apenas o que o Espião precisa."""

    def __init__(self, kubeconfig: Optional[str] = None, contexto: Optional[str] = None) -> None:
        self._kubeconfig = kubeconfig
        self._contexto = contexto
        self._api: Optional[client.CoreV1Api] = None
        self.descricao_conexao = "desconhecida"

    def conectar(self) -> client.CoreV1Api:
        if self._api is not None:
            return self._api

        try:
            config.load_incluster_config()
            self.descricao_conexao = "in-cluster (ServiceAccount)"
        except ConfigException:
            try:
                config.load_kube_config(config_file=self._kubeconfig, context=self._contexto)
                self.descricao_conexao = "kubeconfig (contexto '{}')".format(self._nome_do_contexto())
            except Exception as erro:  # noqa: BLE001 - queremos a mensagem crua aqui
                raise RuntimeError(
                    "não foi possível carregar credenciais do cluster: {}".format(erro)
                ) from erro

        self._api = client.CoreV1Api()
        return self._api

    def _nome_do_contexto(self) -> str:
        if self._contexto:
            return self._contexto
        try:
            _, ativo = config.list_kube_config_contexts(config_file=self._kubeconfig)
            return (ativo or {}).get("name", "?")
        except Exception:  # noqa: BLE001 - meramente cosmetico
            return "?"

    def verificar_saude(self) -> str:
        """Faz um GET barato para falhar cedo se o cluster estiver inacessível."""
        api = self.conectar()
        versao = client.VersionApi().get_code()
        nos = api.list_node(limit=1, _request_timeout=10)
        total_nos = len(nos.items)
        return "Kubernetes {} · {} nó(s) visível(is)".format(versao.git_version, total_nos)


# ---------------------------------------------------------------------------
# Detector de falhas
# ---------------------------------------------------------------------------


class DetectorDeFalhas:
    """Traduz o ``status`` de um Pod em uma lista de incidentes acionáveis.

    A lógica central: o motivo em ``state.waiting`` diz *que o Kubernetes
    desistiu*, mas o motivo verdadeiro da morte está em ``lastState.terminated``.
    Um Pod em CrashLoopBackOff cujo lastState é OOMKilled é um problema de
    memória, não de aplicação — e a autópsia precisa saber a diferença.
    """

    def __init__(self, cfg: Configuracao) -> None:
        self._cfg = cfg

    def analisar(self, pod: Any) -> list[Incidente]:
        status = getattr(pod, "status", None)
        metadata = getattr(pod, "metadata", None)
        if status is None or metadata is None:
            return []

        namespace = metadata.namespace or "default"
        nome_pod = metadata.name or "?"
        node = getattr(status, "host_ip", None) or getattr(getattr(pod, "spec", None), "node_name", None)
        fase = getattr(status, "phase", None)

        limites = self._mapear_limites(pod)
        incidentes: list[Incidente] = []

        statuses_init = getattr(status, "init_container_statuses", None) or []
        statuses_app = getattr(status, "container_statuses", None) or []
        grupos = ((statuses_init, True), (statuses_app, False))
        for statuses, e_init in grupos:
            for st in statuses:
                incidente = self._avaliar_container(st, e_init, namespace, nome_pod, node, fase, limites)
                if incidente is not None:
                    incidentes.append(incidente)

        # Pod despejado (Evicted): a informação vive na fase/razão do Pod, não do contêiner.
        if fase == "Failed" and getattr(status, "reason", None) == "Evicted" and self._cfg.monitora("Evicted"):
            incidentes.append(
                Incidente(
                    namespace=namespace,
                    pod=nome_pod,
                    container=(statuses_app[0].name if statuses_app else "?"),
                    motivo="Evicted",
                    descricao=MOTIVOS_TERMINO_FATAIS["Evicted"],
                    mensagem=getattr(status, "message", None),
                    node=node,
                    fase=fase,
                )
            )

        return incidentes

    def _avaliar_container(
        self,
        st: Any,
        e_init: bool,
        namespace: str,
        nome_pod: str,
        node: Optional[str],
        fase: Optional[str],
        limites: dict[str, dict[str, Optional[str]]],
    ) -> Optional[Incidente]:
        estado = getattr(st, "state", None)
        ultimo_estado = getattr(st, "last_state", None)
        esperando = getattr(estado, "waiting", None) if estado else None
        terminado = getattr(estado, "terminated", None) if estado else None
        terminado_anterior = getattr(ultimo_estado, "terminated", None) if ultimo_estado else None

        motivo: Optional[str] = None
        descricao = ""
        mensagem: Optional[str] = None
        exit_code: Optional[int] = None
        sinal: Optional[int] = None

        if esperando is not None and esperando.reason in MOTIVOS_ESPERA_FATAIS:
            motivo = esperando.reason
            descricao = MOTIVOS_ESPERA_FATAIS[motivo]
            mensagem = esperando.message
            # O óbito real está no estado anterior — ele é quem tem a verdade.
            if terminado_anterior is not None:
                exit_code = terminado_anterior.exit_code
                sinal = terminado_anterior.signal
                if terminado_anterior.reason in MOTIVOS_TERMINO_FATAIS:
                    motivo = terminado_anterior.reason
                    descricao = "{} (kubelet reportava {})".format(
                        MOTIVOS_TERMINO_FATAIS[terminado_anterior.reason], esperando.reason
                    )
                    mensagem = terminado_anterior.message or mensagem

        elif terminado is not None and terminado.exit_code not in (0, None):
            motivo = terminado.reason or "Error"
            descricao = MOTIVOS_TERMINO_FATAIS.get(motivo, "Contêiner encerrou de forma anômala")
            mensagem = terminado.message
            exit_code = terminado.exit_code
            sinal = terminado.signal

        elif terminado_anterior is not None and terminado_anterior.reason == "OOMKilled":
            # Contêiner já reiniciou e voltou a rodar, mas foi OOM na vida passada.
            motivo = "OOMKilled"
            descricao = MOTIVOS_TERMINO_FATAIS["OOMKilled"]
            mensagem = terminado_anterior.message
            exit_code = terminado_anterior.exit_code
            sinal = terminado_anterior.signal

        if motivo is None or not self._cfg.monitora(motivo):
            return None

        limite = limites.get(st.name, {})
        return Incidente(
            namespace=namespace,
            pod=nome_pod,
            container=st.name,
            motivo=motivo,
            descricao=descricao,
            exit_code=exit_code,
            sinal=sinal,
            reinicios=getattr(st, "restart_count", 0) or 0,
            mensagem=mensagem,
            imagem=getattr(st, "image", None),
            node=node,
            fase=fase,
            e_init_container=e_init,
            limite_memoria=limite.get("memoria"),
            limite_cpu=limite.get("cpu"),
        )

    @staticmethod
    def _mapear_limites(pod: Any) -> dict[str, dict[str, Optional[str]]]:
        """Extrai ``resources.limits`` por contêiner — contexto vital para OOM."""
        mapa: dict[str, dict[str, Optional[str]]] = {}
        spec = getattr(pod, "spec", None)
        if spec is None:
            return mapa
        todos = list(getattr(spec, "init_containers", None) or []) + list(getattr(spec, "containers", None) or [])
        for c in todos:
            recursos = getattr(c, "resources", None)
            limites = getattr(recursos, "limits", None) or {}
            requisicoes = getattr(recursos, "requests", None) or {}
            mapa[c.name] = {
                "memoria": limites.get("memory") or requisicoes.get("memory"),
                "cpu": limites.get("cpu") or requisicoes.get("cpu"),
            }
        return mapa


# ---------------------------------------------------------------------------
# Coletor de logs
# ---------------------------------------------------------------------------


class ColetorDeLogs:
    """Busca os logs da encarnação morta do contêiner.

    Sempre tenta ``previous=True`` primeiro: em um CrashLoopBackOff, o
    contêiner *atual* está vazio ou nem existe — a evidência está no cadáver.
    """

    SEM_LOGS = "<sem logs disponíveis: o contêiner provavelmente morreu antes de escrever em stdout/stderr>"

    def __init__(self, api: client.CoreV1Api, cfg: Configuracao, executor: ThreadPoolExecutor) -> None:
        self._api = api
        self._cfg = cfg
        self._executor = executor

    async def coletar(self, incidente: Incidente) -> str:
        loop = asyncio.get_running_loop()
        bruto = await loop.run_in_executor(self._executor, self._coletar_bloqueante, incidente)
        return self._normalizar(bruto)

    def _coletar_bloqueante(self, incidente: Incidente) -> str:
        for anterior in (True, False):
            texto = self._ler(incidente, anterior, tail_lines=self._cfg.linhas_log)
            if texto is None:
                continue

            # COLHEITA PROFUNDA: se o que veio parece pilha (.NET despeja
            # centenas de frames) mas nenhum "XxxException:" está presente,
            # o cabeçalho com a causa raiz ficou ACIMA do tail_lines — o corpo
            # chegou decapitado na fonte. Voltamos ao kubelet pelo dump inteiro.
            if (
                texto
                and not PADRAO_EXCECAO_DOTNET.search(texto)
                and ("inner exception" in texto or "   at " in texto)
            ):
                LOG.info(
                    "%s colheita profunda: cabeçalho da exceção fora das últimas %d linhas — recuperando o dump completo",
                    Paleta.aplica("⇣", Cor.AZUL_VIVO),
                    self._cfg.linhas_log,
                )
                completo = self._ler(incidente, anterior, tail_lines=None)
                if completo and PADRAO_EXCECAO_DOTNET.search(completo):
                    texto = completo

            if texto and texto.strip():
                origem = "encarnação anterior" if anterior else "instância corrente"
                LOG.debug("%s logs obtidos da %s (%d bytes)", incidente.referencia, origem, len(texto))
                return texto
        return ""

    def _ler(self, incidente: Incidente, anterior: bool, tail_lines: Optional[int]) -> Optional[str]:
        """Uma leitura no kubelet. None = tente a próxima fonte; '' = desista."""
        kwargs: dict[str, Any] = {
            "name": incidente.pod,
            "namespace": incidente.namespace,
            "container": incidente.container,
            "previous": anterior,
            "timestamps": True,
            "limit_bytes": 200_000,  # teto de segurança para o dump completo
            "_request_timeout": 15,
        }
        if tail_lines is not None:
            kwargs["tail_lines"] = tail_lines
        try:
            texto = self._api.read_namespaced_pod_log(**kwargs)
        except ApiException as erro:
            # 400: não há contêiner anterior. 404: Pod já foi coletado pelo GC.
            if erro.status in (400, 404) and anterior:
                LOG.debug(
                    "%s sem log anterior (HTTP %s), tentando log corrente",
                    incidente.referencia,
                    erro.status,
                )
                return None
            LOG.warning(
                "%s falha ao ler logs (HTTP %s): %s",
                Paleta.aplica(incidente.referencia, Cor.CIANO_VIVO),
                erro.status,
                (erro.reason or "").strip(),
            )
            return ""
        except Exception as erro:  # noqa: BLE001 - coleta nunca derruba o Espião
            LOG.warning("%s erro inesperado ao ler logs: %s", incidente.referencia, erro)
            return ""

        if texto and isinstance(texto, bytes):
            texto = texto.decode("utf-8", errors="replace")
        elif isinstance(texto, str) and texto.startswith(("b'", 'b"')) and "\\n" in texto:
            # O client às vezes entrega str(bytes): "b'...\\n...'" — o corpo
            # embalsamado em plástico. Desfazemos para recuperar as linhas.
            try:
                import ast as _ast
                texto = _ast.literal_eval(texto).decode("utf-8", errors="replace")
            except (ValueError, SyntaxError):
                texto = texto.replace("\\n", "\n").replace("\\t", "\t")
        return texto or ""

    def _normalizar(self, bruto: str) -> str:
        if not bruto or not bruto.strip():
            return self.SEM_LOGS
        limpo = Redator.limpar(bruto.strip())
        if len(limpo) > self._cfg.max_caracteres_log:
            # Cabeça E cauda: num crash de boot .NET, o "XxxException: msg" está
            # no INÍCIO do dump e a pilha fatal no fim. Cadeias Autofac com 5
            # níveis de "--->" são verborrágicas: metade do orçamento vai para a
            # cabeça, para que a exceção MAIS INTERNA (a verdade) não caia no
            # meio truncado.
            cabeca = max(2000, self._cfg.max_caracteres_log // 2)
            cauda = self._cfg.max_caracteres_log - cabeca
            limpo = (
                limpo[:cabeca]
                + "\n<... meio truncado ({} caracteres omitidos) ...>\n".format(len(limpo) - cabeca - cauda)
                + limpo[-cauda:]
            )
        return limpo


# ---------------------------------------------------------------------------
# O Cérebro — integração real com o Ollama (API nativa /api/generate)
# ---------------------------------------------------------------------------


class ErroOllama(RuntimeError):
    """Falha ao obter um laudo do LLM local."""


class ModeloIndisponivel(ErroOllama):
    """O modelo pedido não existe no host do Ollama — erro permanente, sem retry."""


#: Contrato de saída exigido do modelo, nos três eixos do laudo KubeAutopsy.
#: O Ollama >= 0.5 aceita um JSON Schema em ``format`` e passa a decodificar com
#: gramática restrita, o que praticamente elimina alucinação de estrutura.
#: Versões antigas caem automaticamente para ``format="json"``.
ESQUEMA_LAUDO: dict[str, Any] = {
    "type": "object",
    "properties": {
        "diagnostico_tecnico": {"type": "string"},
        "impacto_negocio": {"type": "string"},
        "licao_pedagogica": {"type": "string"},
        "evidencias": {"type": "array", "items": {"type": "string"}},
        "confianca": {"type": "number"},
    },
    "required": ["diagnostico_tecnico", "impacto_negocio", "licao_pedagogica", "evidencias", "confianca"],
}


PROMPT_SISTEMA = """Você é o KubeAutopsy, legista de microsserviços do eShopOnContainers \
(e-commerce .NET distribuído). Faz autópsia de contêiner morto no Kubernetes.

Responda SÓ com JSON válido, sem markdown, nestes 3 eixos:
- diagnostico_tecnico: o MECANISMO da morte (o que o processo fazia, por que a memória/CPU acabou).\
Proibido responder apenas repetindo o motivo ou o exit code — isso já é sabido; explique a origem.
- impacto_negocio: que jornada do cliente quebra (carrinho, checkout, catálogo, login) e o que a empresa perde.
- licao_pedagogica: o princípio de arquitetura que evitaria a falha. Ensine o conceito, não o remendo.
- evidencias: trechos VERBATIM dos logs. Nunca invente linha.
- confianca: 0 a 1. Evidência fraca = confiança baixa.

Exit codes: 137=SIGKILL (OOM ou liveness), 143=SIGTERM, 139=SIGSEGV, 1=erro da app, 126/127=entrypoint inválido.
CrashLoopBackOff é sintoma, não causa. IDIOMA OBRIGATÓRIO: português do Brasil em TODOS os campos \
— nunca espanhol, nunca inglês. Direto, sem preâmbulo.

{"diagnostico_tecnico":"...","impacto_negocio":"...","licao_pedagogica":"...","evidencias":["..."],"confianca":0.87}"""


#: Tradução de nome de microsserviço do eShopOnContainers para a regra de negócio
#: que ele sustenta. É isto que permite ao modelo escrever um "impacto no negócio"
#: concreto em vez do genérico "o serviço ficou indisponível".
MAPA_ESHOP: tuple[tuple[str, str], ...] = (
    ("catalog", "Catálogo de produtos — vitrine, busca e detalhe de item. Sem ele a loja abre vazia."),
    ("basket", "Carrinho de compras (estado em Redis) — itens adicionados e a intenção de compra do cliente."),
    ("ordering", "Pedidos e checkout — criação, confirmação e o saga de finalização da compra."),
    ("payment", "Processamento de pagamento — a etapa que converte pedido em receita."),
    ("identity", "Identidade e autenticação (IdentityServer) — login, tokens e sessão do cliente."),
    ("webhook", "Webhooks para integradores externos — notificações de eventos de negócio."),
    ("signalr", "Notificações em tempo real do status do pedido para o cliente."),
    ("aggregator", "Agregador BFF — compõe respostas de vários microsserviços para o front."),
    ("webshoppingagg", "Agregador BFF de compras — compõe catálogo e carrinho para o front."),
    ("webmvc", "Front-end web MVC — a loja que o cliente enxerga."),
    ("webspa", "Front-end SPA — a loja que o cliente enxerga."),
    ("webstatus", "Health dashboard da plataforma — observabilidade dos demais serviços."),
    ("rabbitmq", "Barramento de eventos — integração assíncrona entre os microsserviços."),
    ("sqldata", "Banco relacional (SQL Server) — persistência de catálogo, pedidos e identidade."),
    ("basketdata", "Redis do carrinho — estado volátil das compras em andamento."),
    ("nosqldata", "MongoDB — persistência de dados de localização/marketing."),
    ("seq", "Agregação de logs estruturados da plataforma."),
)


def inferir_dominio_de_negocio(nome_pod: str) -> str:
    """Deduz a regra de negócio do eShop a partir do nome do Pod.

    Heurística deliberadamente simples: os Deployments do eShopOnContainers
    carregam o domínio no nome (``catalog-api``, ``basket-api``, ``ordering-
    backgroundtasks``). Quando nada casa, devolvemos texto neutro em vez de
    chutar — um impacto de negócio inventado é pior que nenhum.
    """
    alvo = nome_pod.lower()
    for chave, descricao in MAPA_ESHOP:
        if chave in alvo:
            return descricao
    return "Serviço não mapeado no catálogo do eShop — infira o impacto pelos logs e pelo nome do Pod."


class ClienteOllama:
    """Cliente HTTP do Ollama local, sobre a API nativa ``/api/generate``.

    Usa ``requests`` com uma ``Session`` reaproveitada — pooling de conexão
    importa aqui porque o Ollama mantém o modelo quente entre requisições e uma
    conexão nova a cada autópsia desperdiça handshake em pleno incidente.

    ``requests`` é bloqueante, então **toda** chamada é despachada para uma
    thread via :func:`asyncio.to_thread`. O event loop do Espião nunca para:
    enquanto um laudo é inferido, o watch continua consumindo eventos e outras
    autópsias seguem em paralelo (limitadas pelo semáforo).
    """

    def __init__(self, cfg: "ConfiguracaoOllama") -> None:
        self._cfg = cfg
        self._sessao = requests.Session()
        adaptador = requests.adapters.HTTPAdapter(pool_connections=4, pool_maxsize=4, max_retries=0)
        self._sessao.mount("http://", adaptador)
        self._sessao.mount("https://", adaptador)
        self._sessao.headers.update({"Content-Type": "application/json", "User-Agent": "KubeAutopsy/{}".format(__version__)})

        self._suporta_esquema = True
        self._modelo_resolvido: Optional[str] = None
        self._alerta_indisponivel_emitido = False

    @staticmethod
    async def _em_thread_daemon(funcao: Callable[..., Any], *args: Any) -> Any:
        """Executa uma chamada bloqueante numa thread daemon.

        Diferente de ``asyncio.to_thread``, que usa o executor default com
        threads não-daemon: se o desligamento cancelar a task enquanto o
        ``requests`` ainda espera o Ollama, a thread não-daemon seguraria o
        interpretador até o timeout inteiro expirar.
        """
        futuro: "Future[Any]" = Future()

        def alvo() -> None:
            if not futuro.set_running_or_notify_cancel():
                return
            try:
                futuro.set_result(funcao(*args))
            except BaseException as erro:  # noqa: BLE001 - repassamos ao chamador
                futuro.set_exception(erro)

        threading.Thread(target=alvo, name="kubeautopsy-ollama", daemon=True).start()
        return await asyncio.wrap_future(futuro)

    @property
    def modelo(self) -> str:
        return self._modelo_resolvido or self._cfg.modelo

    @property
    def disponivel(self) -> bool:
        return self._modelo_resolvido is not None

    # -- ciclo de vida ------------------------------------------------------

    async def verificar(self) -> str:
        """Confirma que o daemon responde e que o modelo existe. Falha cedo e claro."""
        status, corpo = await self._em_thread_daemon(self._get_bloqueante, "/api/tags", 10.0)
        if status != 200:
            raise ErroOllama("Ollama respondeu HTTP {} em /api/tags".format(status))

        disponiveis = [
            m.get("name") or m.get("model", "")
            for m in (corpo or {}).get("models", [])
            if isinstance(m, dict)
        ]
        self._modelo_resolvido = self._resolver_modelo(self._cfg.modelo, disponiveis)
        if self._modelo_resolvido is None:
            raise ModeloIndisponivel(
                "modelo '{}' não está no host. Disponíveis: {}. Baixe com: ollama pull {}".format(
                    self._cfg.modelo, ", ".join(disponiveis) or "(nenhum)", self._cfg.modelo
                )
            )
        return "Ollama em {} · modelo '{}'".format(self._cfg.host, self._modelo_resolvido)

    async def aquecer(self) -> None:
        """Carrega o modelo na memória antes do primeiro óbito.

        Sem isto, a primeira autópsia paga o load do modelo (dezenas de segundos
        em modelos grandes) exatamente no pior momento: durante um incidente.
        """
        try:
            await self._em_thread_daemon(
                self._post_bloqueante,
                "/api/generate",
                {"model": self.modelo, "keep_alive": self._cfg.keep_alive},
                self._cfg.timeout_segundos,
            )
            LOG.debug("modelo '%s' pré-carregado na memória", self.modelo)
        except Exception as erro:  # noqa: BLE001 - preload é otimização, não requisito
            LOG.debug("preload do modelo falhou (seguindo mesmo assim): %s", erro)

    async def fechar(self) -> None:
        await self._em_thread_daemon(self._sessao.close)

    # -- inferência ---------------------------------------------------------

    async def gerar(self, sistema: str, prompt: str) -> tuple[str, dict[str, Any]]:
        """Executa a inferência com retry e devolve (texto, métricas)."""
        ultimo_erro: Optional[Exception] = None
        backoff = Backoff(1.0, 8.0)

        for tentativa in range(1, self._cfg.tentativas + 1):
            try:
                return await self._em_thread_daemon(self._gerar_bloqueante, sistema, prompt)
            except ModeloIndisponivel:
                raise  # erro permanente: repetir só desperdiça tempo do incidente
            except Exception as erro:  # noqa: BLE001
                ultimo_erro = erro
                if tentativa >= self._cfg.tentativas:
                    break
                espera = backoff.proximo()
                LOG.warning(
                    "tentativa %d/%d ao Ollama falhou (%s) — repetindo em %.1fs",
                    tentativa, self._cfg.tentativas, erro, espera,
                )
                await asyncio.sleep(espera)

        raise ErroOllama("inferência falhou após {} tentativa(s): {}".format(self._cfg.tentativas, ultimo_erro))

    def _gerar_bloqueante(self, sistema: str, prompt: str) -> tuple[str, dict[str, Any]]:
        """Roda em thread. Este é o POST real para http://<host>/api/generate."""
        payload: dict[str, Any] = {
            "model": self.modelo,
            "system": sistema,
            "prompt": prompt,
            "stream": False,
            "format": ESQUEMA_LAUDO if self._suporta_esquema else "json",
            "keep_alive": self._cfg.keep_alive,
            "options": {
                "temperature": self._cfg.temperatura,
                "num_ctx": self._cfg.num_ctx,
                "num_predict": self._cfg.max_tokens,
            },
        }

        status, corpo = self._post_bloqueante("/api/generate", payload, self._cfg.timeout_segundos)

        if status == 400 and self._suporta_esquema and "format" in str(corpo).lower():
            # Ollama anterior à 0.5 não entende JSON Schema: degrada para modo json.
            LOG.info("host não suporta JSON Schema em 'format' — usando modo json simples")
            self._suporta_esquema = False
            return self._gerar_bloqueante(sistema, prompt)

        if status == 404:
            raise ModeloIndisponivel(
                "modelo '{}' não encontrado no host — rode: ollama pull {}".format(self.modelo, self.modelo)
            )
        if status != 200:
            raise ErroOllama("HTTP {} do Ollama: {}".format(status, self._mensagem_de_erro(corpo)))

        resposta = (corpo or {}).get("response", "")
        if not resposta.strip():
            raise ErroOllama("o modelo devolveu uma resposta vazia")

        return resposta, self._extrair_metricas(corpo)

    # -- transporte (bloqueante, sempre chamado de dentro de uma thread) -----

    def _post_bloqueante(self, caminho: str, payload: dict[str, Any], timeout: float) -> tuple[int, Any]:
        try:
            resposta = self._sessao.post(self._url(caminho), json=payload, timeout=(5.0, timeout))
        except requests.exceptions.ConnectionError as erro:
            raise ErroOllama(
                "Ollama inacessível em {} — o daemon está rodando? (ollama serve)".format(self._cfg.host)
            ) from erro
        except requests.exceptions.Timeout as erro:
            raise ErroOllama("Ollama excedeu {:.0f}s sem responder".format(timeout)) from erro
        except requests.exceptions.RequestException as erro:
            raise ErroOllama("falha de transporte com o Ollama: {}".format(erro)) from erro
        return resposta.status_code, self._corpo_json(resposta)

    def _get_bloqueante(self, caminho: str, timeout: float) -> tuple[int, Any]:
        try:
            resposta = self._sessao.get(self._url(caminho), timeout=(5.0, timeout))
        except requests.exceptions.ConnectionError as erro:
            raise ErroOllama(
                "Ollama inacessível em {} — o daemon está rodando? (ollama serve)".format(self._cfg.host)
            ) from erro
        except requests.exceptions.RequestException as erro:
            raise ErroOllama("falha de transporte com o Ollama: {}".format(erro)) from erro
        return resposta.status_code, self._corpo_json(resposta)

    # -- utilidades ---------------------------------------------------------

    def _url(self, caminho: str) -> str:
        return "{}{}".format(self._cfg.host.rstrip("/"), caminho)

    def avisar_indisponibilidade_uma_vez(self, erro: Exception) -> None:
        """Evita poluir o terminal repetindo o mesmo erro a cada autópsia."""
        if not self._alerta_indisponivel_emitido:
            LOG.error("%s Cérebro indisponível: %s", Paleta.aplica("✖", Cor.VERMELHO_VIVO), erro)
            LOG.error("as próximas autópsias sairão em modo heurístico até o Ollama voltar")
            self._alerta_indisponivel_emitido = True
        else:
            LOG.debug("Cérebro segue indisponível: %s", erro)

    def registrar_recuperacao(self) -> None:
        if self._alerta_indisponivel_emitido:
            LOG.info("%s Cérebro voltou a responder", Paleta.aplica("✔", Cor.VERDE_VIVO))
            self._alerta_indisponivel_emitido = False

    @staticmethod
    def _corpo_json(resposta: "requests.Response") -> Any:
        try:
            return resposta.json()
        except ValueError:
            return {"error": resposta.text[:400]}

    @staticmethod
    def _resolver_modelo(pedido: str, disponiveis: list[str]) -> Optional[str]:
        if not disponiveis:
            return None
        if pedido in disponiveis:
            return pedido
        # 'llama3' deve casar com 'llama3:latest' — a tag é opcional para o usuário.
        base_pedida = pedido.split(":", 1)[0]
        candidatos = [m for m in disponiveis if m.split(":", 1)[0] == base_pedida]
        return candidatos[0] if candidatos else None

    @staticmethod
    def _mensagem_de_erro(corpo: Any) -> str:
        if isinstance(corpo, dict):
            return str(corpo.get("error") or corpo)[:300]
        return str(corpo)[:300]

    @staticmethod
    def _extrair_metricas(corpo: dict[str, Any]) -> dict[str, Any]:
        tokens = int(corpo.get("eval_count") or 0)
        duracao_ns = int(corpo.get("eval_duration") or 0)
        return {
            "tokens_gerados": tokens,
            "tokens_prompt": int(corpo.get("prompt_eval_count") or 0),
            "tokens_por_segundo": (tokens / (duracao_ns / 1e9)) if duracao_ns > 0 else 0.0,
            "carga_ms": int((corpo.get("load_duration") or 0) / 1e6),
        }


class ConstrutorDePrompt:
    """Monta o material forense que vai ao modelo.

    O prompt do usuário carrega três blocos: a ficha estruturada do óbito, o
    domínio de negócio que aquele microsserviço sustenta (para o eixo 2 do
    laudo) e os logs brutos delimitados por marcadores — delimitador explícito
    reduz a chance de o modelo confundir log com instrução.
    """

    @classmethod
    def montar(cls, pod_name: str, error_logs: str, incidente: Optional[Incidente]) -> str:
        dominio = inferir_dominio_de_negocio(incidente.pod if incidente else pod_name)
        return (
            "ÓBITO\n{ficha}\nNEGÓCIO: {dominio}\n\nLOGS (da encarnação morta):\n"
            "<<<\n{logs}\n>>>\n\nProduza o laudo JSON de {pod}."
        ).format(
            ficha=cls._ficha_compacta(pod_name, incidente),
            dominio=dominio,
            logs=error_logs or "<vazio>",
            pod=pod_name,
        )

    @staticmethod
    def _ficha_compacta(pod_name: str, incidente: Optional[Incidente]) -> str:
        """Ficha em ``chave: valor``, omitindo campos vazios.

        JSON indentado custa cerca do dobro de tokens para a mesma informação —
        e em inferência por CPU cada token do prefill é tempo de parede direto.
        """
        if incidente is None:
            return "pod: {}".format(pod_name)
        campos = [
            ("pod", incidente.referencia),
            ("motivo", incidente.motivo),
            ("exit_code", incidente.exit_code),
            ("sinal", incidente.sinal),
            ("reinicios", incidente.reinicios),
            ("limite_memoria", incidente.limite_memoria),
            ("limite_cpu", incidente.limite_cpu),
            ("imagem", incidente.imagem),
            ("kubelet", (incidente.mensagem or "").strip().splitlines()[0][:120] if incidente.mensagem else None),
        ]
        return "\n".join("{}: {}".format(c, v) for c, v in campos if v not in (None, "", 0))


def _extrair_json(texto: str) -> dict[str, Any]:
    """Recupera o objeto JSON de uma resposta que pode vir suja.

    Modelos pequenos ignoram instrução de formato de vez em quando: cercam o JSON
    em markdown, prefixam com "Aqui está o laudo:" ou emendam comentários no fim.
    A varredura balanceada abaixo extrai o primeiro objeto completo mesmo assim.
    """
    bruto = texto.strip()
    if bruto.startswith("```"):
        bruto = re.sub(r"^```[a-zA-Z]*\s*", "", bruto)
        bruto = re.sub(r"\s*```$", "", bruto).strip()

    try:
        dados = json.loads(bruto)
        if isinstance(dados, dict):
            return dados
    except json.JSONDecodeError:
        pass

    inicio = bruto.find("{")
    while inicio != -1:
        profundidade = 0
        em_string = False
        escapado = False
        for pos in range(inicio, len(bruto)):
            caractere = bruto[pos]
            if em_string:
                if escapado:
                    escapado = False
                elif caractere == "\\":
                    escapado = True
                elif caractere == '"':
                    em_string = False
                continue
            if caractere == '"':
                em_string = True
            elif caractere == "{":
                profundidade += 1
            elif caractere == "}":
                profundidade -= 1
                if profundidade == 0:
                    try:
                        candidato = json.loads(bruto[inicio : pos + 1])
                    except json.JSONDecodeError:
                        break
                    if isinstance(candidato, dict):
                        return candidato
                    break
        inicio = bruto.find("{", inicio + 1)

    raise ErroOllama("a resposta do modelo não contém JSON válido: {}".format(bruto[:200]))


def _texto(valor: Any, padrao: str = "", limite: int = 1600) -> str:
    if valor is None:
        return padrao
    if isinstance(valor, (list, tuple)):
        valor = " ".join(str(item) for item in valor)
    if isinstance(valor, dict):
        valor = " ".join(str(item) for item in valor.values())
    texto = str(valor).strip()
    return (texto[:limite] + "…") if len(texto) > limite else (texto or padrao)


def _lista_de_evidencias(valor: Any) -> list[str]:
    if valor is None:
        return []
    if isinstance(valor, str):
        itens: list[str] = list(valor.splitlines())
    elif isinstance(valor, (list, tuple)):
        itens = []
        for item in valor:
            if isinstance(item, dict):
                # Alguns modelos devolvem [{"linha": "..."}] em vez de strings.
                itens.append(" ".join(str(v) for v in item.values()))
            else:
                itens.append(str(item))
    else:
        itens = [str(valor)]
    limpos = [item.strip()[:250] for item in itens if item and item.strip()]
    return limpos[:6]


def _confianca(valor: Any) -> float:
    try:
        numero = float(valor)
    except (TypeError, ValueError):
        return 0.5
    if numero > 1.0:  # o modelo respondeu em porcentagem
        numero /= 100.0
    return max(0.0, min(1.0, numero))


def _coagir_laudo(dados: dict[str, Any], modelo: str, latencia_ms: int, metricas: dict[str, Any]) -> Laudo:
    """Converte o JSON do modelo em :class:`Laudo`, tolerando variação de campo."""
    return Laudo(
        diagnostico_tecnico=_texto(
            dados.get("diagnostico_tecnico") or dados.get("causa_raiz"),
            "diagnóstico não determinado pelo modelo",
        ),
        impacto_negocio=_texto(
            dados.get("impacto_negocio") or dados.get("impacto"),
            "impacto de negócio não avaliado",
        ),
        licao_pedagogica=_texto(
            dados.get("licao_pedagogica") or dados.get("licao_arquitetural") or dados.get("licao"),
            "—",
        ),
        evidencias=_lista_de_evidencias(dados.get("evidencias")) or ["<modelo não citou evidências>"],
        confianca=_confianca(dados.get("confianca")),
        modelo=modelo,
        latencia_ms=latencia_ms,
        origem="llm",
        tokens_gerados=int(metricas.get("tokens_gerados") or 0),
        tokens_por_segundo=float(metricas.get("tokens_por_segundo") or 0.0),
    )


def _guardrail_de_evidencia(pod_name: str, error_logs: str, incidente: Optional[Incidente]) -> Optional[Laudo]:
    """Barreira anti-alucinação compartilhada por TODOS os cérebros (local e remoto).

    Com material forense insuficiente, o LLM não tem de onde tirar um
    diagnóstico — mas tira mesmo assim, e com convicção. (Caso real: 118 bytes
    de "unable to retrieve container logs" renderam um laudo inventado com 87%
    de confiança.) Evidência fraca => heurística direta, confiança limitada.
    """
    evidencia_util = error_logs.strip()
    if len(evidencia_util) >= EVIDENCIA_MINIMA_BYTES and not PADRAO_EVIDENCIA_INDISPONIVEL.search(evidencia_util):
        return None
    laudo = _laudo_heuristico(
        pod_name,
        error_logs,
        incidente,
        motivo_da_degradacao=(
            "evidência insuficiente ({} bytes úteis) — LLM não consultado para evitar alucinação".format(
                len(evidencia_util)
            )
        ),
    )
    laudo.confianca = min(laudo.confianca, 0.3)
    return laudo


async def analisar_com_ollama(
    pod_name: str,
    error_logs: str,
    *,
    incidente: Optional[Incidente] = None,
    cliente: Optional[ClienteOllama] = None,
    usar_fallback: bool = True,
) -> Laudo:
    """Envia o material forense ao Ollama local e devolve o laudo de autópsia.

    Faz um ``POST http://localhost:11434/api/generate`` com ``stream=False``,
    ``system`` carregando o prompt do KubeAutopsy e ``format`` amarrado ao
    :data:`ESQUEMA_LAUDO`. A resposta é decodificada nos três eixos do laudo.

    Args:
        pod_name: identificador do Pod (``namespace/pod[container]``).
        error_logs: logs já truncados e com segredos mascarados.
        incidente: contexto estruturado (motivo, exit code, limites de memória).
        cliente: cliente compartilhado do Espião. Quando ausente, um cliente
            efêmero é criado a partir dos defaults — útil para uso avulso da
            função em um REPL ou teste.
        usar_fallback: se o Ollama falhar, produz o laudo heurístico local em
            vez de propagar o erro. Uma autópsia rasa vale mais que nenhuma.

    Returns:
        Um :class:`Laudo` com diagnóstico técnico, impacto no negócio e lição.

    Raises:
        ErroOllama: quando a inferência falha e ``usar_fallback`` é ``False``.
    """
    proprio = cliente is None
    if cliente is None:
        cliente = ClienteOllama(ConfiguracaoOllama())

    barrado = _guardrail_de_evidencia(pod_name, error_logs, incidente)
    if barrado is not None:
        if proprio:
            await cliente.fechar()
        return barrado

    inicio = time.perf_counter()
    try:
        if not cliente.disponivel:
            await cliente.verificar()

        resposta, metricas = await cliente.gerar(
            PROMPT_SISTEMA, ConstrutorDePrompt.montar(pod_name, error_logs, incidente)
        )
        laudo = _coagir_laudo(
            _extrair_json(resposta),
            cliente.modelo,
            int((time.perf_counter() - inicio) * 1000),
            metricas,
        )
        cliente.registrar_recuperacao()
        return laudo
    except Exception as erro:  # noqa: BLE001 - decidimos aqui entre degradar ou propagar
        if not usar_fallback:
            raise
        cliente.avisar_indisponibilidade_uma_vez(erro)
        return _laudo_heuristico(pod_name, error_logs, incidente, motivo_da_degradacao=str(erro))
    finally:
        if proprio:
            await cliente.fechar()


# ---------------------------------------------------------------------------
# Cérebro remoto: Anthropic ou endpoint OpenAI-compatível
# ---------------------------------------------------------------------------


async def analisar_com_api(
    pod_name: str,
    error_logs: str,
    *,
    incidente: Optional[Incidente],
    cfg: ConfiguracaoAPI,
    usar_fallback: bool = True,
) -> Laudo:
    """Autópsia via API remota — laudo em segundos, em qualquer máquina.

    Mesmo contrato do cérebro local: mesmo prompt, mesmo guardrail de evidência,
    mesmo fallback heurístico. A diferença é onde a inferência acontece — e que
    os logs (já mascarados pelo :class:`Redator`) saem da máquina.
    """
    barrado = _guardrail_de_evidencia(pod_name, error_logs, incidente)
    if barrado is not None:
        return barrado

    inicio = time.perf_counter()
    try:
        provedor, modelo, base_url, chave = cfg.resolver()
        prompt = ConstrutorDePrompt.montar(pod_name, error_logs, incidente)
        loop = asyncio.get_running_loop()
        if provedor == "anthropic":
            texto, tokens = await loop.run_in_executor(
                None, _chamar_anthropic, base_url, chave, modelo, prompt, cfg
            )
        else:
            texto, tokens = await loop.run_in_executor(
                None, _chamar_openai, base_url, chave, modelo, prompt, cfg
            )
        latencia_ms = int((time.perf_counter() - inicio) * 1000)
        metricas = {
            "tokens_gerados": tokens,
            "tokens_por_segundo": (tokens / (latencia_ms / 1000.0)) if latencia_ms else 0.0,
        }
        return _coagir_laudo(_extrair_json(texto), "{} ({})".format(modelo, provedor), latencia_ms, metricas)
    except Exception as erro:  # noqa: BLE001 - decidimos aqui entre degradar ou propagar
        if not usar_fallback:
            raise
        LOG.error("cérebro remoto falhou: %s — degradando para heurística", erro)
        return _laudo_heuristico(pod_name, error_logs, incidente, motivo_da_degradacao=str(erro))


def _chamar_anthropic(
    base_url: str, chave: str, modelo: str, prompt: str, cfg: ConfiguracaoAPI
) -> tuple[str, int]:
    resposta = requests.post(
        base_url + "/v1/messages",
        headers={
            "x-api-key": chave,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        },
        json={
            "model": modelo,
            "max_tokens": cfg.max_tokens,
            "temperature": cfg.temperatura,
            "system": PROMPT_SISTEMA,
            "messages": [{"role": "user", "content": prompt}],
        },
        timeout=(5.0, cfg.timeout_segundos),
    )
    if resposta.status_code != 200:
        raise RuntimeError("Anthropic HTTP {}: {}".format(resposta.status_code, resposta.text[:300]))
    corpo = resposta.json()
    texto = "".join(bloco.get("text", "") for bloco in corpo.get("content", []) if bloco.get("type") == "text")
    tokens = int(corpo.get("usage", {}).get("output_tokens") or 0)
    return texto, tokens


def _chamar_openai(
    base_url: str, chave: str, modelo: str, prompt: str, cfg: ConfiguracaoAPI
) -> tuple[str, int]:
    payload: dict[str, Any] = {
        "model": modelo,
        "temperature": cfg.temperatura,
        "max_tokens": cfg.max_tokens,
        "messages": [
            {"role": "system", "content": PROMPT_SISTEMA},
            {"role": "user", "content": prompt},
        ],
        "response_format": {"type": "json_object"},
    }
    url = base_url + "/v1/chat/completions"
    cabecalhos = {"Authorization": "Bearer " + chave, "Content-Type": "application/json"}
    resposta = requests.post(url, headers=cabecalhos, json=payload, timeout=(5.0, cfg.timeout_segundos))
    if resposta.status_code == 400 and "response_format" in resposta.text:
        # Provedores compatíveis mais antigos não aceitam response_format: degrada.
        payload.pop("response_format", None)
        resposta = requests.post(url, headers=cabecalhos, json=payload, timeout=(5.0, cfg.timeout_segundos))
    if resposta.status_code != 200:
        raise RuntimeError("API OpenAI-compatível HTTP {}: {}".format(resposta.status_code, resposta.text[:300]))
    corpo = resposta.json()
    texto = (corpo.get("choices") or [{}])[0].get("message", {}).get("content", "") or ""
    tokens = int(corpo.get("usage", {}).get("completion_tokens") or 0)
    return texto, tokens


# ---------------------------------------------------------------------------
# Plano B: laudo heurístico local (quando o Cérebro está fora do ar)
# ---------------------------------------------------------------------------


#: Abaixo disto, não há material forense para inferência responsável.
EVIDENCIA_MINIMA_BYTES = 400

#: Caligrafia de exceção .NET: "Namespace.TipoException: mensagem".
PADRAO_EXCECAO_DOTNET = re.compile(r"([A-Za-z_][\w.]*?(\w+Exception))\s*:\s*([^\r\n]{1,180})")

#: Dicionário de Causas Mortis — assinatura de exceção → (mecanismo, lição).
#: É aqui que o laudo deixa de ser "morte natural, próximo" e vira aula:
#: cada padrão conhecido explica o ÓRGÃO que falhou e o princípio que evitaria.
DICIONARIO_CAUSAS: tuple[tuple[str, str, str], ...] = (
    ("BrokerUnreachable", 
     "o event bus (RabbitMQ) estava inalcançável no instante do boot — o serviço assina eventos na subida e, "
     "sem broker, o retry do Polly esgota e o processo aborta antes de servir a primeira requisição",
     "Dependência de mensageria no boot é acoplamento à ordem de subida. Assine eventos de forma tardia ou "
     "tolere a ausência do broker com circuit breaker: o serviço deve nascer degradado, não morto."),
    ("RedisConnection",
     "a conexão com o Redis falhou — host errado, porta fechada ou o serviço de cache ainda não estava pronto "
     "quando o cliente forçou a conexão",
     "Cache é dependência de disponibilidade, não de existência: trate o Redis ausente como cache frio "
     "(miss em tudo) em vez de pré-condição de boot."),
    ("ArgumentNull",
     "um parâmetro obrigatório chegou nulo no construtor — quase sempre uma variável de ambiente/configuração "
     "ausente que o código exige sem valor padrão",
     "Configuração obrigatória deve falhar com o NOME do que falta ('SubscriptionClientName ausente'), não com "
     "ArgumentNullException genérica. Valide o contrato de config na esteira, antes do cluster."),
    ("OptionsValidation",
     "a validação de opções tipadas rejeitou a configuração fornecida no boot",
     "Options pattern com validação é o contrato de config funcionando: leia a mensagem, corrija o valor, "
     "e mova essa validação para o CI para que nunca chegue ao cluster."),
    ("DependencyResolution",
     "o container de injeção de dependências (Autofac) não conseguiu construir o grafo de componentes — a causa "
     "verdadeira é a exceção MAIS INTERNA da cadeia, que este laudo destaca nas evidências",
     "DependencyResolutionException é embrulho, nunca causa: leia sempre a inner exception mais profunda. "
     "Grafo de DI que só quebra em runtime pede um teste de resolução do container no CI."),
    ("SocketException",
     "uma conexão de rede foi recusada ou não resolveu — hostname inexistente no DNS do cluster ou porta sem "
     "listener do outro lado",
     "Em Kubernetes, nome de serviço é contrato de DNS: confira se o Service existe no namespace e se o nome "
     "no config bate exatamente com ele."),
    ("SqlException",
     "o banco SQL recusou ou não respondeu — indisponível, credencial inválida ou schema ausente",
     "Banco fora do ar no boot pede retry com backoff e migração idempotente; boot que exige banco perfeito "
     "transforma toda manutenção do banco em outage do serviço."),
)


def extrair_assinatura_da_morte(logs: str) -> Optional[tuple[str, str]]:
    """Encontra a exceção RAIZ num dump .NET: (tipo, mensagem).

    Em cadeias ``Outer ---> Inner ---> Raiz``, a verdade está na mais interna —
    a última da cadeia. Sem cadeia, a primeira ocorrência é a raiz.
    """
    achados = PADRAO_EXCECAO_DOTNET.findall(logs)
    if not achados:
        return None
    tipo_completo, _, mensagem = achados[-1] if "--->" in logs else achados[0]
    return tipo_completo, mensagem.strip()


def _consultar_dicionario(tipo_excecao: str) -> Optional[tuple[str, str]]:
    for assinatura, mecanismo, licao in DICIONARIO_CAUSAS:
        if assinatura.lower() in tipo_excecao.lower():
            return mecanismo, licao
    return None


#: O kubelet às vezes devolve um erro no lugar dos logs (contêiner recém-morto,
#: rotação de log, containerd em GC). Isso é ausência de evidência, não evidência.
PADRAO_EVIDENCIA_INDISPONIVEL = re.compile(
    r"(?i)unable to retrieve container logs|previous terminated container.*not found|"
    r"container .* is (?:waiting|terminated)"
)

PADRAO_LINHA_SUSPEITA = re.compile(
    r"(?i)(\btraceback\b|exception|panic:|\bfatal\b|\berror\b|segmentation fault|"
    r"\bkilled\b|out\s?of\s?memory|\boom\w*|connection refused|\btimeout\b|"
    r"no such file|permission denied|address already in use|cannot connect|"
    r"\bfailed\b|\brefused\b|\bcaused by\b)"
)


def _laudo_heuristico(
    pod_name: str,
    error_logs: str,
    incidente: Optional[Incidente],
    motivo_da_degradacao: str = "",
) -> Laudo:
    """Autópsia por catálogo, usada quando o Ollama não responde.

    Não substitui o LLM — não lê o stack trace nem correlaciona sintomas — mas
    entrega o essencial (semântica do motivo, impacto provável e lição) sem
    depender de nada externo. Durante um incidente, degradação graciosa vale
    mais que silêncio.
    """
    motivo = incidente.motivo if incidente else "Desconhecido"
    dominio = inferir_dominio_de_negocio(incidente.pod if incidente else pod_name)
    evidencias = [linha.strip() for linha in error_logs.splitlines() if PADRAO_LINHA_SUSPEITA.search(linha)][-5:]
    if not evidencias:
        evidencias = [linha.strip() for linha in error_logs.splitlines()[-3:] if linha.strip()]
    # Sem repetição forense: 5x "End of inner exception" é uma evidência, não cinco.
    vistas: set[str] = set()
    evidencias = [
        e for e in evidencias
        if (chave_ev := re.sub(r"^\S+Z\s+", "", e)) not in vistas and not vistas.add(chave_ev)
    ]

    # Autópsia didática: se a vítima deixou uma assinatura de exceção .NET,
    # a causa mortis vira nome, mecanismo e lição — não "morte natural, próximo".
    assinatura = extrair_assinatura_da_morte(error_logs)
    verbete = _consultar_dicionario(assinatura[0]) if assinatura else None
    if assinatura:
        evidencias.insert(0, "CAUSA RAIZ (exceção mais interna): {}: {}".format(*assinatura))
        evidencias = evidencias[:6]

    catalogo: dict[str, tuple[str, str, float]] = {
        "OOMKilled": (
            "O kernel abateu o processo (SIGKILL/137) por ultrapassar o limite de memória do cgroup"
            + (" ({})".format(incidente.limite_memoria) if incidente and incidente.limite_memoria else "")
            + ". Não é indisponibilidade do nó: é a aplicação pedindo mais RAM do que o contrato declarado.",
            "Limite de memória é um contrato, não uma sugestão. Meça o working set real sob carga "
            "(RSS no p99, não na média), defina requests próximos do uso típico e limits com folga para "
            "picos de GC. O heap gerenciado (.NET/JVM/Node) deve ser configurado ABAIXO do limit do "
            "contêiner — o runtime não enxerga o cgroup sozinho e continuará alocando até o kernel intervir.",
            0.6,
        ),
        "CrashLoopBackOff": (
            "O processo principal encerra logo após o start (exit code {}), e o kubelet aplica backoff "
            "exponencial nas reinicializações. A causa está no bootstrap da aplicação, não no orquestrador.".format(
                incidente.exit_code if incidente and incidente.exit_code is not None else "?"
            ),
            "CrashLoopBackOff é sintoma, nunca diagnóstico. Uma aplicação que morre no boot por dependência "
            "indisponível está acoplada demais à ordem de inicialização: adote retry com backoff no cliente, "
            "separe readinessProbe de livenessProbe e falhe rápido apenas para erro de configuração — "
            "nunca para indisponibilidade transitória de uma dependência.",
            0.5,
        ),
        "ImagePullBackOff": (
            "O kubelet não conseguiu obter a imagem: tag inexistente, registry inacessível ou "
            "imagePullSecret ausente/incorreto no namespace.",
            "Tag mutável (`:latest`) é dívida operacional: o mesmo manifesto passa a significar coisas "
            "diferentes ao longo do tempo e torna o rollback impossível. Fixe digests imutáveis "
            "(`image@sha256:...`) e trate o acesso ao registry como dependência de primeira classe no seu SLO.",
            0.55,
        ),
        "CreateContainerConfigError": (
            "O contêiner nem chegou a iniciar: um ConfigMap ou Secret referenciado no spec não existe "
            "no namespace ou não contém a chave esperada.",
            "Configuração ausente deve falhar na esteira de deploy, não no cluster. Valide a existência de "
            "todo ConfigMap/Secret referenciado em CI e versione a configuração junto com o manifesto.",
            0.6,
        ),
    }

    diagnostico, licao, confianca = catalogo.get(
        motivo,
        (
            "Encerramento anômalo do contêiner (motivo: {}). As evidências abaixo apontam o ponto de falha.".format(motivo),
            "Todo encerramento não-zero precisa de sinal observável: emita logs estruturados no shutdown, "
            "propague o exit code com significado e exponha uma métrica de causa de saída.",
            0.35,
        ),
    )

    # A assinatura da morte vence o verbete genérico: quando sabemos QUAL
    # exceção matou, o laudo diz o órgão, o mecanismo e a lição específica.
    if assinatura and motivo not in ("OOMKilled",):
        tipo_exc, msg_exc = assinatura
        if verbete:
            mecanismo, licao_especifica = verbete
            diagnostico = "O processo abortou no boot com {} ('{}'): {}.".format(tipo_exc, msg_exc, mecanismo)
            licao = licao_especifica
            confianca = 0.75
        else:
            diagnostico = (
                "O processo abortou com {} ('{}') — exceção fora do dicionário de causas conhecidas; "
                "a pilha nas evidências localiza o componente.".format(tipo_exc, msg_exc)
            )
            confianca = max(confianca, 0.5)

    impacto = (
        "{} Enquanto este contêiner permanecer morto, a jornada correspondente do cliente fica "
        "degradada ou indisponível; se houver réplicas saudáveis o efeito é perda de capacidade, "
        "caso contrário é indisponibilidade total dessa função."
    ).format(dominio)

    if motivo_da_degradacao:
        diagnostico = "{}\n\n[laudo heurístico: o LLM não pôde ser consultado — {}]".format(
            diagnostico, motivo_da_degradacao[:160]
        )

    return Laudo(
        diagnostico_tecnico=diagnostico,
        impacto_negocio=impacto,
        licao_pedagogica=licao,
        evidencias=evidencias or ["<sem linhas suspeitas identificadas>"],
        confianca=confianca,
        modelo="heurístico local (sem LLM)",
        latencia_ms=0,
        origem="fallback",
    )


# ---------------------------------------------------------------------------
# Renderização do laudo
# ---------------------------------------------------------------------------


class ApresentadorDeLaudo:
    """Imprime o laudo no terminal com hierarquia visual legível."""

    LARGURA = 78

    @classmethod
    def imprimir(cls, incidente: Incidente, laudo: Laudo) -> None:
        linhas: list[str] = []
        adicionar = linhas.append

        cor_borda = Cor.VERMELHO_VIVO if incidente.gravidade == "CRITICA" else Cor.AMARELO_VIVO

        adicionar("")
        adicionar(Paleta.aplica("┏" + "━" * cls.LARGURA + "┓", cor_borda))
        adicionar(
            Paleta.aplica("┃ ", cor_borda)
            + Paleta.aplica("LAUDO DE AUTÓPSIA", Cor.NEGRITO, Cor.BRANCO)
            + Paleta.aplica("  ·  ", Cor.CINZA)
            + Paleta.aplica(incidente.referencia, Cor.CIANO_VIVO)
        )
        adicionar(Paleta.aplica("┗" + "━" * cls.LARGURA + "┛", cor_borda))

        adicionar(cls._campo("Motivo", "{} · {}".format(incidente.motivo, incidente.descricao)))
        if incidente.exit_code is not None:
            detalhe = "{}{}".format(
                incidente.exit_code,
                " (SIGKILL — OOM)" if incidente.exit_code == 137 else " (SIGTERM)" if incidente.exit_code == 143 else "",
            )
            adicionar(cls._campo("Exit code", detalhe))
        adicionar(cls._campo("Reinícios", str(incidente.reinicios)))
        if incidente.imagem:
            adicionar(cls._campo("Imagem", incidente.imagem))
        if incidente.limite_memoria or incidente.limite_cpu:
            adicionar(
                cls._campo(
                    "Limites",
                    "mem={} cpu={}".format(incidente.limite_memoria or "-", incidente.limite_cpu or "-"),
                )
            )
        if incidente.mensagem:
            adicionar(cls._campo("Kubelet", incidente.mensagem.strip().splitlines()[0][:200]))

        adicionar("")
        adicionar(cls._secao("1 · DIAGNÓSTICO TÉCNICO (CAUSA RAIZ)", Cor.VERMELHO_VIVO))
        adicionar(cls._paragrafo(laudo.diagnostico_tecnico))

        adicionar("")
        adicionar(cls._secao("2 · IMPACTO NA REGRA DE NEGÓCIO", Cor.AMARELO_VIVO))
        adicionar(cls._paragrafo(laudo.impacto_negocio))

        adicionar("")
        adicionar(cls._secao("3 · LIÇÃO PEDAGÓGICA", Cor.VERDE_VIVO))
        adicionar(cls._paragrafo(laudo.licao_pedagogica))

        if laudo.prognostico:
            adicionar("")
            adicionar(cls._secao("PROGNÓSTICO (o morto fala pela próxima encarnação)", Cor.MAGENTA_VIVO))
            adicionar(cls._paragrafo(laudo.prognostico))

        adicionar("")
        adicionar(cls._secao("EVIDÊNCIAS COLETADAS", Cor.CIANO_VIVO))
        for evidencia in laudo.evidencias:
            adicionar("    " + Paleta.aplica("› ", Cor.CINZA) + Paleta.aplica(evidencia[:200], Cor.FRACO, Cor.BRANCO))

        adicionar("")
        adicionar(Paleta.aplica("  " + cls._rodape(laudo), Cor.CINZA))
        adicionar(Paleta.aplica("─" * (cls.LARGURA + 2), Cor.CINZA))
        adicionar("")

        print("\n".join(linhas))

    @classmethod
    def _rodape(cls, laudo: Laudo) -> str:
        origem = "LLM" if laudo.veio_do_llm else "FALLBACK HEURÍSTICO"
        partes = [
            "{}: {}".format(origem.lower(), laudo.modelo),
            "confiança: {:.0%}".format(laudo.confianca),
        ]
        if laudo.latencia_ms:
            partes.append(
                "inferência: {}".format(
                    "{}ms".format(laudo.latencia_ms)
                    if laudo.latencia_ms < 1000
                    else "{:.1f}s".format(laudo.latencia_ms / 1000)
                )
            )
        if laudo.tokens_gerados:
            partes.append("{} tokens @ {:.1f} tok/s".format(laudo.tokens_gerados, laudo.tokens_por_segundo))
        return " · ".join(partes)

    @classmethod
    def _campo(cls, rotulo: str, valor: str) -> str:
        return "  {} {}".format(
            Paleta.aplica("{:<11}".format(rotulo + ":"), Cor.CINZA),
            Paleta.aplica(valor, Cor.BRANCO),
        )

    @classmethod
    def _secao(cls, titulo: str, cor: str) -> str:
        return "  " + Paleta.aplica("▌ " + titulo, Cor.NEGRITO, cor)

    @classmethod
    def _paragrafo(cls, texto: str) -> str:
        embrulhado = textwrap.fill(texto, width=cls.LARGURA - 4, initial_indent="    ", subsequent_indent="    ")
        return Paleta.aplica(embrulhado, Cor.BRANCO)


# ---------------------------------------------------------------------------
# O Espião
# ---------------------------------------------------------------------------


class EspiaoDePods:
    """Orquestra o watch, a detecção, a coleta e o despacho para o Cérebro.

    Arquitetura interna (produtor/consumidor):

        [thread do watch] --fila asyncio--> [consumidor async] --semáforo--> [autópsias]

    O client oficial do Kubernetes é síncrono e bloqueante, então o stream roda
    em uma thread dedicada e alimenta uma ``asyncio.Queue`` via
    ``call_soon_threadsafe``. O loop de eventos fica livre para conduzir várias
    autópsias em paralelo enquanto o watch continua consumindo o stream.
    """

    def __init__(self, cfg: Configuracao, cliente: ClienteKubernetes) -> None:
        self._cfg = cfg
        self._cliente = cliente
        self._api = cliente.conectar()

        self._executor = ThreadPoolExecutor(
            max_workers=max(4, cfg.max_autopsias_concorrentes + 2),
            thread_name_prefix="kubeautopsy",
        )
        self._detector = DetectorDeFalhas(cfg)
        self._coletor = ColetorDeLogs(self._api, cfg, self._executor)
        self._registro = RegistroDeIncidentes(cfg.cooldown_segundos)
        # Segunda camada de dedupe: identidade do incidente SEM o contador de
        # restarts. Suprime laudos redundantes de um mesmo CrashLoop e conta as
        # recorrências para exibir "óbito recorrente ×N" em vez de N laudos.
        self._registro_agregado = RegistroDeIncidentes(cfg.cooldown_segundos)
        self._recorrencias: dict[str, int] = {}
        #: estado do caso por chave de agregação: "andamento" | "emitido" —
        #: a linha de recorrência precisa dizer a verdade sobre onde o laudo está.
        self._status_caso: dict[str, str] = {}
        # O arquivo de casos mora FORA do diretório de laudos: laudos são
        # artefatos de uma rodada; a memória atravessa rodadas e faxinas.
        caminho_casos = cfg.arquivo_casos or "arquivo-de-casos.json"
        self._casos = ArquivoDeCasos(caminho_casos)
        self._backoff = Backoff(cfg.backoff_inicial, cfg.backoff_maximo)
        self._ollama = ClienteOllama(cfg.ollama)

        self._fila: asyncio.Queue[Optional[Any]] = asyncio.Queue(maxsize=cfg.tamanho_fila)
        self._semaforo = asyncio.Semaphore(cfg.max_autopsias_concorrentes)
        self._parar = asyncio.Event()
        self._watch: Optional[watch.Watch] = None
        self._resource_version: Optional[str] = None
        self._tarefas: set[asyncio.Task[Any]] = set()
        self._loop: Optional[asyncio.AbstractEventLoop] = None

        self.metricas = {
            "eventos_recebidos": 0,
            "eventos_descartados": 0,
            "incidentes_detectados": 0,
            "incidentes_deduplicados": 0,
            "obitos_recorrentes": 0,
            "autopsias_concluidas": 0,
            "autopsias_com_erro": 0,
            "laudos_via_llm": 0,
            "laudos_via_fallback": 0,
            "tokens_gerados": 0,
            "reconexoes": 0,
        }

    # -- ciclo de vida ------------------------------------------------------

    async def executar(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._instalar_handlers_de_sinal()

        LOG.info(
            "%s conexão estabelecida via %s",
            Paleta.aplica("✔", Cor.VERDE_VIVO),
            Paleta.aplica(self._cliente.descricao_conexao, Cor.CIANO_VIVO),
        )
        await self._preparar_cerebro()
        LOG.info("%s vigília iniciada — aguardando óbitos (Ctrl+C para encerrar)", Paleta.aplica("👁", Cor.MAGENTA_VIVO))

        consumidor = asyncio.create_task(self._consumir(), name="consumidor")
        produtor = asyncio.create_task(self._observar(), name="produtor")

        try:
            await self._parar.wait()
        finally:
            LOG.info("%s encerrando vigília...", Paleta.aplica("⏻", Cor.AMARELO_VIVO))
            await self._desligar(produtor, consumidor)
            self._imprimir_metricas()

    async def _preparar_cerebro(self) -> None:
        """Valida o Ollama antes da vigília começar.

        Descobrir que o modelo não foi baixado no meio de um incidente é a pior
        hora possível. Verificamos agora e, se houver fallback habilitado,
        seguimos degradados em vez de abortar.
        """
        if self._cfg.ollama.modo == "heuristico":
            LOG.info(
                "%s Cérebro: %s",
                Paleta.aplica("🧠", Cor.MAGENTA_VIVO),
                Paleta.aplica("modo heurístico puro — laudos determinísticos, sem LLM", Cor.CIANO_VIVO),
            )
            return
        if self._cfg.ollama.modo == "api":
            # Descobrir que a chave falta no meio de um incidente é a pior hora.
            try:
                provedor, modelo, base_url, _ = self._cfg.api.resolver()
            except RuntimeError as erro:
                if not self._cfg.ollama.usar_fallback:
                    raise ErroOllama(str(erro))
                LOG.error("%s %s", Paleta.aplica("✖", Cor.VERMELHO_VIVO), erro)
                LOG.warning("seguindo com laudos heurísticos até a chave ser exportada")
                return
            LOG.info(
                "%s Cérebro remoto pronto: %s",
                Paleta.aplica("🧠", Cor.MAGENTA_VIVO),
                Paleta.aplica("{} · modelo '{}' @ {}".format(provedor, modelo, base_url), Cor.CIANO_VIVO),
            )
            LOG.warning(
                "logs dos pods (mascarados pelo Redator) serão enviados a %s — avalie a política de dados do cluster",
                provedor,
            )
            return
        try:
            descricao = await self._ollama.verificar()
            LOG.info("%s Cérebro pronto: %s", Paleta.aplica("🧠", Cor.MAGENTA_VIVO), Paleta.aplica(descricao, Cor.CIANO_VIVO))
            if self._cfg.ollama.preload:
                LOG.info("pré-carregando o modelo na memória (keep_alive=%s)", self._cfg.ollama.keep_alive)
                await self._ollama.aquecer()
        except ErroOllama as erro:
            if not self._cfg.ollama.usar_fallback:
                raise
            LOG.error("%s %s", Paleta.aplica("✖", Cor.VERMELHO_VIVO), erro)
            LOG.warning("seguindo com laudos heurísticos; o Cérebro será reconsultado a cada autópsia")

    def _instalar_handlers_de_sinal(self) -> None:
        assert self._loop is not None
        for sinal in (signal.SIGINT, signal.SIGTERM):
            try:
                self._loop.add_signal_handler(sinal, self._solicitar_parada)
            except (NotImplementedError, RuntimeError):  # pragma: no cover - Windows
                signal.signal(sinal, lambda *_: self._solicitar_parada())

    def _solicitar_parada(self) -> None:
        if not self._parar.is_set():
            self._parar.set()
        if self._watch is not None:
            self._watch.stop()

    async def _desligar(self, *tarefas: asyncio.Task[Any]) -> None:
        if self._watch is not None:
            self._watch.stop()

        try:  # sentinela para o consumidor sair do await sem travar se ele já morreu
            self._fila.put_nowait(None)
        except asyncio.QueueFull:
            LOG.debug("fila cheia no desligamento; o cancelamento resolve")

        for tarefa in tarefas:
            tarefa.cancel()
        await asyncio.gather(*tarefas, return_exceptions=True)

        if self._tarefas:
            limite = self._cfg.timeout_desligamento
            LOG.info("aguardando %d autópsia(s) em andamento (até %.0fs)", len(self._tarefas), limite)
            _, restantes = await asyncio.wait(list(self._tarefas), timeout=limite)
            if restantes:
                # Uma inferência lenta não pode segurar o processo: o kubelet
                # manda SIGKILL após o terminationGracePeriodSeconds.
                LOG.warning("%d autópsia(s) não concluíram em %.0fs — cancelando", len(restantes), limite)
                for tarefa in restantes:
                    tarefa.cancel()
                await asyncio.gather(*restantes, return_exceptions=True)

        await self._ollama.fechar()
        self._executor.shutdown(wait=False, cancel_futures=True)

    # -- produtor: watch em thread dedicada ---------------------------------

    async def _observar(self) -> None:
        assert self._loop is not None
        while not self._parar.is_set():
            try:
                await self._loop.run_in_executor(self._executor, self._streamar)
                if not self._parar.is_set():
                    LOG.debug("stream expirou naturalmente; reabrindo watch")
                    self._backoff.resetar()
            except ApiException as erro:
                if erro.status == 410:
                    # resourceVersion antiga demais: recomeça do estado atual.
                    LOG.warning("resourceVersion expirada (410 Gone) — resincronizando do zero")
                    self._resource_version = None
                    self.metricas["reconexoes"] += 1
                    continue
                espera = self._backoff.proximo()
                self.metricas["reconexoes"] += 1
                LOG.error("erro da API (HTTP %s): %s — nova tentativa em %.1fs", erro.status, erro.reason, espera)
                await self._dormir_interrompivel(espera)
            except asyncio.CancelledError:
                raise
            except Exception as erro:  # noqa: BLE001 - watch nunca mata o processo
                espera = self._backoff.proximo()
                self.metricas["reconexoes"] += 1
                LOG.error("falha no watch: %s — nova tentativa em %.1fs", erro, espera)
                await self._dormir_interrompivel(espera)

    def _streamar(self) -> None:
        """Executa em thread: consome o stream e empurra eventos para a fila."""
        self._watch = watch.Watch()
        metodo, kwargs = self._montar_chamada()

        try:
            for evento in self._watch.stream(metodo, **kwargs):
                if self._parar.is_set():
                    break
                objeto = evento.get("object")
                tipo = evento.get("type")

                if tipo == "ERROR":
                    # O client pode entregar um V1Status ou o dict cru.
                    if isinstance(objeto, dict):
                        codigo, detalhe = objeto.get("code"), objeto.get("message", objeto)
                    else:
                        codigo, detalhe = getattr(objeto, "code", None), getattr(objeto, "message", objeto)
                    if codigo == 410:
                        raise ApiException(status=410, reason="Expired: too old resource version")
                    raise RuntimeError("evento ERROR do watch: {}".format(detalhe))

                metadata = getattr(objeto, "metadata", None)
                if metadata is not None and metadata.resource_version:
                    self._resource_version = metadata.resource_version

                if tipo == "DELETED":
                    continue

                self._enfileirar(objeto)
        finally:
            if self._watch is not None:
                self._watch.stop()

    def _montar_chamada(self) -> tuple[Callable[..., Any], dict[str, Any]]:
        kwargs: dict[str, Any] = {
            "timeout_seconds": self._cfg.timeout_watch_segundos,
            # Sem isto, uma conexão morta trava a thread indefinidamente.
            # (connect, read): o read precisa ser maior que o timeout do watch.
            "_request_timeout": (10, self._cfg.timeout_watch_segundos + 30),
        }
        if self._resource_version:
            kwargs["resource_version"] = self._resource_version
        if self._cfg.seletor_rotulos:
            kwargs["label_selector"] = self._cfg.seletor_rotulos

        if self._cfg.todos_namespaces:
            return self._api.list_pod_for_all_namespaces, kwargs
        kwargs["namespace"] = self._cfg.namespace
        return self._api.list_namespaced_pod, kwargs

    def _enfileirar(self, objeto: Any) -> None:
        """Chamado da thread do watch — precisa voltar ao loop com segurança."""
        loop = self._loop
        if loop is None or loop.is_closed():
            return

        def _colocar() -> None:
            try:
                self._fila.put_nowait(objeto)
                self.metricas["eventos_recebidos"] += 1
            except asyncio.QueueFull:
                self.metricas["eventos_descartados"] += 1
                if self.metricas["eventos_descartados"] % 50 == 1:
                    LOG.warning(
                        "fila saturada (%d eventos descartados) — o cluster está gerando eventos "
                        "mais rápido do que conseguimos processar",
                        self.metricas["eventos_descartados"],
                    )

        loop.call_soon_threadsafe(_colocar)

    # -- consumidor ---------------------------------------------------------

    async def _consumir(self) -> None:
        while True:
            objeto = await self._fila.get()
            try:
                if objeto is None:  # sentinela de desligamento
                    return
                self._despachar(objeto)
            except asyncio.CancelledError:
                raise
            except Exception as erro:  # noqa: BLE001
                LOG.error("erro ao processar evento: %s", erro, exc_info=self._cfg.verboso)
            finally:
                self._fila.task_done()

    def _despachar(self, pod: Any) -> None:
        metadata = getattr(pod, "metadata", None)
        if metadata is None:
            return
        if self._cfg.ignora_namespace(metadata.namespace or ""):
            return
        # Pod em deleção legítima não é óbito — é ciclo de vida normal.
        if getattr(metadata, "deletion_timestamp", None) is not None:
            return

        for incidente in self._detector.analisar(pod):
            self.metricas["incidentes_detectados"] += 1

            if self._registro.ja_analisado(incidente.chave):
                self.metricas["incidentes_deduplicados"] += 1
                LOG.debug("%s já autopsiado nesta janela — ignorando", incidente.chave)
                continue

            # Mesmo incidente, encarnação nova (o restart incrementou): o laudo
            # completo já saiu nesta janela — registra a recorrência e segue.
            if self._registro_agregado.ja_analisado(incidente.chave_agregacao):
                self._recorrencias[incidente.chave_agregacao] = (
                    self._recorrencias.get(incidente.chave_agregacao, 1) + 1
                )
                self.metricas["obitos_recorrentes"] += 1
                situacao = (
                    "laudo já emitido"
                    if self._status_caso.get(incidente.chave_agregacao) == "emitido"
                    else "autópsia em andamento — morte anexada ao caso"
                )
                LOG.warning(
                    "%s %s  %s",
                    Paleta.aplica("☠ ÓBITO RECORRENTE", Cor.NEGRITO, Cor.AMARELO_VIVO),
                    incidente.resumo_colorido(),
                    Paleta.aplica(
                        "×{} nesta janela — {}, nova inferência suprimida".format(
                            self._recorrencias[incidente.chave_agregacao], situacao
                        ),
                        Cor.CINZA,
                    ),
                )
                self._registro.registrar(incidente.chave)
                continue

            self._registro.registrar(incidente.chave)
            self._registro_agregado.registrar(incidente.chave_agregacao)
            self._recorrencias[incidente.chave_agregacao] = 1
            self._status_caso[incidente.chave_agregacao] = "andamento"
            LOG.warning(
                "%s %s",
                Paleta.aplica("☠ ÓBITO DETECTADO", Cor.NEGRITO, Cor.VERMELHO_VIVO),
                incidente.resumo_colorido(),
            )

            tarefa = asyncio.create_task(self._autopsiar(incidente), name="autopsia:{}".format(incidente.chave))
            self._tarefas.add(tarefa)
            tarefa.add_done_callback(self._tarefas.discard)

    # -- autópsia -----------------------------------------------------------

    async def _autopsiar(self, incidente: Incidente) -> None:
        async with self._semaforo:
            try:
                LOG.info(
                    "%s coletando logs de %s (últimas %d linhas)",
                    Paleta.aplica("⇣", Cor.AZUL_VIVO),
                    Paleta.aplica(incidente.referencia, Cor.CIANO_VIVO),
                    self._cfg.linhas_log,
                )
                logs = await self._coletor.coletar(incidente)

                # O morto fala: assinatura raiz + consulta ao arquivo de casos.
                assinatura = extrair_assinatura_da_morte(logs)
                ficha = self._casos.registrar(incidente, assinatura)
                prognostico = self._compor_prognostico(incidente, assinatura, ficha)
                if ficha["ocorrencias"] > 1:
                    LOG.warning(
                        "%s caso conhecido: %dª morte com esta assinatura (desde %s)",
                        Paleta.aplica("🗂 REINCIDÊNCIA", Cor.NEGRITO, Cor.AMARELO_VIVO),
                        ficha["ocorrencias"],
                        ficha["primeira_vez"][:19],
                    )

                # FASE 1 — laudo preliminar (medicina legal em dois tempos):
                # a heurística sela a cena do crime em milissegundos. Se o
                # processo morrer durante a inferência, a autópsia não se perde.
                preliminar = _laudo_heuristico(incidente.referencia, logs, incidente)
                preliminar.origem = "preliminar"
                preliminar.prognostico = prognostico
                if self._cfg.saida_json:
                    self._gravar_laudo_json(incidente, preliminar, estagio="preliminar")
                LOG.info(
                    "%s laudo PRELIMINAR selado (heurística): %s",
                    Paleta.aplica("📋", Cor.AZUL_VIVO),
                    Paleta.aplica(preliminar.diagnostico_tecnico.split("\n")[0][:90], Cor.CINZA),
                )

                # FASE 2 — parecer do Cérebro promove o laudo a definitivo.
                if self._cfg.ollama.modo == "heuristico":
                    laudo = preliminar
                    laudo.origem = "fallback"
                else:
                    if self._cfg.ollama.modo == "api":
                        try:
                            nome_cerebro = "{} (api)".format(self._cfg.api.resolver()[1])
                        except RuntimeError:
                            nome_cerebro = "api (sem chave)"
                    else:
                        nome_cerebro = self._ollama.modelo
                    LOG.info(
                        "%s enviando ao cérebro: %s bytes de evidência → %s",
                        Paleta.aplica("🧠", Cor.MAGENTA_VIVO),
                        len(logs),
                        Paleta.aplica(nome_cerebro, Cor.MAGENTA_VIVO),
                    )
                    batimento = asyncio.create_task(self._heartbeat_inferencia(incidente.referencia))
                    try:
                        if self._cfg.ollama.modo == "api":
                            laudo = await analisar_com_api(
                                incidente.referencia,
                                logs,
                                incidente=incidente,
                                cfg=self._cfg.api,
                                usar_fallback=self._cfg.ollama.usar_fallback,
                            )
                        else:
                            laudo = await analisar_com_ollama(
                                incidente.referencia,
                                logs,
                                incidente=incidente,
                                cliente=self._ollama,
                                usar_fallback=self._cfg.ollama.usar_fallback,
                            )
                    finally:
                        batimento.cancel()

                if not laudo.prognostico:
                    laudo.prognostico = prognostico
                if laudo.veio_do_llm:
                    laudo = self._portao_de_promocao(preliminar, laudo, logs)
                ApresentadorDeLaudo.imprimir(incidente, laudo)
                self.metricas["autopsias_concluidas"] += 1
                self.metricas["laudos_via_llm" if laudo.veio_do_llm else "laudos_via_fallback"] += 1
                self.metricas["tokens_gerados"] += laudo.tokens_gerados
                self._status_caso[incidente.chave_agregacao] = "emitido"

                if self._cfg.saida_json:
                    self._gravar_laudo_json(incidente, laudo, estagio="definitivo")

                if self._cfg.laudos_max and self.metricas["autopsias_concluidas"] >= self._cfg.laudos_max:
                    LOG.info(
                        "%s %d laudo(s) concluído(s) — encerrando (--laudos-max)",
                        Paleta.aplica("✔", Cor.VERDE_VIVO),
                        self.metricas["autopsias_concluidas"],
                    )
                    self._solicitar_parada()
            except asyncio.CancelledError:
                raise
            except Exception as erro:  # noqa: BLE001 - uma autópsia ruim não mata o Espião
                self.metricas["autopsias_com_erro"] += 1
                LOG.error(
                    "autópsia de %s falhou: %s",
                    incidente.referencia,
                    erro,
                    exc_info=self._cfg.verboso,
                )

    async def _heartbeat_inferencia(self, referencia: str) -> None:
        """Sinal de vida durante inferências longas: 'pensando' ≠ 'travado'."""
        inicio = time.monotonic()
        try:
            while True:
                await asyncio.sleep(30)
                LOG.info(
                    "%s inferência em curso há %.0fs para %s — o cérebro não travou, está pensando",
                    Paleta.aplica("🧠", Cor.MAGENTA_VIVO),
                    time.monotonic() - inicio,
                    Paleta.aplica(referencia, Cor.CIANO_VIVO),
                )
        except asyncio.CancelledError:
            pass

    def _portao_de_promocao(self, preliminar: Laudo, parecer: Laudo, logs: str) -> Laudo:
        """Promoção tem que ser merecida: o parecer do LLM só vira laudo
        definitivo se for MELHOR que o preliminar heurístico.

        Critérios de mérito, na ordem:
          1. Evidência verbatim: cada evidência citada pelo modelo precisa
             existir de fato nos logs. Frase inventada é descartada; parecer
             sem NENHUMA evidência real é fabulação, não análise.
          2. Confiança: o parecer precisa declarar confiança superior à do
             preliminar. Um palpite de 0% não rasura um laudo de 75%.

        Reprovado, o preliminar permanece como definitivo — com o registro da
        rejeição, porque transparência sobre o cérebro também é evidência.
        """
        logs_normalizados = re.sub(r"\s+", " ", logs)
        verbatim = [
            e for e in parecer.evidencias
            if len(e.strip()) >= 12 and re.sub(r"\s+", " ", e.strip())[:60] in logs_normalizados
        ]
        motivo_rejeicao = ""
        if not verbatim:
            motivo_rejeicao = "nenhuma evidência citada existe nos logs (fabulação)"
        elif parecer.confianca <= preliminar.confianca:
            motivo_rejeicao = "confiança declarada ({:.0%}) não supera a do laudo heurístico ({:.0%})".format(
                parecer.confianca, preliminar.confianca
            )

        if motivo_rejeicao:
            self.metricas["pareceres_llm_rejeitados"] = self.metricas.get("pareceres_llm_rejeitados", 0) + 1
            LOG.warning(
                "%s parecer do LLM reprovado no portão de promoção: %s — o laudo heurístico permanece definitivo",
                Paleta.aplica("⛔", Cor.AMARELO_VIVO),
                motivo_rejeicao,
            )
            definitivo = preliminar
            definitivo.origem = "fallback"
            definitivo.diagnostico_tecnico += (
                "\n\n[parecer do LLM ({}) reprovado no portão de promoção: {}]".format(parecer.modelo, motivo_rejeicao)
            )
            return definitivo

        # Aprovado: evidências ficam restritas às verbatim, e a causa raiz do
        # preliminar (quando existe) permanece como primeira evidência.
        parecer.evidencias = verbatim[:5]
        raiz = next((e for e in preliminar.evidencias if e.startswith("CAUSA RAIZ")), None)
        if raiz and raiz not in parecer.evidencias:
            parecer.evidencias.insert(0, raiz)
        return parecer

    def _compor_prognostico(
        self, incidente: Incidente, assinatura: Optional[tuple[str, str]], ficha: dict[str, Any]
    ) -> str:
        """Antecipação forense: o que a próxima encarnação vai sofrer.

        O Deployment ressuscitará este contêiner com o MESMO spec — a morte
        anterior não muda imagem, env nem limites. Logo, sem intervenção
        humana, a assinatura tende a se repetir; e se já se repetiu, dizemos
        quantas vezes o morto avisou.
        """
        if incidente.motivo == "OOMKilled":
            base = (
                "O kubelet reiniciará este contêiner com o mesmo limite de memória ({}); sem aumento do limit "
                "ou contenção do consumo, a próxima encarnação morrerá da mesma causa, em ciclo de "
                "CrashLoopBackOff com backoff crescente.".format(incidente.limite_memoria or "atual")
            )
        elif assinatura:
            base = (
                "O kubelet ressuscitará este contêiner com o MESMO spec (imagem, env e limites inalterados); "
                "a causa '{}' permanecerá e a próxima encarnação morrerá com a mesma assinatura até que a "
                "configuração ou a dependência mude.".format(assinatura[0].rsplit(".", 1)[-1])
            )
        else:
            base = (
                "O contêiner será reiniciado com o mesmo spec; sem a causa raiz identificada nas evidências, "
                "espere recorrência até intervenção."
            )
        if ficha.get("ocorrencias", 1) > 1:
            base += " O morto já avisou {} vezes desde {} — este caso não é novo, é ignorado.".format(
                ficha["ocorrencias"], ficha["primeira_vez"][:19].replace("T", " ")
            )
        return base

    def _gravar_laudo_json(self, incidente: Incidente, laudo: Laudo, estagio: str = "definitivo") -> None:
        """Persiste o laudo como JSON — o artefato que o CI publica.

        O nome do arquivo é determinístico por incidente, então o laudo
        definitivo SOBRESCREVE o preliminar: um caso, um arquivo, o estágio
        mais avançado disponível.
        """
        try:
            os.makedirs(self._cfg.saida_json, exist_ok=True)
            nome = "laudo-{}-{}-{}.json".format(
                incidente.namespace, incidente.pod, incidente.detectado_em.strftime("%Y%m%dT%H%M%SZ")
            )
            caminho = os.path.join(self._cfg.saida_json, nome)
            payload = {"estagio": estagio, "incidente": incidente.para_dicionario(), "laudo": asdict(laudo)}
            with open(caminho, "w", encoding="utf-8") as arquivo:
                json.dump(payload, arquivo, ensure_ascii=False, indent=2)
            LOG.info(
                "%s laudo %s gravado em %s",
                Paleta.aplica("💾", Cor.AZUL_VIVO),
                estagio,
                caminho,
            )
        except OSError as erro:
            LOG.error("não foi possível gravar o laudo em %s: %s", self._cfg.saida_json, erro)

    # -- utilidades ---------------------------------------------------------

    async def _dormir_interrompivel(self, segundos: float) -> None:
        try:
            await asyncio.wait_for(self._parar.wait(), timeout=segundos)
        except asyncio.TimeoutError:
            pass

    def _imprimir_metricas(self) -> None:
        print("")
        print(Paleta.aplica("  ── relatório da vigília ──", Cor.NEGRITO, Cor.MAGENTA_VIVO))
        for chave, valor in self.metricas.items():
            print(
                "  {} {}".format(
                    Paleta.aplica("{:<24}".format(chave.replace("_", " ") + ":"), Cor.CINZA),
                    Paleta.aplica(str(valor), Cor.BRANCO),
                )
            )
        print("")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def montar_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="espiao.py",
        description="KubeAutopsy — vigília forense de Pods em Kubernetes.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "exemplos:\n"
            "  python espiao.py                                    # vigia o namespace eshop com llama3\n"
            "  python espiao.py --modelo mistral --verboso\n"
            "  python espiao.py -n eshop --motivos CrashLoopBackOff,OOMKilled\n"
            "  python espiao.py -A --linhas-log 300 --cooldown 60  # cluster inteiro\n"
        ),
    )
    escopo = parser.add_mutually_exclusive_group()
    escopo.add_argument(
        "-n", "--namespace", default="eshop",
        help="namespace a vigiar (padrão: eshop — onde roda o eShopOnContainers)",
    )
    escopo.add_argument("-A", "--todos-namespaces", action="store_true", help="vigia o cluster inteiro")

    parser.add_argument(
        "--ignorar-namespaces",
        default=",".join(NAMESPACES_IGNORADOS_PADRAO),
        help="namespaces ignorados quando -A é usado (separados por vírgula)",
    )
    parser.add_argument(
        "--motivos",
        default="",
        help="restringe os motivos monitorados (separados por vírgula). Vazio = todos os conhecidos.",
    )
    parser.add_argument("-l", "--seletor", dest="seletor_rotulos", default=None, help="label selector (ex: app=api)")
    parser.add_argument("--linhas-log", type=int, default=120, help="linhas de log coletadas por incidente")
    parser.add_argument("--max-bytes-log", type=int, default=12_000, help="teto de caracteres enviados ao LLM")
    parser.add_argument("--cooldown", type=float, default=300.0, help="segundos antes de reanalisar o mesmo incidente")
    parser.add_argument("--concorrencia", type=int, default=1,
                        help="autópsias simultâneas (1 é o certo para LLM local em CPU)")
    parser.add_argument("--kubeconfig", default=None, help="caminho de um kubeconfig alternativo")
    parser.add_argument("--contexto", default=None, help="contexto do kubeconfig (ex: kind-kind)")
    parser.add_argument("-v", "--verboso", action="store_true", help="logs de debug e stack traces completos")
    parser.add_argument("--sem-cor", action="store_true", help="desabilita cores ANSI")
    parser.add_argument("--versao", action="version", version="KubeAutopsy Espião {}".format(__version__))

    ci = parser.add_argument_group("modo CI / demonstração")
    ci.add_argument("--laudos-max", type=int, default=0,
                    help="encerra após N autópsias concluídas (0 = vigília contínua)")
    ci.add_argument("--saida-json", default=None, metavar="DIR",
                    help="grava cada laudo como JSON neste diretório (artefato de CI)")
    ci.add_argument("--arquivo-casos", default="", metavar="ARQ",
                    help="memória forense entre rodadas (padrão: ./arquivo-de-casos.json)")

    cerebro = parser.add_argument_group("cérebro (Ollama)")
    padroes = ConfiguracaoOllama()
    cerebro.add_argument(
        "--cerebro", choices=("auto", "ollama", "heuristico", "api"), default="auto",
        help="auto: LLM local com fallback heurístico · heuristico: sem LLM, roda em qualquer máquina · "
             "ollama: exige o LLM local e falha se ele não responder · "
             "api: inferência remota Anthropic/OpenAI (padrão: %(default)s)",
    )

    api = parser.add_argument_group(
        "cérebro remoto (--cerebro api)",
        "A chave vem SOMENTE do ambiente: ANTHROPIC_API_KEY ou OPENAI_API_KEY.",
    )
    api.add_argument("--api-provedor", choices=("auto", "anthropic", "openai"), default="auto",
                     help="auto detecta pela chave presente no ambiente (padrão: %(default)s)")
    api.add_argument("--api-modelo", default="",
                     help="modelo remoto; vazio usa o default do provedor "
                          "(anthropic: claude-haiku-4-5 · openai: gpt-4o-mini)")
    api.add_argument("--api-base-url", default="",
                     help="endpoint alternativo OpenAI-compatível (Groq, Together, OpenRouter, LM Studio...)")
    api.add_argument("--api-timeout", type=float, default=60.0,
                     help="timeout da inferência remota, em segundos (padrão: %(default)s)")
    cerebro.add_argument("--modelo", default=padroes.modelo,
                         help="modelo do Ollama, ex: llama3, mistral (padrão: %(default)s)")
    cerebro.add_argument("--ollama-host", default=padroes.host,
                         help="URL base do Ollama (padrão: %(default)s)")
    cerebro.add_argument("--ollama-timeout", type=float, default=padroes.timeout_segundos,
                         help="timeout de leitura da inferência, em segundos (padrão: %(default)s)")
    cerebro.add_argument("--temperatura", type=float, default=padroes.temperatura,
                         help="temperatura da geração; baixa = laudo mais determinístico (padrão: %(default)s)")
    cerebro.add_argument("--num-ctx", type=int, default=padroes.num_ctx,
                         help="janela de contexto do modelo (padrão: %(default)s)")
    cerebro.add_argument("--max-tokens", type=int, default=padroes.max_tokens,
                         help="teto de tokens gerados por laudo (padrão: %(default)s)")
    cerebro.add_argument("--keep-alive", default=padroes.keep_alive,
                         help="quanto tempo o Ollama mantém o modelo carregado (padrão: %(default)s)")
    cerebro.add_argument("--tentativas-llm", type=int, default=padroes.tentativas,
                         help="tentativas por inferência antes de desistir (padrão: %(default)s)")
    cerebro.add_argument("--sem-fallback", action="store_true",
                         help="não degrada para laudo heurístico: falha se o Ollama não responder")
    cerebro.add_argument("--sem-preload", action="store_true",
                         help="não pré-carrega o modelo na inicialização")
    return parser


def construir_configuracao(args: argparse.Namespace) -> Configuracao:
    motivos = MOTIVOS_PADRAO
    if args.motivos.strip():
        solicitados = {m.strip() for m in args.motivos.split(",") if m.strip()}
        desconhecidos = solicitados - MOTIVOS_PADRAO
        if desconhecidos:
            raise SystemExit(
                "motivo(s) desconhecido(s): {}\nconhecidos: {}".format(
                    ", ".join(sorted(desconhecidos)), ", ".join(sorted(MOTIVOS_PADRAO))
                )
            )
        motivos = frozenset(solicitados)

    ignorados = frozenset(n.strip() for n in args.ignorar_namespaces.split(",") if n.strip())

    # --cerebro ollama = modo estrito: sem fallback, por definição.
    usar_fallback = not args.sem_fallback and args.cerebro != "ollama"

    ollama = ConfiguracaoOllama(
        host=args.ollama_host,
        modelo=args.modelo,
        timeout_segundos=max(5.0, args.ollama_timeout),
        temperatura=max(0.0, min(2.0, args.temperatura)),
        num_ctx=max(512, args.num_ctx),
        max_tokens=max(64, args.max_tokens),
        keep_alive=args.keep_alive,
        tentativas=max(1, args.tentativas_llm),
        usar_fallback=usar_fallback,
        preload=not args.sem_preload and args.cerebro != "heuristico",
        modo=args.cerebro,
    )

    return Configuracao(
        namespace=args.namespace,
        todos_namespaces=args.todos_namespaces,
        namespaces_ignorados=ignorados,
        motivos_monitorados=motivos,
        seletor_rotulos=args.seletor_rotulos,
        linhas_log=max(1, args.linhas_log),
        max_caracteres_log=max(500, args.max_bytes_log),
        cooldown_segundos=max(0.0, args.cooldown),
        max_autopsias_concorrentes=max(1, args.concorrencia),
        kubeconfig=args.kubeconfig,
        contexto=args.contexto,
        verboso=args.verboso,
        laudos_max=max(0, args.laudos_max),
        saida_json=args.saida_json,
        arquivo_casos=args.arquivo_casos,
        ollama=ollama,
        api=ConfiguracaoAPI(
            provedor=args.api_provedor,
            modelo=args.api_modelo,
            base_url=args.api_base_url,
            timeout_segundos=max(5.0, args.api_timeout),
        ),
    )


async def principal(cfg: Configuracao) -> int:
    cliente = ClienteKubernetes(kubeconfig=cfg.kubeconfig, contexto=cfg.contexto)
    try:
        cliente.conectar()
        saude = await asyncio.get_running_loop().run_in_executor(None, cliente.verificar_saude)
        LOG.info("%s %s", Paleta.aplica("✔", Cor.VERDE_VIVO), Paleta.aplica(saude, Cor.BRANCO))
    except RuntimeError as erro:
        LOG.critical("%s", erro)
        LOG.critical("verifique se o cluster Kind está de pé: kind get clusters")
        return 2
    except ApiException as erro:
        LOG.critical("cluster inacessível (HTTP %s): %s", erro.status, erro.reason)
        return 2
    except Exception as erro:  # noqa: BLE001
        LOG.critical("falha ao contatar o cluster: %s", erro)
        return 2

    espiao = EspiaoDePods(cfg, cliente)
    try:
        await espiao.executar()
    except ErroOllama as erro:
        # Só chega aqui com --sem-fallback: o operador pediu para falhar alto.
        LOG.critical("%s", erro)
        LOG.critical("suba o daemon com `ollama serve` e baixe o modelo com `ollama pull %s`", cfg.ollama.modelo)
        return 3
    return 0


def main(argv: Optional[list[str]] = None) -> int:
    args = montar_parser().parse_args(argv)
    if args.sem_cor:
        Paleta.configurar(False)
    configurar_logging(args.verboso)

    cfg = construir_configuracao(args)
    imprimir_banner(cfg)

    try:
        return asyncio.run(principal(cfg))
    except KeyboardInterrupt:
        print("")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
