# Segurança

- **Reporte vulnerabilidades** por issue privada (GitHub Security Advisories) — não em
  issue pública.
- O Espião **lê** o cluster (pods, logs); não cria, altera nem apaga recursos.
- Logs podem conter segredos: o `Redator` mascara padrões comuns (tokens, DSNs, JWT,
  chaves AWS) **antes** de qualquer log sair do processo, mas mascaramento por regex
  nunca é garantia total — revise antes de usar `--cerebro api`, que envia logs
  mascarados a um provedor externo (o boot avisa explicitamente).
- Chaves de API entram **somente** por variável de ambiente; nunca por flag.
