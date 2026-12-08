## Motivo

Descreva o problema e o resultado esperado. Um assunto por PR.

## Alterações

- Descreva a alteração principal.

## Validação

- [ ] `ruff check .` e `pytest` passam localmente.
- [ ] `python3 scripts/check_forbidden.py` passa.
- [ ] `hermes plugins validate workstreams` passa, ou digo abaixo por que não rodei.
- [ ] Mudança de comportamento no gateway: digo abaixo se rodei algum `scripts/live_*.py`, qual e com que resultado. Quem contribui não precisa rodá-los; o mantenedor roda os que a mudança pede.
- [ ] Só usei superfícies documentadas do Hermes (API `ctx`, módulos públicos, protocolo `hermes-gateway-v1`).
- [ ] Mudei `workstreams/`: subi `version` em `workstreams/plugin.yaml`, `tools.VERSION` e `pyproject.toml` acima da versão da `main` (`scripts/check_version.py --base origin/main`).
- [ ] Revisei o diff: sem credenciais, ids de sessão reais, caminhos pessoais ou bancos SQLite.

## Evidência e limites

Registre os comandos executados, os resultados observados e o que ainda não foi testado ao vivo.
