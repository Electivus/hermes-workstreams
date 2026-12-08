# Contribuição

Contribuições entram por pull request para a `main`, a partir de um fork ou de uma branch. Ninguém faz push direto na `main`, nem o mantenedor. Pelos Termos de Serviço do GitHub, o que você envia a este repositório público entra sob a mesma licença dele, a MIT (`LICENSE`).

Para relatar um problema, use os formulários de issue. Para uma vulnerabilidade, siga o `SECURITY.md` e não abra issue.

## Rodar os testes

Os testes offline não precisam do Hermes, de credencial nem de rede. Eles usam um gateway falso e git real em repositórios temporários:

```sh
uv venv .venv && uv pip install --python .venv/bin/python --require-hashes -r requirements-dev.txt
.venv/bin/python -m ruff check . && .venv/bin/python -m pytest
.venv/bin/python scripts/check_version.py --base origin/main
python3 scripts/check_forbidden.py
```

No fork, `origin/main` é a `main` do seu fork. Atualize-a com a deste repositório antes de rodar o `check_version.py`.

Com o Hermes instalado, rode também `hermes plugins validate workstreams` no perfil em que o plugin está instalado.

O CI roda em todo PR para a `main` e em todo push na `main`:

- `Tests (Python 3.11)` e `Tests (Python 3.14)`: versão acima da base, ruff e pytest. O job `CI` só passa se os dois passarem.
- `check-forbidden`: `scripts/check_forbidden.py` falha se a árvore tem `.env`, banco SQLite, chave ou certificado (`.pem`, `.key`, `.p12`, `.pfx`) ou arquivo acima de 1 MiB.

Num PR vindo de fork, o CI só roda depois que um mantenedor aprova a execução.

## Testes ao vivo

Os scripts `scripts/live_*.py` rodam contra um gateway do Hermes de verdade. Quem contribui não precisa rodá-los: diga no PR o que rodou e o que não rodou. O mantenedor roda os que a mudança pede.

- `live_smoke.py`, `live_tools.py` e `live_check.py` usam o gateway em uso e gastam chamadas de modelo. Rode-os só com `HERMES_HOME` apontando para um perfil de testes. Eles não rodam no Windows nativo.
- `live_trust.py`, `live_compaction.py`, `live_boot_delivery.py` e `live_profiles.py` sobem um gateway próprio num `HERMES_HOME` de rascunho e não chamam modelo.

Cada execução cria uma pasta só dela dentro de `--dir` e nunca apaga o que já existia. A seção "Testar" do `README.md` tem os comandos, a limpeza de uma execução interrompida (`--clean`) e o que fazer quando o `--clean` recusa.

## Pull requests

1. Crie uma branch a partir da `main` atualizada (`feat/...`, `fix/...`, `docs/...`, `ci/...`, `chore/...`).
2. Título no formato [Conventional Commits](https://www.conventionalcommits.org/): `tipo(escopo): assunto`, por exemplo `fix(work_send): ...`.
3. Um assunto por PR. Use o modelo: motivo, alterações, validação e limites.
4. Toda mudança de comportamento vem com teste.
5. Responda cada comentário de revisão. O merge exige todas as discussões resolvidas.
6. O merge é squash, feito por um mantenedor, com o check `CI` verde e a branch atualizada com a `main`.

## Versão

Mudou algo em `workstreams/`, que é a pasta que o Hermes instala, suba a versão nos três lugares: `workstreams/plugin.yaml`, `VERSION` em `workstreams/tools.py` e `pyproject.toml`. A versão nova tem de ficar acima da que a `main` tem quando o PR entra, não só acima da que ela tinha quando a branch saiu: dois PRs que sobem o mesmo número a partir da mesma `main` entregam dois builds diferentes com a mesma versão. O `scripts/check_version.py` confere isso e roda no CI contra a base do PR. O teste `test_versions_agree` acusa divergência entre os três lugares. Mudanças fora de `workstreams/` não sobem a versão.

## Regras do código

Valem junto com as de `AGENTS.md`:

- Antes de usar um campo do gateway, leia o formato no contrato (`tui_gateway/contracts/*.py` do Hermes), não na resposta de um teste. Três exemplos que já enganaram: `session.steer` confirma com `queued`, as linhas de ferramenta de `session.transcript` não têm `text`, e o `running` de uma sessão só vem no `session.resume`.
- `work_close` não apaga nada. Só `work_cleanup` remove, e só o worktree limpo de uma workstream fechada e ociosa, dentro de `<repo>/.worktrees/`, e a branch `ws/...` dela, depois do merge e de `cleanup_after_hours` desde o último turno. Use `git worktree remove` sem `--force` e apague a branch só no commit que as verificações viram. A revisão de memória e skills lê o repositório depois do turno.
- O `work_start` também não remove worktree nem branch, nem quando falha. Com `worktree=true` ou mais de uma skill, o gateway julga as opções antes de o plugin gravar a linha no registro. `tools._check_launch` cria e apaga um chat oculto por nome, pois uma lista mista poderia passar silenciosamente. Uma falha depois de criar o worktree mantém a pasta, e a resposta diz isso.
- Só o `work_start` chama `session.create`. O chat da workstream recebe modelo, provider, esforço e a lista completa das skills da linha do registro. A conferência usa os mesmos valores, com uma skill por chamada. O plugin valida o formato de `reasoning` e `skills` antes de qualquer escrita. O gateway congela os dois na sessão.
- O progresso de um turno conta só as chamadas entre o início e o fim dele. O que a sessão faz depois (a revisão de memória e skills usa o mesmo id de sessão) mexe só em `last_activity_at`, não muda o estado nem avisa o coordenador. A espera do `work_cleanup` conta do mais tarde entre o fim do turno e essa atividade, nunca de antes do fim do turno.
- `expect_turn` é a dívida de relatório com o coordenador: `work_start` e `work_send` a criam, e só um turno que termina normalmente a quita. Interrupção, falha e `work_stop` a mantêm (`REPORT_CARRIED`), e o aviso do turno que a quita diz que ele não veio de um `work_send`.
- `on_session_end` com `interrupted` só é interrupção quando há turno em andamento ou esperado (`hooks._no_turn`). O Hermes manda a mesma chamada ao encerrar uma sessão parada, e nesse caso nada muda no registro.
- Um texto só diz que o worktree existe depois de conferir a pasta e o `git worktree list` (`tools._worktree_state`). Os hooks não conferem, porque não rodam subprocessos.
- Nenhuma ferramenta, hook ou comando apaga linhas do registro. `Store.purge` existe para os scripts `live_*.py` apagarem as linhas do coordenador de teste que criaram, e só apaga uma referência que pertence a esse coordenador. O número não é reaproveitado.
- `work_send` nunca reenvia uma correção que o gateway pode ter entregue (`rejected` sem `delivered: false`), e o `outcome` diz quando o texto caiu na fila em vez de entrar no turno.
- O `gh` é opcional. Sem ele, `work_cleanup` decide só com git. Os testes nunca chamam o `gh` de verdade (`conftest.py` o substitui) e usam git real em repositórios temporários, com um `origin` local.

## Regras do repositório

Esta seção é para quem mantém o repositório. A política está em `.github/repository-policy.json` e é aplicada por `scripts/apply_repo_policy.py`, que precisa de `gh` com acesso de administrador. Rode sempre primeiro `python3 scripts/apply_repo_policy.py Electivus/hermes-workstreams --dry-run`, que só lê o repositório e mostra o que mudaria, e depois o mesmo comando sem `--dry-run`, que escreve no GitHub. Se mudar a política, altere o JSON, aplique e faça o commit no mesmo PR. O roteiro de abertura do repositório está em `docs/abrir-publico.md`.

O que o GitHub exige hoje e o que a política versionada exige depois de aplicada não são a mesma coisa:

| Regra | Hoje | Com a política aplicada |
| --- | --- | --- |
| Checks obrigatórios na `main` | só `CI` | `CI` e `check-forbidden` |
| Branch do PR depois do merge | o GitHub a apaga | fica (`delete_branch_on_merge: false`) |

O resto já vale nos dois casos:

- **`main`:** só aceita PR, com a base atualizada, histórico linear (só squash) e discussões resolvidas. Bloqueia force-push e exclusão. Não há bypass.
- **Tags `v*`:** não podem ser apagadas nem atualizadas. Para um marco estável, crie a tag `vX.Y.Z` na `main`.
- **Actions:** só actions do GitHub, fixadas por SHA. O token é somente leitura e não aprova PRs.
- **Dependabot:** alertas e atualizações de segurança ativos, com PRs semanais para actions e ferramentas de teste.

O `check-forbidden` barra o merge na `main` de uma árvore com arquivo proibido. Ele não impede o push desse arquivo para outra branch. Num repositório privado, o ruleset de push recusa esses arquivos em qualquer branch; num público o GitHub não aceita esse ruleset, e o aplicador o pula.

No PR de uma workstream, faça o merge sem `--delete-branch` e não remova o worktree à mão: isso apaga a branch local e a pasta na hora, antes da espera do `work_cleanup`. Depois do merge, atualize a instalação e recarregue o plugin no gateway em execução (o `update` só troca os arquivos):

```sh
hermes plugins update workstreams
hermes plugins disable workstreams && hermes plugins enable workstreams
```

Os hooks passam a valer na hora. As ferramentas valem para sessões novas.

Hoje nenhuma aprovação humana é obrigatória: só um mantenedor tem escrita, e o autor não pode aprovar o próprio PR. Quando houver outro revisor, exija uma aprovação e a revisão dos responsáveis pelo código (`CODEOWNERS`).
