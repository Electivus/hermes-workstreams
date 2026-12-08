# Abrir o repositório ao público

Roteiro para quem mantém este repositório. Cobre o caminho de **excluir e recriar como público**, só com a `main`. Nada além dela passa para o repositório novo: PRs, issues, runs do Actions, rulesets e configurações ficam para trás, e as proteções abaixo são aplicadas de novo, à mão. Excluir um repositório não tem volta, então guarde antes o que só existe no GitHub (rulesets, configurações, PRs, issues).

Este roteiro trata de CI, de política e de quem já tinha o plugin instalado a partir do repositório antigo. Licença, limpeza da árvore e revisão do histórico são decisões separadas e vêm antes.

`R=Electivus/hermes-workstreams`, e o `gh` precisa estar logado como administrador de `$R`. Nenhum script daqui muda a visibilidade: criar o repositório público é um passo manual.

## O que muda ao ficar público

- GitHub não aceita ruleset de **push** em repositório público, e o recriado não tem nenhum. O ruleset `Block secrets and runtime files` deixa de proteger. Quem o substitui é o job `check-forbidden` do CI (`scripts/check_forbidden.py`): falha se a árvore tem `.env`, `.env.*`, banco SQLite (`.db`, `.sqlite`, `.sqlite3`, `.db-wal`, `.db-shm`), `*.pem`, `*.key`, `*.p12`, `*.pfx` ou arquivo acima de 1 MiB. A política o exige na `main`, junto de `CI`.
- Ele protege a `main` no merge. Não impede enviar um arquivo desses a outra branch, e não procura segredos dentro de arquivos: isso é do secret scanning e do push protection (passo 7).
- `scripts/apply_repo_policy.py` lê a visibilidade por GET e pula o ruleset de push num repositório público. Recusa uma política que traga `visibility` ou `private`.

## Ordem

1. **Antes de excluir**, na `main` do repositório atual: o CI com `check-forbidden` já está mergeado e verde. Rode `python3 scripts/apply_repo_policy.py $R --dry-run` e leia o que ele faria. Sempre com `--dry-run` primeiro: sem ele o script já escreve no GitHub (não existe `--apply`), e com ele só faz GET. Confira que a árvore passa: `python3 scripts/check_forbidden.py`.
2. **Crie o repositório público vazio** (sem README, licença nem `.gitignore` gerados), com o mesmo nome. Ele não tem proteção nenhuma até o passo 4: não envie nada além do passo 3.
3. **Envie só a `main`.** O primeiro push roda o CI, e o passo `scripts/check_version.py --base HEAD^1` depende do que vai nele:
   - **Um commit só, sem pai** (histórico reescrito para um commit): o script vê o primeiro commit do repositório e passa.
   - **O histórico auditado** (a `main` com seus commits): o tip tem pai, e o `actions/checkout` do CI, com `fetch-depth: 2`, traz esse pai. O script compara com ele como num push comum. Só um clone raso de profundidade 1, feito à mão, fica sem `HEAD^1` e sai com código 2; o CI não cai nesse caso.

   Nos dois casos, espere a run terminar e confira que `CI` e `check-forbidden` aparecem verdes no SHA enviado:
   ```bash
   gh run list -R $R --branch main --limit 1 --json conclusion,headSha,url
   gh api repos/$R/commits/main/check-runs --jq '.check_runs[]|[.name,.conclusion]|@tsv'
   ```
   Um check obrigatório que nunca rodou bloqueia todo PR, por isso a política só é aplicada depois desta run.
4. **Aplique a política**, que cria os rulesets de branch e de tag, os checks obrigatórios, a política de Actions e os alertas do Dependabot. Primeiro com `--dry-run`, que só lê e imprime cada escrita que faria; leia a saída. Só então rode sem a flag, que escreve:
   ```bash
   python3 scripts/apply_repo_policy.py $R --dry-run
   python3 scripts/apply_repo_policy.py $R
   ```
5. **Reporte privado de vulnerabilidade**, antes de anunciar, porque `SECURITY.md` aponta para ele:
   ```bash
   gh api -X PUT repos/$R/private-vulnerability-reporting
   ```
6. **PRs de fork esperam aprovação** antes de rodar workflows:
   ```bash
   gh api -X PUT repos/$R/actions/permissions/fork-pr-contributor-approval -f approval_policy=all_external_contributors
   ```
7. **Secret scanning e push protection**, grátis em repositório público:
   ```bash
   gh api -X PATCH repos/$R \
     -f 'security_and_analysis[secret_scanning][status]=enabled' \
     -f 'security_and_analysis[secret_scanning_push_protection][status]=enabled'
   ```
8. Confira tudo com os GETs abaixo antes de anunciar. Depois, verifique a primeira PR ou push com a política ativa.
9. Se a `main` nova tiver um único commit sem pai, **mova as instalações antigas** para ela ([Quem já tinha o plugin instalado](#quem-já-tinha-o-plugin-instalado)) e passe pela lista de [Fora deste repositório](#fora-deste-repositório).

## Como conferir cada item (só GET)

| Item | Comando | Esperado |
| --- | --- | --- |
| Visibilidade e merge | `gh api repos/$R --jq '[.visibility,.default_branch,.allow_squash_merge,.allow_merge_commit,.allow_rebase_merge,.delete_branch_on_merge]'` | `["public","main",true,false,false,false]`. O último `false` faz o GitHub manter a branch do PR depois do merge. |
| Rulesets | `gh api repos/$R/rulesets --jq '.[]\|"\(.name) \(.target) \(.enforcement)"'` | `Protect default branch branch active` e `Protect release tags tag active`. Sem `Block secrets and runtime files`: se aparecer, apague-o pela API (`DELETE repos/$R/rulesets/<id>`). |
| Checks obrigatórios da `main` | `gh api repos/$R/rules/branches/main --jq '.[]\|select(.type=="required_status_checks").parameters\|.required_status_checks[]\|[.context,.integration_id]'` | `CI` e `check-forbidden` (este com `15368`, o app GitHub Actions). Se faltar um, não anuncie. |
| Demais regras da `main` | `gh api repos/$R/rules/branches/main --jq '[.[].type]'` | `deletion`, `non_fast_forward`, `required_linear_history`, `pull_request`, `required_status_checks` |
| Tags `v*` | `gh api repos/$R/rulesets --jq '.[]\|select(.target=="tag").id' \| xargs -I{} gh api repos/$R/rulesets/{} --jq '[.conditions.ref_name.include,[.rules[].type]]'` | `[["refs/tags/v*"],["deletion","non_fast_forward","update"]]` |
| Reporte privado | `gh api repos/$R/private-vulnerability-reporting --jq .enabled` | `true`. Abra `https://github.com/Electivus/hermes-workstreams/security/advisories/new` numa janela privada, com uma conta sem acesso de administrador, e veja se o formulário abre. |
| Aprovação de PR de fork | `gh api repos/$R/actions/permissions/fork-pr-contributor-approval --jq .approval_policy` | `all_external_contributors` |
| Secret scanning e push protection | `gh api repos/$R --jq '.security_and_analysis\|"\(.secret_scanning.status) \(.secret_scanning_push_protection.status)"'` | `enabled enabled` |
| Actions | `gh api repos/$R/actions/permissions --jq '[.enabled,.allowed_actions,.sha_pinning_required]'` e `gh api repos/$R/actions/permissions/workflow --jq '[.default_workflow_permissions,.can_approve_pull_request_reviews]'` | `[true,"selected",true]` e `["read",false]` |
| Dependabot | `gh api repos/$R/automated-security-fixes --jq .enabled` e `gh api repos/$R/vulnerability-alerts -i \| head -1` | `true` e `HTTP/2.0 204`. Os PRs semanais de versão vêm de `.github/dependabot.yml` e aparecem depois do primeiro push. |
| Secrets e variáveis | `gh secret list -R $R` e `gh variable list -R $R` | vazios: o CI não lê nenhum |

## Quem já tinha o plugin instalado

Esta seção vale quando a `main` nova tem um único commit sem pai. Uma instalação feita antes da recriação continua apontando para o mesmo endereço: o `source` dela em `plugins/.install-metadata.json` é `https://github.com/Electivus/hermes-workstreams.git#workstreams`. Já o commit gravado em `revision` é do histórico antigo, que o repositório novo não tem. O comando que traz a `main` nova depende de a instalação estar fixada num commit (`"pinned": true`) ou não. As saídas abaixo são do Hermes no commit `081854ff` do upstream; outra versão pode escrevê-las de outro jeito.

Execute todos os comandos `hermes plugins` como `hermes -p <perfil> plugins`. Use `-p default` para o perfil padrão: sem `-p`, o Hermes usa o perfil ativo (`hermes profile use`), que pode ser outro. Na conferência, leia o `.install-metadata.json` desse mesmo perfil, em `<home do perfil>/plugins/`. No layout padrão, `<home do perfil>` é `~/.hermes` para `default` e `~/.hermes/profiles/<perfil>` para os outros; com outra raiz do Hermes, use o home desse perfil. Se `plugins/workstreams` for um link para outro perfil (`ls -ld <home do perfil>/plugins/workstreams` mostra `->` e o destino), faça a instalação só no perfil dono da pasta; no perfil do link, use `list` apenas para conferir a versão.

1. **Veja se a instalação está fixada**, no perfil dono:
   ```sh
   hermes -p <perfil> plugins list --plain --no-bundled | grep workstreams
   ```
   `git pinned@<8 primeiros caracteres do commit>` é uma instalação fixada. `user` só quer dizer que a listagem não mostra pin: antes de tratar a instalação como uma que segue a `main`, confira no `.install-metadata.json` do perfil dono (o `grep` do passo 6) que `source` é o endereço acima e `pinned` não é `true`. No perfil do link, a linha sai `user` mesmo quando o dono está fixado: decida pelo perfil dono.
2. **Pegue o SHA da `main` nova:**
   ```sh
   git ls-remote https://github.com/Electivus/hermes-workstreams.git refs/heads/main
   ```
3. **Instalação que segue a `main`:**
   ```sh
   hermes -p <perfil> plugins update workstreams
   ```
   Esperado, enquanto a instalação está no commit antigo: `✓ Plugin workstreams updated.` e `Re-installed from https://github.com/Electivus/hermes-workstreams.git#workstreams: <antigo>..<novo>`, com os 8 primeiros caracteres de cada commit. Se ela já está na `main` nova, a saída diz `is already up to date`. Os dois históricos não têm ancestral comum, e mesmo assim funciona: uma instalação por subpasta não tem `.git`, então o `update` clona de novo o endereço gravado e troca a pasta, sem `git pull`.
4. **Instalação fixada:**
   ```sh
   hermes -p <perfil> plugins install Electivus/hermes-workstreams/workstreams --force --ref <sha da main nova>
   ```
   Se o plugin já estiver habilitado, o Hermes mostra `Replacement installed; plugin selection was not changed.` Se estiver desabilitado, aceite a resposta padrão (`N`) quando o Hermes perguntar se deve habilitá-lo. Ele continuará desabilitado e mostrará `Plugin installed but not enabled.` A instalação continua fixada, agora no commit novo.

   Antes de mover a instalação, enquanto `revision` ainda aponta para o SHA antigo, que a origem nova não tem, estas são as recusas esperadas; não é preciso rodar esses comandos para migrar. Cada um sai com código 1 e deixa a instalação como estava:
   - `hermes -p <perfil> plugins update workstreams` responde `Error: Plugin 'workstreams' is pinned to <sha antigo>. To move it, run ...`.
   - O mesmo `install --force` sem `--ref` reaproveita o commit gravado e responde `Error: Git commit '<sha antigo>' could not be fetched:`, seguido da mensagem do Git (num servidor Git comum, `not our ref <sha antigo>`).
   - Com `--ref <sha antigo>`, a resposta é a mesma.
5. **Reinicie o gateway.** Para o gateway carregar o código novo, reinicie o processo inteiro dele. Veja antes se há um gateway rodando:
   ```sh
   hermes -p default gateway status
   ```
   A saída diz se o gateway do `default` está rodando e, no fim, em `Other profiles`, lista o de outro perfil que esteja rodando. Sem nenhum gateway rodando, não há o que reiniciar: o próximo início já carrega a versão nova nos perfis em que o plugin está habilitado. Com um rodando, reinicie pelo perfil que o iniciou, normalmente `default`, mesmo que ele atenda vários perfis, num terminal interativo e fora do gateway:
   ```sh
   hermes -p default gateway restart --all --detach
   ```
   Se outro perfil iniciou o gateway, o comando não reinicia nada e mostra a linha a rodar, com o `-p` desse perfil. Sem serviço instalado, `--detach` deixa o gateway novo em segundo plano, e não neste terminal. O reinício interrompe as sessões em curso: se o comando as listar e perguntar se deve interrompê-las, responda `y`. Se o comando recusar, ou se você responder não ou cancelar nessa pergunta, não prossiga. Se o reinício não concluir com sucesso, não prossiga só porque o `status` diz que há um gateway rodando. Quando o reinício concluir, rode o `status` de novo e confira que o gateway voltou a rodar. O processo novo carrega o plugin da pasta nova nos perfis atendidos em que o plugin está habilitado. O link dá acesso à pasta, mas não habilita o plugin no perfil do link: onde ele não está habilitado, o `list` pode mostrar a versão nova sem que a sessão tenha as ferramentas. Só então abra uma sessão nova, num perfil em que o plugin está habilitado, para usar a lista de ferramentas atualizada.
6. **Confira** que a instalação está na `main` nova. No perfil dono:
   ```sh
   hermes -p <perfil> plugins list --plain --no-bundled | grep workstreams
   grep -A3 '"workstreams": {' <home do perfil>/plugins/.install-metadata.json
   ```
   A versão é a do `workstreams/plugin.yaml` da `main` nova, e `revision` é o SHA do passo 2. `source` não muda, e `pinned` fica como estava. O `list` confere a versão dos arquivos instalados, não o código que o gateway carregou: este muda quando o reinício do passo 5 conclui, nos perfis em que o plugin está habilitado. No perfil do link, rode só o `list`, com o `-p` desse perfil, e confira a mesma versão.

`hermes -p <perfil> plugins check-updates` não ajuda a decidir. Numa instalação por subpasta, que não tem `.git`, a linha do plugin sai `drift`, com status `unknown`, antes e depois da recriação.

O que a reinstalação (`update` ou `install --force`) não toca:

- o registro das workstreams, em `<home do Hermes>/plugin-data/workstreams/`, fora da pasta do plugin;
- as configurações em `plugins.entries.workstreams.settings`, no `config.yaml`;
- o estado habilitado ou desabilitado (`plugins.enabled` e `plugins.disabled`), desde que você aceite a resposta padrão (`N`) quando o `install --force` perguntar se deve habilitar um plugin desabilitado. Com `y`, ou com `--enable`, ele passa a habilitado se a habilitação der certo;
- um perfil cujo `plugins/workstreams` é um link simbólico para a pasta do perfil dono. O Hermes publica a pasta nova no mesmo caminho, então o link continua valendo e mostra a versão nova (`hermes -p <perfil do link> plugins list --plain --no-bundled`). O perfil do link roda a versão nova depois do reinício do gateway, no passo 5, se o plugin estiver habilitado nele: o link não o habilita. No perfil do link, `update` e `install --force` recusam com `... is a link to ...` e sugerem apagar o link. Não apague: a pasta para onde ele aponta já está atualizada.

## Fora deste repositório

Depois da abertura, confira fora daqui. Nada disso muda sozinho:

- [ ] Textos de outros projetos que dizem que este repositório é privado, ou que pedem credencial ou acesso para instalar o plugin, passam a dizer que ele é público.
- [ ] Referências a issues e PRs deste repositório pelo número, em outros repositórios, notas, skills e mensagens de commit: a numeração recomeçou do 1, então um número antigo aponta para outro item ou para nada. Troque pelo que a referência explicava ou pelo item novo.
- [ ] Com a `main` nova de um único commit sem pai, instalações fixadas num SHA antigo, em qualquer máquina e perfil, e dicas de instalação com um `--ref` antigo: o SHA não existe no repositório novo. Mova cada instalação pelos passos 4 a 6 de [Quem já tinha o plugin instalado](#quem-já-tinha-o-plugin-instalado) e troque o `--ref` das dicas pelo SHA da `main` nova. Links para commits antigos (`.../commit/<sha>`) também deixam de abrir.

## Depois

Reaplique a política sempre que mudar `.github/repository-policy.json` (o script é idempotente), de novo com `--dry-run` antes. A régua de revisão do `main` não muda: PR, `CI` e `check-forbidden` verdes, histórico linear, discussões resolvidas.
