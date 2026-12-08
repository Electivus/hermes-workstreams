# Segurança

## Relatar uma vulnerabilidade

Use o reporte privado de vulnerabilidades do GitHub: o botão **Report a vulnerability** na aba Security do repositório, em <https://github.com/Electivus/hermes-workstreams/security/advisories/new>. Não abra issue pública para isso. Não publique credenciais, ids de sessão, transcrições ou caminhos pessoais em issues, PRs ou comentários.

Está no escopo o código deste repositório e o workflow de CI dele. O Hermes Agent e os outros projetos com que o plugin conversa ficam fora: relate a quem os mantém. Só o último commit da `main` recebe correções.

## O que o plugin pode fazer

O plugin roda dentro do gateway do Hermes, com as permissões do usuário. Ele:

- cria, manda texto, para e arquiva sessões no perfil escolhido para a workstream, usando o protocolo `hermes-gateway-v1` com um ticket de uso único (`hermes gateway attach`). Uma sessão nova pode levar modelo, provider, esforço de raciocínio e nomes de skills do perfil, que o gateway valida e carrega;
- cria git worktrees e branches quando recebe `worktree=true`, e recria um worktree removido quando `work_send` reabre a workstream;
- pede ao `save_config` do Hermes (módulo público `hermes_cli.config`) que mude uma chave do `config.yaml` do perfil servido, `skills.trusted_project_dirs`; o Hermes regrava o arquivo e pode migrar chaves antigas nessa hora. O plugin acrescenta o caminho de um worktree que ele criou só quando, na leitura da lista feita depois de toda espera do plugin, o checkout principal do repositório (o do `.git` comum quando o início roda) está na lista e esse caminho, resolvido, fica em `<checkout principal>/.worktrees/`. Ele confere o caminho, não a identidade git da pasta que está nele. Depois de gravar, confere as duas coisas de novo e tira a entrada se uma deixou de valer. A entrada do plugin tem uma grafia própria, `<worktree>/.`, que nem o Hermes nem o `hermes skills trust` escrevem, e o plugin só tira esse texto exato, que é a prova de que foi ele quem o gravou: quando o `work_cleanup` remove o worktree, quando encontra removido o worktree de uma workstream fechada, ou quando o início falha. Toda outra entrada que aponta para o worktree fica; quando o plugin chegou a decidir a confiança daquele worktree, o `work_cleanup` diz qual e por quê;
- antes de criar um worktree ou de iniciar uma workstream com mais de uma skill, usa chats ocultos para conferir as opções do `work_start`. Confere uma skill por chat e apaga cada chat em seguida. Quando um `work_start` falha depois de criar o chat da workstream, apaga esse chat. O `work_start` não remove worktree nem branch;
- com `work_cleanup confirm=true`, remove o worktree e a branch local de uma workstream fechada, só dentro de `<repo>/.worktrees/` e só branches `ws/...`, sem `--force`, quando o worktree está limpo e a branch entrou na branch padrão;
- grava o registro em `<hermes home>/plugin-data/workstreams/`. Nenhuma ferramenta, hook ou comando apaga linhas dele. Os scripts de teste ao vivo (`scripts/live_*.py`), rodados à mão, apagam as linhas do coordenador de teste que criaram, com `Store.purge`, que exige a referência e o id desse coordenador.

Ele não abre portas e não lê segredos. Fora a conexão local com o gateway, só dois caminhos falam com a rede:

- `work_cleanup` e a recriação de worktree rodam `git fetch`/`git ls-remote` no `origin` do repositório e, se o `gh` estiver instalado, `gh pr list` com o login que ele já tem.
- As workstreams são sessões normais do Hermes e usam a rede como qualquer chat.

`work_list`, `work_read`, `work_close` e as outras respostas que descrevem uma workstream com worktree rodam `git worktree list` no repositório dela, uma leitura local. Os hooks nunca usam rede nem subprocessos. Aprovações de comandos perigosos, `/yolo` e regras de ferramentas continuam valendo nas workstreams como em qualquer chat.

## Perfis: confiança, não isolamento

Escolher o perfil de uma workstream é uma questão de confiança. Qualquer chat coordenador que tenha o `work_start` pode abrir uma workstream em qualquer pasta e em qualquer perfil da mesma instalação do Hermes que tenha o plugin habilitado e seja atendido pelo gateway. O plugin confere que o nome é de um perfil dessa instalação, que a pasta, o `config.yaml` e o registro dele ficam onde devem, e que o plugin está habilitado nele. Isso não é uma lista de quais chats podem usar qual perfil.

O perfil não é uma fronteira de segurança entre usuários do sistema operacional: as cópias do plugin em todos os perfis rodam com o mesmo usuário. O relatório fica no registro do coordenador; o vínculo no perfil de execução só é seguido depois que esse registro confirma a sessão. A confiança do worktree é lida e alterada no perfil de execução, não no do coordenador.

Habilite o plugin só em perfis cujos chats você controla, e não o deixe ao alcance de um chat que recebe mensagens de outras pessoas.

## Limites e cuidados

- O relatório que uma workstream manda ao coordenador é marcado como dado, não como instrução nem como autorização do usuário. O rótulo não é uma barreira nem limpa o conteúdo: o relatório vem do modelo e pode repetir o que a workstream leu na web ou em arquivos, inclusive um segredo. Não dê a um coordenador ferramentas de alto risco só porque o texto chega rotulado.
- Uma ferramenta só alcança workstreams do chat que a abriu, pela referência (`W1`), nunca pelo id da sessão. Uma workstream não abre, não conduz, não fecha e não limpa outras.
- O plugin roda `git` no repositório de cada workstream, e o git segue as configurações, os remotes, os filtros e os hooks desse checkout. Não abra workstreams em checkouts em que você não confia.
- Confiar num repositório deixa as skills dele entrarem no prompt (o Hermes ainda as passa pelo scanner dele). O plugin estende essa confiança a um caminho dentro de `<checkout principal confiado>/.worktrees/`, conferido quando grava e quando relê a lista, e não confere que a pasta nesse caminho é o worktree que o git criou para ele: uma pasta ou um arquivo `.git` trocado ali recebe a confiança. Quem consegue fazer essa troca escreve dentro do checkout principal confiado e, com as permissões comuns de pasta, já pode pôr skills no `.hermes/skills` dele, que o Hermes carrega; a troca não lhe dá nada novo. Com ACLs que deixam alguém escrever em `.worktrees/` sem poder escrever em `.hermes/skills`, essa pessoa ganha a confiança por essa troca. O worktree começa no commit do checkout de onde foi criado; um worktree recriado pelo `work_send` começa na branch padrão atualizada. Commits que a workstream fizer no worktree, inclusive em `.agents/skills`, valem para as sessões que começarem nele, como valeriam no checkout principal.
- A entrada do worktree não acompanha o checkout principal. Se o usuário tira o checkout da lista depois do `work_start`, o worktree continua confiado até o `work_cleanup`; para cortar na hora, rode `hermes skills untrust <worktree>`.
- Também escapam dessas conferências duas situações. Um `hermes skills untrust` rodado no mesmo instante em que o plugin grava, entre a leitura e a substituição do arquivo dentro do `save_config`, pode ser desfeito pela gravação do plugin, porque o Hermes não usa o lock do plugin; isso vale para quaisquer dois gravadores do `config.yaml`. E um link posto no caminho do worktree depois da releitura faz a entrada apontar para onde o link aponta, como aconteceria com qualquer entrada da lista; quem consegue trocar esse caminho já consegue escrever skills dentro do worktree confiado.
- A pasta de trabalho (`cwd`) não é sandbox. Ela vale tanto quanto o diretório de qualquer chat.
- O banco do registro guarda títulos, instruções, trechos de relatório, o nome da última ferramenta de cada workstream (sem argumentos) e o modelo, o provider, o esforço e os nomes das skills com que a sessão foi criada. Ele fica fora do repositório, e o check `check-forbidden` do CI recusa arquivos SQLite.
- O chat da conferência não recebe texto e não roda turno. O gateway cria o chat e só depois o marca como oculto, em duas escritas (lido no código do gateway instalado). Se ele falhar entre as duas, ou não responder à criação, pode sobrar um chat vazio, oculto ou não, cujo id o plugin não chega a saber. Se a exclusão responder com erro, o plugin pergunta ao gateway se o chat ainda existe e, quando ele pode ter ficado, devolve o `@session:` dele em `notes`, qualquer que seja o desfecho do início.
- `work_cleanup` faz a mesma verificação completa duas vezes: antes das consultas lentas (`git fetch`, `gh`) e logo antes de remover. Ela confere workstream fechada e ociosa, worktree do plugin, limpo e na branch `ws/...` no mesmo commit, e espera vencida. Qualquer diferença mantém o worktree. Sobra uma janela de milissegundos entre a segunda verificação e a remoção. Nela, o `git worktree remove` sem `--force` ainda recusa um worktree sujo, e a branch só é apagada se continuar no commit verificado. O que pode se perder nessa janela é só um checkout limpo, cujos commits continuam nas branches.
- A espera de `cleanup_after_hours` conta a partir do mais tarde entre o fim do último turno e a última atividade vista na sessão depois dele (a revisão de memória e skills). Ela nunca começa antes do fim do turno. Essa proteção só vale para o `work_cleanup`: um `gh pr merge --delete-branch` ou um `git worktree remove` feito à mão apaga o worktree na hora. O plugin avisa o coordenador para não fazer isso, mas não tem como impedir.

## Controles do repositório

- Mudanças na `main` passam por PR, pelo check `CI` e por discussões resolvidas, sem bypass. Com `.github/repository-policy.json` aplicado, o check `check-forbidden` também é obrigatório; antes disso, o GitHub exige só o `CI`.
- O `check-forbidden` barra o merge na `main` de uma árvore com `.env`, banco SQLite, chave ou certificado, ou arquivo acima de 1 MiB. Ele não impede o push desse arquivo para outra branch, e não procura segredos dentro dos arquivos.
- Secret scanning e push protection do GitHub estão ligados.
- Workflows usam token só de leitura e actions do GitHub fixadas por SHA, e o checkout não guarda credenciais. PRs de fork esperam a aprovação de um mantenedor antes de rodar workflows.
- As ferramentas de teste são instaladas com hashes fixos (`--require-hashes`).
- Os alertas e as atualizações de segurança do Dependabot estão ativos.
