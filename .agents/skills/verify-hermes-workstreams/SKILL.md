---
name: verify-hermes-workstreams
description: "Use para verificar as ferramentas de chat do Hermes Workstreams com fixtures offline e separar o que exige gateway real."
---

# Verificar Hermes Workstreams

Leia o [mapa de percursos](features/README.md). O verificador abaixo usa as ferramentas e os hooks do plugin, com gateway, configuração do Hermes e eventos de turno simulados. Ele não abre o app, não inicia um gateway e não executa um modelo. O Hermes descobre esta skill apenas em um checkout que já esteja autorizado a carregar skills locais. O comando não altera essa autorização.

## Launch

No macOS, use `/usr/bin/sandbox-exec` e o Python 3.11 ou superior de um venv de testes já preparado para este repositório, com as dependências de `requirements-dev.txt`. **Não use o Python nem dados da instalação do Hermes.** Não instale nada para contornar uma dependência ausente. Escolha uma pasta scratch existente, sob a home da conta, para as cópias descartáveis e a evidência.

A partir da raiz do checkout, defina os argumentos. Troque `REV` pela revisão que precisa verificar, se não for o commit do checkout:

```sh
VERIFY="$PWD/.agents/skills/verify-hermes-workstreams/verify-fixture.sh"
SCRATCH="$HOME/.hermes/cache/scratch"
PYTHON="$PWD/.venv/bin/python"
REV=$(git rev-parse HEAD)
```

Se o venv ou o scratch estiverem em outro local autorizado, passe o caminho absoluto. Cada chamada é síncrona. O verificador exporta `workstreams/` e os testes do commit local indicado e usa novos `HOME`, `HERMES_HOME`, `TMPDIR` e `HERMES_GATEWAY_LOCK_DIR`. O Git só lê objetos locais e não faz `fetch`. Os testes não invocam Git: o verificador declara que os projetos descartáveis não são repositórios.

## Doctor

```sh
"$VERIFY" doctor "$SCRATCH" "$PYTHON" "$REV"
```

Exija saída zero e as linhas `doctor:` em `stdout.log`. O teste de isolamento verifica que a área descartável aceita escrita e que o processo não lê nem abre para escrita um arquivo de teste fora dela. Também verifica que o sandbox nega `bind` e `connect` TCP no loopback e `bind` Unix. A política nega toda a rede, sinais, consulta a outros processos e gravação fora da área descartável, exceto `/dev/null`. A leitura das homes é negada fora das exceções para os arquivos de teste, o venv e o interpretador. Se o sandbox, a revisão ou o venv falhar, pare. Não rode sem o sandbox.

## Drive

```sh
"$VERIFY" profiles "$SCRATCH" "$PYTHON" "$REV"
"$VERIFY" reports "$SCRATCH" "$PYTHON" "$REV"
"$VERIFY" controls "$SCRATCH" "$PYTHON" "$REV"
```

Escolha o comando correspondente ao percurso. Todos repetem o doctor antes de carregar o plugin. Use o nome do teste no log para localizar o pedido, a resposta esperada e a segunda leitura ou efeito conferido no [mapa](features/README.md).

### Gateway real bloqueado neste modo

Não rode `scripts/live_profiles.py` intacto. Seu helper `hermes()` usa `subprocess.run(..., timeout=...)`. O fim por EOF no processo principal não resolve os subprocessos. No próprio plugin, `work_start` também chega a `gitops._git` e a `gateway_client.attach`; ambos usam `subprocess.run(..., timeout=...)`, que pode matar o filho quando vence o prazo. A entrega real usa o mesmo attach. Negar a entrega de sinais no sandbox não torna esses caminhos cooperativos.

Para executar a prova real descrita no [mapa de perfis](features/profiles.md), primeiro confirme um caminho de início, attach, execução e desligamento que não acione esses caminhos proibidos. Só inicie o teste com código e dependências independentes da instalação real, isolamento de rede restrito ao loopback e aos sockets da execução e sem acesso a processos, perfis ou arquivos reais do Hermes. Não substitua attach, hooks ou entrega num teste que será apresentado como ponta a ponta. A fixture não confirma tickets, modelo, SOUL, memória, o relatório no chat real, compactação ou reinício.

## Evidence

A saída `Evidence:` aponta para `stdout.log`, `stderr.log` e `exit-code`. Registre o modo, o commit, a árvore, a versão do Python e os testes que passaram ou falharam. Um resultado válido tem `evidence=fixture-only`, os testes selecionados como `PASSED`, a confirmação de que nenhuma operação auditada de subprocesso, sinal ou transporte foi tentada e `exit-code` igual a `0`. Se houver falha, retenha o stderr e não atribua ao produto uma falha de isolamento. Veja o [resultado da execução na integração de perfis](EVIDENCE.md).

## Cleanup

Após a saída do verificador, confirme que o diretório `Evidence:` ainda contém os logs e não contém um `state.*`. A limpeza só remove o subdiretório de estado criado pelo comando. Nenhum serviço precisa ser parado. Não remova a evidência junto com o estado ao reutilizar o scratch.
