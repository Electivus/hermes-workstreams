# Abrir uma workstream em outro perfil

O coordenador pede a abertura. O perfil escolhido executa o turno, mas o relatório volta ao chat que fez o pedido.

## Sub-features

- `profile-default` usa o perfil configurado para novos trabalhos quando o pedido omite `profile`.
- `profile-here` mantém o trabalho no perfil do coordenador quando o pedido diz `profile=""`.
- `profile-report` devolve a atualização ao coordenador original.

## How to get to it (user POV)

Peça no chat do coordenador: "Abra uma workstream no perfil `worker` e peça um relatório." O agente chama `work_start` com `profile="worker"`. Para testar a configuração do plugin, peça a mesma abertura sem nomear o perfil. Para forçar o perfil do coordenador, peça `profile=""`.

## Driving it with verify-fixture.sh

Precondições: `doctor` passou. O verificador cria as casas de fixture com a configuração necessária. Não abra nenhum chat real.

- Rode `"$VERIFY" profiles "$SCRATCH" "$PYTHON" "$REV"`. O teste do perfil confere `started.profile` e que `profile=""` não envia o trabalho para o perfil configurado.
- No mesmo comando, o teste do relatório chama os hooks do plugin em outro perfil de fixture. O registro do coordenador passa a mostrar um turno concluído; o plugin envia um único `submit` ao destinatário de fixture original.

## Gotchas

- Os hooks são chamados pela fixture. A asserção de destinatário vale para a chamada feita pelo plugin, não para um turno que o gateway executou.
- Para fechar a lacuna real, use um gateway multiplexado descartável com dois perfis, dois marcadores de SOUL diferentes e um provedor falso no loopback. Faça o chat primário chamar `work_start`; use tickets reais para ambos os perfis. Observe o pedido da workstream com seu marcador no provedor e o relatório exato na conversa original, não só no registro do plugin. Veja o bloqueio na [skill](../SKILL.md) antes de tentar.
- Não use compactação ou reinício como substitutos do percurso. A receita não executa nenhum dos dois.
