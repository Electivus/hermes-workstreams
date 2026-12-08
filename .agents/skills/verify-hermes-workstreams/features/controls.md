# Conduzir, parar e fechar uma workstream

O coordenador manda texto a uma workstream, pode interromper o turno e pode tirar a referência da lista de abertas.

## Sub-features

- `send-auto` pede um turno novo quando a workstream está parada e uma correção quando está rodando.
- `stop-turn` pede a interrupção do turno, sem apagar o chat.
- `close-list` arquiva o chat se solicitado e retira a referência de `work_list`.

## How to get to it (user POV)

No chat do coordenador, peça `work_send`, `work_stop` ou `work_close` para `W1`. Use `work_list` para ver as abertas. Para arquivar junto com o fechamento, peça `work_close` com `archive=true`.

## Driving it with verify-fixture.sh

Precondições: `doctor` passou. O estado da sessão é controlado pelo gateway simulado e não há worktrees.

- Rode `"$VERIFY" controls "$SCRATCH" "$PYTHON" "$REV"`. O teste do envio confere os resultados `started` e `steered`, conforme a sessão está ociosa ou rodando, e as chamadas que o plugin faz para cada caso.
- No mesmo comando, o teste de parada e fechamento confere `stopped`, a sessão de destino da interrupção, a nota de arquivamento e a lista vazia.

## Gotchas

- A interrupção da fixture é uma chamada gravada, não um sinal do sistema ou o cancelamento de um turno real. As variantes `queue` e `redirect` não estão nesta seleção.
- Não tente provar que `work_close` remove um worktree. A ferramenta não apaga worktrees. A limpeza Git fica fora da seleção.
